"""Path canonicalization and pluggable sandbox policy validation."""
from __future__ import annotations

import os
from collections.abc import Callable
from pathlib import Path
from typing import Protocol, TypeVar, runtime_checkable

from agent_runtime.file_io.file_io_errors import PathPolicyViolationError

_WIN_EXTENDED_PREFIX = "\\\\?\\"
_WIN_EXTENDED_UNC_PREFIX = "\\\\?\\UNC\\"
_WIN_MAX_STANDARD_PATH = 259
_WIN_RESERVED_DEVICE_NAMES = frozenset({
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
})


def _is_safe_standard_windows_path(candidate: str) -> bool:
    if len(candidate) >= _WIN_MAX_STANDARD_PATH:
        return False
    for part in Path(candidate).parts[1:]:
        if part.endswith((".", " ")) or part.split(".", 1)[0].upper() in _WIN_RESERVED_DEVICE_NAMES:
            return False
    return True


def _normalize_spurious_windows_extended_path(resolved: Path) -> Path:
    resolved_text = os.fspath(resolved)
    if resolved_text.startswith(_WIN_EXTENDED_UNC_PREFIX):
        candidate = "\\\\" + resolved_text[len(_WIN_EXTENDED_UNC_PREFIX):]
    elif len(resolved_text) >= 7 and resolved_text[4].isalpha() and resolved_text[5:7] == ":\\":
        candidate = resolved_text[len(_WIN_EXTENDED_PREFIX):]
    else:
        return resolved

    if not _is_safe_standard_windows_path(candidate):
        return resolved

    getfinalpathname = getattr(os.path, "_getfinalpathname", None)
    if callable(getfinalpathname):
        try:
            final = getfinalpathname(candidate)
        except OSError as exc:
            if getattr(exc, "winerror", None) in (2, 3):
                return Path(candidate)
            return resolved
        except ValueError:
            return resolved
        if os.path.normcase(final) == os.path.normcase(resolved_text):
            if final.startswith(_WIN_EXTENDED_UNC_PREFIX):
                return Path("\\\\" + final[len(_WIN_EXTENDED_UNC_PREFIX):])
            if final.startswith(_WIN_EXTENDED_PREFIX):
                return Path(final[len(_WIN_EXTENDED_PREFIX):])
            return Path(candidate)
        return resolved
    return Path(candidate)


def canonical_path_key(path: str | Path) -> str:
    """Compute a normalized canonical path key for locking and cache indexing.

    Should be invoked inside worker threads when resolution may touch the filesystem.
    """
    resolved = resolve_path(path)
    return os.path.normcase(os.path.abspath(os.fspath(resolved)))


def resolve_path(path: str | Path) -> Path:
    """Expand user and resolve path without requiring target existence."""
    raw = path if isinstance(path, Path) else Path(path)
    expanded = raw.expanduser()
    resolved = expanded.resolve(strict=False)
    if os.name != "nt":
        return resolved
    if os.fspath(expanded).startswith(_WIN_EXTENDED_PREFIX):
        return resolved
    if not os.fspath(resolved).startswith(_WIN_EXTENDED_PREFIX):
        return resolved
    # CPython ntpath.realpath can leak \\?\ when a parent directory appears mid-resolution.
    for _ in range(3):
        resolved = expanded.resolve(strict=False)
        if not os.fspath(resolved).startswith(_WIN_EXTENDED_PREFIX):
            return resolved
    return _normalize_spurious_windows_extended_path(resolved)


def sanitize_path_hint(path: str | Path, *, max_segments: int = 2) -> str:
    """Return a short non-sensitive trailing path hint for diagnostics."""
    parts = Path(path).parts
    if not parts:
        return ""
    tail = parts[-max_segments:] if len(parts) >= max_segments else parts
    joined = "/".join(part.strip("\\/") or part for part in tail)
    if len(parts) > max_segments:
        return f".../{joined}"
    return joined


@runtime_checkable
class PathPolicy(Protocol):
    """Pluggable policy validating paths before I/O syscalls."""

    def validate_path(self, raw_path: Path, resolved_path: Path, operation: str) -> None: ...


class AllowAllPathPolicy:
    """Default permissive policy when the caller manages sandboxing externally."""

    def validate_path(self, raw_path: Path, resolved_path: Path, operation: str) -> None:
        del raw_path, resolved_path, operation


_T = TypeVar('_T')


def consume_checked_path(policy: PathPolicy, path: str | Path,
                         consume: Callable[[Path, Callable[[Path], Path] | None], _T]) -> _T:
    """Run on the calling worker; a small probe and a full scan see the same policy."""
    def checked(raw: Path) -> Path:
        resolved = resolve_path(raw)
        policy.validate_path(raw, resolved, 'scan_path')
        return resolved

    root = checked(Path(path))
    return consume(root, None if type(policy) is AllowAllPathPolicy else checked)


class RootSandboxPathPolicy:
    """Restrict all file operations to a fixed set of allowed root directories."""

    def __init__(
        self,
        allowed_roots: tuple[str | Path, ...] | list[str | Path],
        *,
        deny_symlink_escape: bool = True,
    ) -> None:
        if not allowed_roots:
            raise ValueError("RootSandboxPathPolicy requires at least one allowed root.")
        self._roots: tuple[Path, ...] = tuple(resolve_path(root) for root in allowed_roots)
        self._root_keys: tuple[str, ...] = tuple(os.path.normcase(os.path.abspath(os.fspath(r))) for r in self._roots)
        self._deny_symlink_escape = bool(deny_symlink_escape)

    @property
    def allowed_roots(self) -> tuple[Path, ...]:
        return self._roots

    def validate_path(self, raw_path: Path, resolved_path: Path, operation: str) -> None:
        resolved_key = os.path.normcase(os.path.abspath(os.fspath(resolved_path)))
        if not any(_is_within_root(resolved_key, root_key) for root_key in self._root_keys):
            raise PathPolicyViolationError(
                str(raw_path),
                f"resolved path escapes allowed roots during '{operation}'",
            )
        if self._deny_symlink_escape:
            expanded = raw_path.expanduser()
            abs_raw = Path(os.path.abspath(os.fspath(expanded)))
            # Walk existing prefix components from closest ancestor upward; if raw itself or any
            # existing parent is a symlink whose resolved target escapes roots, reject it.
            probe = abs_raw
            while True:
                if probe.is_symlink():
                    link_target = resolve_path(probe)
                    link_key = os.path.normcase(os.path.abspath(os.fspath(link_target)))
                    if not any(_is_within_root(link_key, root_key) for root_key in self._root_keys):
                        raise PathPolicyViolationError(
                            str(raw_path),
                            f"symlink '{probe}' escapes allowed roots during '{operation}'",
                        )
                parent = probe.parent
                if parent == probe:
                    break
                probe = parent


def _is_within_root(candidate_key: str, root_key: str) -> bool:
    if candidate_key == root_key:
        return True
    try:
        return os.path.commonpath([candidate_key, root_key]) == root_key
    except ValueError:
        # Different Windows drive letters.
        return False
