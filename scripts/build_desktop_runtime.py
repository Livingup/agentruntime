from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import sysconfig
from pathlib import Path


def _is_usable_executable(path: Path) -> bool:
    return path.is_file() and (sys.platform == "win32" or os.access(path, os.X_OK))


def _locate_ripgrep_binary(explicit_path: Path | None = None) -> Path | None:
    """Locate the native ripgrep binary to bundle alongside the desktop runtime."""
    rg_name = "rg.exe" if sys.platform == "win32" else "rg"
    candidates: list[Path] = []
    if explicit_path is not None:
        candidates.append(explicit_path.expanduser())
    env_override = os.environ.get("SPREAD_AI_RIPGREP_PATH", "").strip()
    if env_override:
        candidates.append(Path(env_override).expanduser())
    scripts_dir = sysconfig.get_path("scripts")
    if scripts_dir:
        candidates.append(Path(scripts_dir) / rg_name)
    candidates.append(Path(sys.executable).resolve().parent / rg_name)
    candidates.append(Path(sys.prefix) / ("Scripts" if sys.platform == "win32" else "bin") / rg_name)
    seen: set[Path] = set()
    for candidate in candidates:
        resolved = candidate.resolve(strict=False)
        if resolved in seen:
            continue
        seen.add(resolved)
        if _is_usable_executable(resolved):
            return resolved
    which_rg = shutil.which("rg")
    if which_rg:
        resolved = Path(which_rg).resolve(strict=False)
        if _is_usable_executable(resolved):
            return resolved
    return None


def build_pyinstaller_command(
    repo_root: Path,
    output_dir: Path,
    build_dir: Path,
    rg_binary: Path | None,
) -> list[str]:
    """Assemble the PyInstaller command for the desktop runtime sidecar."""
    sep = ";" if sys.platform == "win32" else ":"
    command = [
        sys.executable,
        "-m",
        "PyInstaller",
        "--noconfirm",
        "--clean",
        "--onedir",
        "--noconsole",
        "--name",
        "spread-ai-runtime",
        "--distpath",
        str(output_dir),
        "--workpath",
        str(build_dir / "work"),
        "--specpath",
        str(build_dir / "spec"),
        "--collect-submodules",
        "agent_runtime",
        "--collect-data",
        "agent_runtime",
        "--collect-all",
        "psycopg",
        "--copy-metadata",
        "psycopg",
        "--collect-submodules",
        "louyi_codex",
        "--collect-data",
        "louyi_codex",
        "--copy-metadata",
        "louyi-codex",
        "--collect-submodules",
        "pythonsdk",
        "--collect-data",
        "pythonsdk",
        "--copy-metadata",
        "multi-protocol-llm-client",
        "--collect-all",
        "tiktoken",
        "--collect-all",
        "tiktoken_ext",
        "--hidden-import",
        "tiktoken_ext.openai_public",
        "--add-data",
        f"{repo_root / 'builtin-skills'}{sep}builtin-skills",
    ]
    if rg_binary is not None:
        command.extend(["--add-binary", f"{rg_binary}{sep}bin"])
    command.append(str(repo_root / "src" / "agent_runtime" / "desktop_server.py"))
    return command


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the Spread AI desktop backend sidecar executable.")
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Directory where spread-ai-runtime.exe will be written.",
    )
    parser.add_argument(
        "--ripgrep-path",
        type=Path,
        default=None,
        help="Optional explicit path to the ripgrep (rg/rg.exe) binary to bundle.",
    )
    parser.add_argument(
        "--allow-missing-rg",
        action="store_true",
        default=False,
        help="Allow building without bundling a ripgrep binary (not recommended for release builds).",
    )
    args = parser.parse_args()

    rg_binary = _locate_ripgrep_binary(args.ripgrep_path)
    if rg_binary is None and not args.allow_missing_rg:
        raise SystemExit(
            "ripgrep (rg) binary not found. Install the 'ripgrep' Python package, "
            "ensure 'rg' is on PATH, pass --ripgrep-path, or pass --allow-missing-rg."
        )

    repo_root = Path(__file__).resolve().parents[1]
    output_dir = args.output.resolve()
    build_dir = repo_root / "build" / "pyinstaller"
    shutil.rmtree(output_dir, ignore_errors=True)
    output_dir.mkdir(parents=True, exist_ok=True)
    build_dir.mkdir(parents=True, exist_ok=True)

    command = build_pyinstaller_command(repo_root, output_dir, build_dir, rg_binary)
    subprocess.run(command, cwd=repo_root, check=True)


if __name__ == "__main__":
    main()
