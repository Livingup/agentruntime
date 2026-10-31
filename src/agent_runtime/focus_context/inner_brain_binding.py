"""Context-local bindings for background compaction helper tools (T0, T1, T2)."""

from __future__ import annotations

from contextvars import ContextVar
from typing import Any

current_editor: ContextVar[Any] = ContextVar("focus_inner_brain_editor")
current_t0_handler: ContextVar[Any] = ContextVar("compaction_t0_handler")
current_t1_handler: ContextVar[Any] = ContextVar("compaction_t1_handler")
current_t2_editor: ContextVar[Any] = ContextVar("compaction_t2_editor")

# Aliases used by T0, T1, T2 runners
current_t0_extraction_collector = current_t0_handler
current_read_extraction_collector = current_t1_handler
current_t2_compactor_editor = current_t2_editor


def get_editor() -> Any:
    try:
        editor = current_editor.get()
    except LookupError as exc:
        raise PermissionError("Inner-brain tools are only available inside an editing job") from exc
    if getattr(editor, "committed", None) is not None:
        raise ValueError("The draft has already been committed")
    return editor


def get_t0_handler() -> Any:
    try:
        return current_t0_handler.get()
    except LookupError as exc:
        raise PermissionError(
            "submit_extracted_context is only available inside a context_extractor (T0) job"
        ) from exc


def get_t1_handler() -> Any:
    try:
        return current_t1_handler.get()
    except LookupError as exc:
        raise PermissionError(
            "submit_read_extraction is only available inside a context_read_extractor (T1) job"
        ) from exc


def get_t2_editor() -> Any:
    try:
        return current_t2_editor.get()
    except LookupError:
        try:
            return current_editor.get()
        except LookupError as exc:
            raise PermissionError(
                "T2 compaction tools (edit_work, edit_communication, finish_compaction) "
                "are only available inside a context_compactor (T2) job"
            ) from exc
