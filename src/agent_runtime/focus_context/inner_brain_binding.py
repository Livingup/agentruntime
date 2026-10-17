"""A job-local edit context, not a business execution context."""
from contextvars import ContextVar
from .draft_editor import DraftEditor

current_editor: ContextVar[DraftEditor] = ContextVar('focus_inner_brain_editor')

def get_editor() -> DraftEditor:
    try:
        editor = current_editor.get()
    except LookupError as exc:
        raise PermissionError('Inner-brain tools are only available inside an editing job') from exc
    if editor.committed is not None:
        raise ValueError('The draft has already been committed')
    return editor
