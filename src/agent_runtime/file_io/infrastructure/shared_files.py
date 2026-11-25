"""Worker-side OS primitives for immutable reads across atomic file replacement."""
from __future__ import annotations

import ctypes
import errno
from functools import lru_cache
import os
from pathlib import Path
import stat
import sys
from typing import IO

from agent_runtime.file_io.file_io_errors import NotRegularFileError


@lru_cache(maxsize=1)
def _kernel32():
    from ctypes import wintypes as w

    api = ctypes.WinDLL('kernel32', use_last_error=True)
    api.CreateFileW.argtypes = [w.LPCWSTR, w.DWORD, w.DWORD, w.LPVOID, w.DWORD, w.DWORD, w.HANDLE]
    api.CreateFileW.restype = w.HANDLE
    api.SetFileInformationByHandle.argtypes = [w.HANDLE, ctypes.c_int, w.LPVOID, w.DWORD]
    api.SetFileInformationByHandle.restype = w.BOOL
    api.CloseHandle.argtypes = [w.HANDLE]
    api.CloseHandle.restype = w.BOOL
    return api


def _win_open(path: Path, access: int, flags: int) -> int:
    # FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE; OPEN_EXISTING.
    handle = _kernel32().CreateFileW(os.fspath(path), access, 7, None, 3, flags, None)
    if handle == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    return handle


def open_shared_reader(path: Path, *, regular_only: bool = False, prior_stat: os.stat_result | None = None) -> IO[bytes]:
    """Open one version across rename. prior_stat may be this worker's just-observed stat of the same path."""
    if not regular_only:
        return _open_binary(path)
    # Reject directories/devices before opening. Always recheck the descriptor in case the name changed.
    if not stat.S_ISREG((prior_stat if prior_stat is not None else path.stat()).st_mode):
        raise NotRegularFileError(str(path))
    try:
        stream = _open_binary(path, nonblocking=True)
    except IsADirectoryError as exc:
        raise NotRegularFileError(str(path)) from exc
    except OSError as exc:
        if exc.filename is None:  # e.g. WinError raised by CreateFileW
            exc.filename = os.fspath(path)
        raise
    try:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise NotRegularFileError(str(path))
        return stream
    except BaseException:
        stream.close()
        raise


def _open_binary(path: Path, *, nonblocking: bool = False) -> IO[bytes]:
    if os.name != 'nt':
        if nonblocking:
            return open(path, 'rb', opener=lambda name, flags: os.open(name, flags | os.O_NONBLOCK))
        return open(path, 'rb')
    import msvcrt

    handle = _win_open(path, 0x80000000, 0x80)  # GENERIC_READ, FILE_ATTRIBUTE_NORMAL
    try:
        fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    except BaseException:
        _kernel32().CloseHandle(handle)
        raise
    return os.fdopen(fd, 'rb')


def _win_replace_shared(src: Path, dst: Path) -> None:
    from ctypes import wintypes as w

    class FileRenameInfo(ctypes.Structure):
        _fields_ = [('flags', w.DWORD), ('root', w.HANDLE), ('length', w.DWORD), ('name', w.WCHAR * 1)]

    # FileNameLength is in UTF-16 bytes, not Python characters. RootDirectory=NULL: full path.
    name = os.path.abspath(dst).encode('utf-16-le', 'surrogatepass')
    buf = ctypes.create_string_buffer(max(ctypes.sizeof(FileRenameInfo), FileRenameInfo.name.offset + len(name) + 2))
    info = FileRenameInfo.from_buffer(buf)
    info.flags = 0x1 | 0x2  # FILE_RENAME_REPLACE_IF_EXISTS | FILE_RENAME_POSIX_SEMANTICS
    info.length = len(name)
    ctypes.memmove(ctypes.addressof(buf) + FileRenameInfo.name.offset, name, len(name))
    handle = _win_open(src, 0x00010000, 0x00200000)  # DELETE, FILE_FLAG_OPEN_REPARSE_POINT
    try:
        if not _kernel32().SetFileInformationByHandle(handle, 22, buf, len(buf)):  # FileRenameInfoEx
            raise ctypes.WinError(ctypes.get_last_error())
    finally:
        _kernel32().CloseHandle(handle)


def replace_file(src: Path, dst: Path) -> None:
    """Commit a staged file by rename; never unlink, copy or overwrite the target in place."""
    try:
        os.replace(os.fspath(src), os.fspath(dst))
    except PermissionError as original:
        # MoveFileExW can deny replacement of an open target even when the reader shares DELETE.
        if os.name != 'nt' or getattr(original, 'winerror', None) != 5:
            raise
        try:
            _win_replace_shared(src, dst)
        except OSError as error:
            # Older Windows/filesystems and real ACL or sharing conflicts: keep original error semantics.
            raise original from error


def rename_absent(src: Path, dst: Path) -> None:
    """Move a regular file without ever replacing a newly occupied name.

    POSIX rename() replaces existing files. Link/unlink is not a single move:
    failure can leave two names. Fail closed if this filesystem lacks an atomic
    no-replace operation; never fall back to check-then-replace or copy/delete.
    """
    if os.name == 'nt':
        os.rename(src, dst)  # Windows rename refuses an existing destination.
        return
    libc = ctypes.CDLL(None, use_errno=True)
    names = (os.fsencode(src), os.fsencode(dst))
    if sys.platform.startswith('linux') and hasattr(libc, 'renameat2'):
        fn = libc.renameat2
        fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        args = (-100, names[0], -100, names[1], 1)  # AT_FDCWD, RENAME_NOREPLACE
    elif sys.platform == 'darwin' and hasattr(libc, 'renamex_np'):
        fn = libc.renamex_np
        fn.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
        args = (*names, 4)  # RENAME_EXCL
    else:
        raise OSError(errno.ENOTSUP, 'Atomic no-replace rename is unavailable', os.fspath(dst))
    fn.restype = ctypes.c_int
    if fn(*args) != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), os.fspath(dst))
