"""Process checks that work on every supported system."""

from __future__ import annotations

import ctypes
import os
from ctypes import wintypes
from time import monotonic, sleep


def pid_alive(pid: int) -> bool:
    if os.name != "nt":
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        return True
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    handle = kernel.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
    if not handle:
        assert ctypes.get_last_error() == 87, f"cannot inspect PID {pid}"
        return False
    try:
        return kernel.WaitForSingleObject(handle, 0) != 0
    finally:
        kernel.CloseHandle(handle)


def assert_pids_dead(pids, timeout: float = 0) -> None:
    # Outside Windows a dead grandchild stays visible until init has collected it.
    deadline = monotonic() + max(timeout, 0 if os.name == "nt" else 5)
    while (left := [pid for pid in pids if pid_alive(pid)]) and monotonic() < deadline:
        sleep(0.02)
    assert not left, f"PIDs {left} survived cleanup"
