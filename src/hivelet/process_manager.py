"""Headless provider processes with one owned process tree per session.

Windows uses a Job Object per turn, which also ends the tree if Hivelet itself is killed. macOS and Linux use a
process group. There a killed server leaves the current turn running, so the next start ends it, see
``end_orphan``.
"""

from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
import ctypes
import errno
from ctypes import wintypes
from dataclasses import dataclass, field
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
from threading import Lock, Thread
from time import monotonic, sleep


_CREATE_SUSPENDED = 0x00000004
_KILL_ON_JOB_CLOSE = 0x00002000
_EXTENDED_LIMIT_INFORMATION = 9
_BASIC_ACCOUNTING_INFORMATION = 1
_BASIC_PROCESS_ID_LIST = 3
_SNAPSHOT_THREADS = 0x00000004
_THREAD_SUSPEND_RESUME = 0x0002
_SYNCHRONIZE = 0x00100000
_ERROR_MORE_DATA = 234
_ERROR_INVALID_PARAMETER = 87
_WAIT_TIMEOUT = 258
_INVALID_HANDLE = ctypes.c_void_p(-1).value


class _BasicLimits(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_int64),
        ("PerJobUserTimeLimit", ctypes.c_int64),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class _ExtendedLimits(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", _BasicLimits),
        ("IoInfo", ctypes.c_uint64 * 6),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


class _Accounting(ctypes.Structure):
    _fields_ = [
        ("TotalUserTime", ctypes.c_int64),
        ("TotalKernelTime", ctypes.c_int64),
        ("ThisPeriodTotalUserTime", ctypes.c_int64),
        ("ThisPeriodTotalKernelTime", ctypes.c_int64),
        ("TotalPageFaultCount", wintypes.DWORD),
        ("TotalProcesses", wintypes.DWORD),
        ("ActiveProcesses", wintypes.DWORD),
        ("TotalTerminatedProcesses", wintypes.DWORD),
    ]


class _ThreadEntry(ctypes.Structure):
    _fields_ = [
        ("dwSize", wintypes.DWORD),
        ("cntUsage", wintypes.DWORD),
        ("th32ThreadID", wintypes.DWORD),
        ("th32OwnerProcessID", wintypes.DWORD),
        ("tpBasePri", wintypes.LONG),
        ("tpDeltaPri", wintypes.LONG),
        ("dwFlags", wintypes.DWORD),
    ]


class _WindowsJobs:
    def __init__(self) -> None:
        self.api = ctypes.WinDLL("kernel32", use_last_error=True)
        handle, dword, pointer = wintypes.HANDLE, wintypes.DWORD, ctypes.c_void_p
        boolean = wintypes.BOOL
        thread_entry = ctypes.POINTER(_ThreadEntry)
        for name, result, arguments in (
            ("CreateJobObjectW", handle, [pointer, wintypes.LPCWSTR]),
            ("SetInformationJobObject", boolean, [handle, ctypes.c_int, pointer, dword]),
            ("AssignProcessToJobObject", boolean, [handle, handle]),
            ("TerminateJobObject", boolean, [handle, wintypes.UINT]),
            ("QueryInformationJobObject", boolean, [handle, ctypes.c_int, pointer, dword, pointer]),
            ("CloseHandle", boolean, [handle]),
            ("CreateToolhelp32Snapshot", handle, [dword, dword]),
            ("Thread32First", boolean, [handle, thread_entry]),
            ("Thread32Next", boolean, [handle, thread_entry]),
            ("OpenThread", handle, [dword, boolean, dword]),
            ("ResumeThread", dword, [handle]),
            ("OpenProcess", handle, [dword, boolean, dword]),
            ("WaitForSingleObject", dword, [handle, dword]),
        ):
            function = getattr(self.api, name)
            function.restype = result
            function.argtypes = arguments

    def create(self) -> int:
        job = self.api.CreateJobObjectW(None, None)
        if not job:
            raise ctypes.WinError(ctypes.get_last_error())
        limits = _ExtendedLimits()
        limits.BasicLimitInformation.LimitFlags = _KILL_ON_JOB_CLOSE
        if not self.api.SetInformationJobObject(
            job, _EXTENDED_LIMIT_INFORMATION, ctypes.byref(limits), ctypes.sizeof(limits)
        ):
            error = ctypes.WinError(ctypes.get_last_error())
            self.close(job)
            raise error
        return job

    def assign(self, job: int, process: subprocess.Popen) -> None:
        if not self.api.AssignProcessToJobObject(job, int(process._handle)):
            raise ctypes.WinError(ctypes.get_last_error())

    def resume(self, pid: int) -> None:
        # Popen closes the original thread handle. A suspended process has only
        # its primary thread, which we reopen before it can execute provider code.
        snapshot = self.api.CreateToolhelp32Snapshot(_SNAPSHOT_THREADS, 0)
        if snapshot == _INVALID_HANDLE:
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            entry = _ThreadEntry()
            entry.dwSize = ctypes.sizeof(entry)
            found = self.api.Thread32First(snapshot, ctypes.byref(entry))
            while found:
                if entry.th32OwnerProcessID == pid:
                    thread = self.api.OpenThread(_THREAD_SUSPEND_RESUME, False, entry.th32ThreadID)
                    if not thread:
                        raise ctypes.WinError(ctypes.get_last_error())
                    try:
                        if self.api.ResumeThread(thread) != 1:
                            raise OSError("Provider primary thread could not be resumed")
                    finally:
                        self.close(thread)
                    return
                entry.dwSize = ctypes.sizeof(entry)
                found = self.api.Thread32Next(snapshot, ctypes.byref(entry))
            raise OSError("Provider primary thread was not found")
        finally:
            self.close(snapshot)

    def _process_ids(self, job: int) -> list[int]:
        # JOBOBJECT_BASIC_PROCESS_ID_LIST ends in a variable-sized ULONG_PTR array.
        capacity = 16
        header_size = 2 * ctypes.sizeof(wintypes.DWORD)
        while True:
            ids_type = ctypes.c_size_t * capacity
            buffer = ctypes.create_string_buffer(header_size + ctypes.sizeof(ids_type))
            if self.api.QueryInformationJobObject(
                job, _BASIC_PROCESS_ID_LIST, buffer, len(buffer), None,
            ):
                count = wintypes.DWORD.from_buffer(buffer, ctypes.sizeof(wintypes.DWORD)).value
                return list(ids_type.from_buffer(buffer, header_size)[:count])
            error = ctypes.get_last_error()
            if error != _ERROR_MORE_DATA:
                raise ctypes.WinError(error)
            capacity *= 2

    def _wait_empty(self, job: int, deadline: float) -> None:
        accounting = _Accounting()
        while True:
            if not self.api.QueryInformationJobObject(
                job, _BASIC_ACCOUNTING_INFORMATION, ctypes.byref(accounting),
                ctypes.sizeof(accounting), None,
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            if accounting.ActiveProcesses == 0:
                return
            if monotonic() >= deadline:
                raise TimeoutError("Windows Job Object still has active processes")
            sleep(0.01)

    def terminate(self, job: int, process: subprocess.Popen) -> None:
        handles = []
        try:
            # Job accounting can drop a process before its process handle signals.
            # Keep wait handles for the current members as well as checking the job.
            for pid in self._process_ids(job):
                handle = self.api.OpenProcess(_SYNCHRONIZE, False, pid)
                if handle:
                    handles.append(handle)
                elif ctypes.get_last_error() != _ERROR_INVALID_PARAMETER:
                    raise ctypes.WinError(ctypes.get_last_error())
            if not self.api.TerminateJobObject(job, 1) and process.poll() is None:
                _taskkill(process.pid)
            deadline = monotonic() + 10
            self._wait_empty(job, deadline)
            for handle in handles:
                result = self.api.WaitForSingleObject(handle, max(0, int((deadline - monotonic()) * 1000)))
                if result == _WAIT_TIMEOUT:
                    raise TimeoutError("A terminated job process did not exit")
                if result != 0:
                    raise ctypes.WinError(ctypes.get_last_error())
        finally:
            for handle in handles:
                self.close(handle)

    def close(self, handle: int) -> None:
        self.api.CloseHandle(handle)


class _PosixGroups:
    """The same operations for macOS and Linux. The provider leads its own session, so its PID names the group."""

    def create(self) -> int:
        return 1  # nothing to allocate; the group exists once the provider runs

    def assign(self, job: int, process: subprocess.Popen) -> None:
        pass

    def resume(self, pid: int) -> None:
        pass

    def terminate(self, job: int, process: subprocess.Popen) -> None:
        end_group(process.pid, lambda: process.poll())

    def close(self, handle: int) -> None:
        pass


def end_group(group: int, reap: Callable[[], object] = lambda: None) -> None:
    """Ask the group to end, then force it. Returns when no member is left."""
    for number, seconds in ((signal.SIGTERM, 2.0), (signal.SIGKILL, 10.0)):
        try:
            os.killpg(group, number)
        except (ProcessLookupError, PermissionError):  # macOS answers EPERM for a group of zombies
            return
        deadline = monotonic() + seconds
        while monotonic() < deadline:
            reap()  # a zombie leader would keep its group alive
            try:
                os.killpg(group, 0)
            except (ProcessLookupError, PermissionError):
                return
            sleep(0.02)
    raise TimeoutError("A provider process group did not exit")


def end_orphan(pid: int | None, command: list[str]) -> bool:
    """End a turn that outlived a killed server, so its session is never used by two processes at once."""
    if os.name == "nt" or not pid or not command:
        return False
    listing = subprocess.run(["ps", "-ww", "-o", "pgid=,command=", "-p", str(pid)],
                             capture_output=True, text=True, check=False)
    group, _, running = listing.stdout.strip().partition(" ")
    # Every managed command names its session or is unique to this turn, so a reused PID cannot match it.
    def plain(text: str) -> str:
        return re.sub(r"[^a-zA-Z0-9]", "", re.sub(r"\\[0-7]{3}", "", text))

    # ps rewrites line breaks and tabs: Linux drops them, macOS prints octal codes or backslash letters.
    wanted = "".join(command[1:])
    spelled = wanted.replace("\n", "n").replace("\t", "t")
    if group != str(pid) or not wanted or not any(plain(text) in plain(running) for text in (wanted, spelled)):
        return False
    end_group(pid)
    return True


def _taskkill(pid: int) -> None:
    executable = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32" / "taskkill.exe"
    subprocess.run(
        [str(executable), "/PID", str(pid), "/T", "/F"],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        creationflags=subprocess.CREATE_NO_WINDOW, timeout=10, check=False,
    )


def _close_handle(process: subprocess.Popen) -> None:
    """On Windows, Popen retains its process handle even after communicate() or wait()."""
    if sys.platform == "win32":
        process._handle.Close()


@dataclass(frozen=True)
class ProcessStatus:
    agent_id: str
    session_id: str
    turn_id: str
    pid: int
    started_at: datetime


@dataclass(frozen=True)
class ProcessOutput:
    returncode: int
    stdout: str
    stderr: str
    interrupted: bool


@dataclass(frozen=True)
class RunningProcess:
    status: ProcessStatus
    _completion: Future[ProcessOutput] = field(repr=False)

    def result(self, timeout: float | None = None) -> ProcessOutput:
        return self._completion.result(timeout)


@dataclass
class _ActiveProcess:
    running: RunningProcess
    process: subprocess.Popen
    job: int | None
    interrupted: bool = False
    cleanup_lock: Lock = field(default_factory=Lock)


class SessionBusyError(RuntimeError):
    """A managed process or its children still own the session."""


class ProcessManager:
    """Own local process trees. Call close(), or use as a context manager."""

    def __init__(self) -> None:
        self._jobs = _WindowsJobs() if os.name == "nt" else _PosixGroups()
        self._lock = Lock()
        self._active: dict[tuple[str, str], _ActiveProcess] = {}
        self._closed = False
        self.on_event: Callable[[ProcessStatus, bytes], None] | None = None

    def __enter__(self) -> "ProcessManager":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def start(
        self, agent_id: str, session_id: str, turn_id: str, command: list[str], *,
        cwd: str, stdin: bytes, env: dict[str, str] | None = None,
    ) -> RunningProcess:
        key = (agent_id, session_id)
        if not command or (os.name == "nt" and Path(command[0]).suffix.lower() != ".exe"):
            raise ValueError("A native .exe is required for a headless launch on Windows")
        options = {"creationflags": subprocess.CREATE_NO_WINDOW | _CREATE_SUSPENDED} if os.name == "nt" else {
            "start_new_session": True}
        with self._lock:
            if self._closed:
                raise RuntimeError("ProcessManager is closed")
            if key in self._active:
                raise SessionBusyError("Session already has a managed process")
            job = self._jobs.create()
            process = None
            assigned = False
            try:
                process = subprocess.Popen(
                    command, cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, shell=False, env=env, **options,
                )
                self._jobs.assign(job, process)
                assigned = True
                self._jobs.resume(process.pid)
                running = RunningProcess(
                    ProcessStatus(agent_id, session_id, turn_id, process.pid, datetime.now(timezone.utc)),
                    Future(),
                )
                active = _ActiveProcess(running, process, job)
                self._active[key] = active
                Thread(target=self._collect, args=(key, active, stdin), daemon=True).start()
                return running
            except BaseException:
                self._active.pop(key, None)
                try:
                    if process is not None and assigned:
                        self._jobs.terminate(job, process)
                finally:
                    self._jobs.close(job)
                    if process is not None:
                        # An unassigned process is still suspended and cannot have children.
                        try:
                            if process.poll() is None:
                                process.kill()
                        finally:
                            with process:
                                pass
                            _close_handle(process)
                raise

    def _terminate(self, active: _ActiveProcess) -> None:
        # The caller owns this job's cleanup lock, never the registry lock.
        if active.job is not None:
            try:
                self._jobs.terminate(active.job, active.process)
            finally:
                # KILL_ON_JOB_CLOSE still applies if accounting timed out.
                self._jobs.close(active.job)
                active.job = None

    def _collect(self, key: tuple[str, str], active: _ActiveProcess, stdin: bytes) -> None:
        process = active.process
        pipes_done: Future[tuple[bytes, bytes]] = Future()

        def drain_pipes() -> None:
            try:
                if self.on_event is None:
                    pipes_done.set_result(process.communicate(stdin))
                else:
                    pipes_done.set_result(self._stream(process, active.running.status, stdin))
            except BaseException as exc:
                pipes_done.set_exception(exc)
                with active.cleanup_lock:
                    self._terminate(active)

        try:
            Thread(target=drain_pipes, daemon=True).start()
            process.wait()
            # Descendants may still hold stdout/stderr open after the root exits.
            with active.cleanup_lock:
                self._terminate(active)
            stdout, stderr = pipes_done.result()
            output = ProcessOutput(
                process.returncode, stdout.decode("utf-8", errors="replace"),
                stderr.decode("utf-8", errors="replace"), active.interrupted,
            )
        except BaseException as exc:
            failure = exc
            with active.cleanup_lock:
                try:
                    self._terminate(active)
                except OSError as cleanup_error:
                    failure = cleanup_error
            self._release(key, active)
            active.running._completion.set_exception(failure)
        else:
            self._release(key, active)
            active.running._completion.set_result(output)

    def _stream(self, process: subprocess.Popen, status: ProcessStatus, stdin: bytes) -> tuple[bytes, bytes]:
        """Observe provider JSON lines live without changing the final parser input."""
        def read_output():
            output = bytearray()
            with process.stdout as stream:
                for line in stream:
                    output.extend(line)
                    try:
                        self.on_event(status, line)
                    except Exception:
                        # Telemetry must never interrupt delivery or expose raw stream data.
                        continue
            return bytes(output)

        with ThreadPoolExecutor(max_workers=2) as pool, process.stderr as errors:
            stdout = pool.submit(read_output)
            stderr = pool.submit(errors.read)
            try:
                with process.stdin as pipe:
                    pipe.write(stdin)
            except BrokenPipeError:
                pass
            except OSError as exc:
                # Windows says EINVAL for a closed pipe, sometimes before the ended process can be seen as ended.
                if exc.errno != errno.EINVAL and process.poll() is None:
                    raise
            return stdout.result(), stderr.result()

    def _release(self, key: tuple[str, str], active: _ActiveProcess) -> None:
        with self._lock:
            _close_handle(active.process)
            del self._active[key]

    def status(self, agent_id: str, session_id: str) -> ProcessStatus | None:
        with self._lock:
            active = self._active.get((agent_id, session_id))
            return active.running.status if active is not None else None

    def interrupt_turn(self, agent_id: str, session_id: str, turn_id: str) -> bool:
        return self._stop(agent_id, session_id, turn_id)

    def stop(self, agent_id: str, session_id: str) -> bool:
        return self._stop(agent_id, session_id, None)

    def _stop(self, agent_id: str, session_id: str, turn_id: str | None) -> bool:
        with self._lock:
            active = self._active.get((agent_id, session_id))
            if active is None or (turn_id is not None and active.running.status.turn_id != turn_id):
                return False
        with active.cleanup_lock:
            # Collection may have closed the job and process handle since lookup.
            stopped = active.job is not None and active.process.poll() is None
            active.interrupted |= stopped
            self._terminate(active)
        active.running.result()
        return stopped

    def close(self) -> None:
        with self._lock:
            self._closed = True
            keys = list(self._active)
        errors = []
        for agent_id, session_id in keys:
            try:
                self.stop(agent_id, session_id)
            except Exception as exc:
                errors.append(exc)
        if errors:
            raise errors[0]
