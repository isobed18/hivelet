"""One provider CLI in a pseudo terminal: ConPTY on Windows, a Unix pty elsewhere.

Both variants offer ``pid``, ``read``, ``write``, ``alive``, ``resize`` and ``end``. ``end`` closes the whole
process tree and may be called twice.
"""

from __future__ import annotations

import codecs
import os
import struct
import subprocess
import sys

from .process_manager import _taskkill, _WindowsJobs, end_group

COLUMNS, ROWS = 100, 30


class WindowsPty:
    def __init__(self, command: list[str], cwd: str, env: dict[str, str] | None) -> None:
        from winpty import PTY, WinptyError

        self._closed_error = WinptyError
        self._jobs = _WindowsJobs()
        self._job: int | None = self._jobs.create()
        try:
            self._pty = PTY(COLUMNS, ROWS)
            block = None if env is None else "\0".join(f"{k}={env[k]}" for k in sorted(env, key=str.upper)) + "\0\0"
            if not self._pty.spawn(command[0], cwd=cwd, cmdline=" " + subprocess.list2cmdline(command[1:]), env=block):
                raise OSError("Provider failed to start")
            # ConPTY supplies a PID, not a subprocess.Popen handle.
            handle = self._jobs.api.OpenProcess(0x101, False, self._pty.pid)  # SET_QUOTA | TERMINATE
            try:
                if not handle or not self._jobs.api.AssignProcessToJobObject(self._job, handle):
                    if self._pty.isalive():
                        _taskkill(self._pty.pid)
                    raise OSError("Could not supervise the CLI")
            finally:
                if handle:
                    self._jobs.close(handle)
        except BaseException:
            self.end()
            raise
        self.pid = self._pty.pid

    def read(self) -> str:
        try:
            return self._pty.read(blocking=False)  # version 3 dropped the length argument
        except self._closed_error as exc:
            raise EOFError from exc

    def write(self, text: str) -> None:
        try:
            self._pty.write(text)
        except self._closed_error as exc:
            raise OSError("The provider terminal closed.") from exc

    def alive(self) -> bool:
        try:
            return self._pty.isalive()
        except self._closed_error:
            return False

    def resize(self, columns: int, rows: int) -> None:
        self._pty.set_size(columns, rows)

    def end(self) -> None:
        job, self._job = self._job, None
        if job is not None:
            self._jobs.close(job)  # KILL_ON_JOB_CLOSE


# The child leads a new session. It must claim the terminal itself before the provider starts.
_CLAIM = (
    "import fcntl, os, sys, termios\n"
    "fcntl.ioctl(0, termios.TIOCSCTTY, 0)\n"
    "os.execvp(sys.argv[1], sys.argv[1:])\n"
)


class UnixPty:
    def __init__(self, command: list[str], cwd: str, env: dict[str, str] | None) -> None:
        import pty

        self._master, slave = pty.openpty()
        self._decode = codecs.getincrementaldecoder("utf-8")("replace").decode
        self._ended = False
        try:
            self.resize(COLUMNS, ROWS)
            self._process = subprocess.Popen(
                [sys.executable, "-c", _CLAIM, *command], cwd=cwd, stdin=slave, stdout=slave, stderr=slave,
                env={"TERM": "xterm-256color", **(os.environ if env is None else env)}, start_new_session=True,
            )
        except BaseException:
            os.close(self._master)
            raise
        finally:
            os.close(slave)
        os.set_blocking(self._master, False)
        self.pid = self._process.pid

    def read(self) -> str:
        try:
            data = os.read(self._master, 16384)
        except BlockingIOError:
            return ""
        except OSError as exc:  # Linux reports EIO once the last program closed the terminal
            raise EOFError from exc
        if not data:
            raise EOFError
        return self._decode(data)

    def write(self, text: str) -> None:
        import select

        data = text.encode("utf-8")
        while data:
            if not select.select([], [self._master], [], 5)[1]:
                raise OSError("The provider terminal does not accept input.")
            data = data[os.write(self._master, data):]

    def alive(self) -> bool:
        return self._process.poll() is None

    def resize(self, columns: int, rows: int) -> None:
        import fcntl
        import termios

        fcntl.ioctl(self._master, termios.TIOCSWINSZ, struct.pack("HHHH", rows, columns, 0, 0))

    def end(self) -> None:
        if self._ended:
            return
        self._ended = True
        try:
            end_group(self.pid, self._process.poll)
        finally:
            os.close(self._master)


def open_pty(command: list[str], cwd: str, env: dict[str, str] | None) -> WindowsPty | UnixPty:
    return (WindowsPty if sys.platform == "win32" else UnixPty)(command, cwd, env)
