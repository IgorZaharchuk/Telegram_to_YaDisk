"""Safe process ownership and single-instance helpers for the backup worker."""
from __future__ import annotations

import fcntl
import json
import os
import signal
import tempfile
from pathlib import Path
from typing import Optional

import psutil


def acquire_instance_lock(lock_path: str | os.PathLike[str]) -> Optional[int]:
    """Acquire an exclusive lifetime lock; return its fd or None if already held."""
    path = Path(lock_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def release_instance_lock(fd: int) -> None:
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def is_instance_locked(lock_path: str | os.PathLike[str]) -> bool:
    path = Path(lock_path)
    try:
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    except OSError:
        return True
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


def _read_record(pid_file: str | os.PathLike[str]) -> Optional[dict]:
    try:
        raw = Path(pid_file).read_text(encoding="utf-8").strip()
        try:
            record = json.loads(raw)
            if isinstance(record, dict):
                return record
            # Legacy versions stored only the PID as plain decimal text.
            # A numeric PID is valid JSON too, so handle it explicitly.
            if type(record) is int and record > 1:
                return {"pid": record, "script": None, "start_time": None}
            return None
        except json.JSONDecodeError:
            return {"pid": int(raw), "script": None, "start_time": None}
    except (OSError, ValueError, TypeError):
        return None


def write_pid_file(pid_file: str | os.PathLike[str], pid: int, script: str) -> None:
    process = psutil.Process(pid)
    record = {
        "pid": int(pid),
        "script": str(Path(script).resolve()),
        "start_time": process.create_time(),
    }
    path = Path(pid_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(record, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def _matches_main(pid: int, script: str, expected_start: Optional[float]) -> bool:
    try:
        process = psutil.Process(pid)
        if not process.is_running() or process.status() == psutil.STATUS_ZOMBIE:
            return False
        if expected_start is not None and abs(process.create_time() - float(expected_start)) > 0.02:
            return False
        expected = Path(script).resolve()
        cwd = Path(process.cwd())
        for argument in process.cmdline():
            candidate = Path(argument)
            if candidate.name != "main.py":
                continue
            if not candidate.is_absolute():
                candidate = cwd / candidate
            if candidate.resolve() == expected:
                return True
        return False
    except (psutil.NoSuchProcess, psutil.ZombieProcess, ProcessLookupError, OSError, RuntimeError, ValueError):
        return False
    except psutil.AccessDenied:
        return False


def find_owned_script_process(
    script: str | os.PathLike[str], exclude_pid: Optional[int] = None
) -> Optional[int]:
    """Find an existing process executing this exact script from its resolved path."""
    expected = Path(script).resolve()
    for process in psutil.process_iter(['pid', 'cmdline', 'cwd', 'status']):
        try:
            pid = int(process.info['pid'])
            if pid <= 1 or pid == exclude_pid or process.info.get('status') == psutil.STATUS_ZOMBIE:
                continue
            cwd = Path(process.info.get('cwd') or '/')
            for argument in process.info.get('cmdline') or ():
                candidate = Path(argument)
                if candidate.name != expected.name:
                    continue
                if not candidate.is_absolute():
                    candidate = cwd / candidate
                if candidate.resolve() == expected:
                    return pid
        except (psutil.NoSuchProcess, psutil.ZombieProcess, psutil.AccessDenied, OSError, RuntimeError, TypeError, ValueError):
            continue
    return None

def get_owned_main_identity(
    pid_file: str | os.PathLike[str], script: str
) -> Optional[tuple[int, float]]:
    """Return the validated PID and creation time for one owned main.py process."""
    record = _read_record(pid_file)
    if not record:
        return None
    try:
        pid = int(record["pid"])
    except (KeyError, TypeError, ValueError):
        return None
    if pid <= 1 or not _matches_main(pid, script, record.get("start_time")):
        return None
    recorded_script = record.get("script")
    if recorded_script and Path(recorded_script).resolve() != Path(script).resolve():
        return None
    try:
        return pid, psutil.Process(pid).create_time()
    except (psutil.NoSuchProcess, psutil.ZombieProcess, ProcessLookupError, OSError):
        return None


def get_owned_main_pid(pid_file: str | os.PathLike[str], script: str) -> Optional[int]:
    identity = get_owned_main_identity(pid_file, script)
    return identity[0] if identity else None


def is_main_running(
    pid_file: str | os.PathLike[str],
    lock_file: str | os.PathLike[str],
    script: str | os.PathLike[str],
) -> bool:
    """Check both the worker lifetime lock and its validated PID record."""
    return is_instance_locked(lock_file) or get_owned_main_pid(pid_file, str(script)) is not None


def signal_owned_main(
    pid_file: str | os.PathLike[str], script: str, sig: int,
    expected_identity: Optional[tuple[int, float]] = None,
) -> bool:
    record = _read_record(pid_file)
    if not record:
        return False
    try:
        pid = int(record["pid"])
    except (KeyError, TypeError, ValueError):
        return False
    if pid <= 1 or not _matches_main(pid, script, record.get("start_time")):
        return False
    if expected_identity is not None:
        expected_pid, expected_start = expected_identity
        if pid != expected_pid:
            return False
        try:
            current_start = psutil.Process(pid).create_time()
        except (psutil.NoSuchProcess, psutil.ZombieProcess, ProcessLookupError, OSError):
            return False
        if abs(current_start - float(expected_start)) > 0.02:
            return False

    # pidfd pins the process identity and avoids signalling a reused PID.
    pidfd_open = getattr(os, "pidfd_open", None)
    pidfd_send = getattr(signal, "pidfd_send_signal", None)
    if pidfd_open and pidfd_send:
        try:
            fd = pidfd_open(pid, 0)
            try:
                if not _matches_main(pid, script, record.get("start_time")):
                    return False
                pidfd_send(fd, sig)
                return True
            finally:
                os.close(fd)
        except (OSError, ProcessLookupError):
            return False

    try:
        process = psutil.Process(pid)
        if not _matches_main(pid, script, record.get("start_time")):
            return False
        process.send_signal(sig)
        return True
    except (psutil.NoSuchProcess, psutil.ZombieProcess, ProcessLookupError, OSError):
        return False


def remove_pid_file(pid_file: str | os.PathLike[str], pid: int) -> bool:
    record = _read_record(pid_file)
    if not record or record.get("pid") != pid:
        return False
    try:
        current_start = psutil.Process(pid).create_time()
        if record.get("start_time") is not None and abs(
            current_start - float(record["start_time"])
        ) > 0.02:
            return False
        Path(pid_file).unlink()
        return True
    except (OSError, psutil.Error, ValueError, TypeError):
        return False
