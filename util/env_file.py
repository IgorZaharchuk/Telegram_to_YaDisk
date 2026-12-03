"""Safe updates for key/value entries in the installer-managed .env file."""

import os
import tempfile
from pathlib import Path


def update_env_value(path: str, key: str, value: str) -> None:
    """Atomically replace one .env key without interpreting its value as code."""
    if not key or any(char in key for char in "=\r\n\x00"):
        raise ValueError("Invalid environment key")
    if any(char in value for char in "\r\n\x00"):
        raise ValueError("Environment values must be a single line")

    env_path = Path(path)
    lines = env_path.read_text(encoding="utf-8").splitlines() if env_path.exists() else []
    prefix = f"{key}="
    updated = []
    replaced = False
    for line in lines:
        if line.startswith(prefix):
            if not replaced:
                updated.append(prefix + value)
                replaced = True
        else:
            updated.append(line)
    if not replaced:
        updated.append(prefix + value)

    fd, temporary_path = tempfile.mkstemp(
        prefix=f".{env_path.name}.", dir=str(env_path.parent), text=True
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write("\n".join(updated) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        # .env may contain Telegram/Yandex credentials. Never carry forward
        # permissive permissions from an existing file when replacing it.
        os.chmod(temporary_path, 0o600)
        os.replace(temporary_path, env_path)
    except BaseException:
        try:
            os.unlink(temporary_path)
        except FileNotFoundError:
            pass
        raise
