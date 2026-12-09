"""Shared conservative cleanup for temporary local processing artifacts."""
from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Iterable


def cleanup_temp_files(
    download_dir: str | os.PathLike[str],
    protected_paths: Iterable[str],
    min_temp_age_seconds: int = 3600,
    base_dir: str | os.PathLike[str] | None = None,
) -> int:
    base = Path(base_dir or Path.cwd()).resolve()
    root_path = Path(download_dir)
    if not root_path.is_absolute():
        if '..' in root_path.parts:
            raise ValueError("Relative download directory cannot escape the project")
        root_path = base / root_path
    root = root_path.resolve()
    # A configured download directory must never make cleanup traverse the
    # project tree (or the filesystem root) after a path typo.
    if root == base or root in base.parents:
        raise ValueError("Download directory cannot contain the project directory")
    if not root.is_dir():
        return 0

    protected = set()
    for raw in protected_paths:
        try:
            candidate = Path(raw)
            if not candidate.is_absolute():
                candidate = base / candidate
            protected.add(candidate.resolve(strict=False))
        except (OSError, RuntimeError, TypeError):
            continue

    cutoff = time.time() - max(0, min_temp_age_seconds)
    deleted = 0
    for current_root, dirs, filenames in os.walk(root, followlinks=False):
        dirs[:] = [name for name in dirs if not (Path(current_root) / name).is_symlink()]
        for filename in filenames:
            if not (filename.endswith((".tmp", ".part")) or ".compressed." in filename or "_compressed." in filename or ".converted." in filename):
                continue
            candidate = Path(current_root) / filename
            try:
                resolved = candidate.resolve(strict=False)
                if resolved != root and root not in resolved.parents:
                    continue
                if any(
                    resolved == item or item in resolved.parents or resolved in item.parents
                    for item in protected
                ):
                    continue
                if filename.endswith((".tmp", ".part")) and candidate.stat().st_mtime > cutoff:
                    continue
                candidate.unlink()
                deleted += 1
            except (OSError, RuntimeError):
                continue
    # Remove only empty nested directories, bottom-up. Never remove the download root.
    for current_root, dirs, _ in os.walk(root, topdown=False, followlinks=False):
        for dirname in dirs:
            directory = Path(current_root) / dirname
            if directory.is_symlink():
                continue
            try:
                directory.rmdir()
            except OSError:
                # Non-empty directories and concurrent filesystem changes are preserved.
                pass
    return deleted
