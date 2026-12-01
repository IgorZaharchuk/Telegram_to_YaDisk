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
) -> int:
    root = Path(download_dir).resolve()
    if not root.is_dir():
        return 0

    protected = set()
    for raw in protected_paths:
        try:
            protected.add(Path(raw).resolve(strict=False))
        except (OSError, RuntimeError, TypeError):
            continue

    cutoff = time.time() - max(0, min_temp_age_seconds)
    deleted = 0
    for current_root, dirs, filenames in os.walk(root, followlinks=False):
        dirs[:] = [name for name in dirs if not (Path(current_root) / name).is_symlink()]
        for filename in filenames:
            if not (filename.endswith(".tmp") or ".compressed." in filename or "_compressed." in filename or ".converted." in filename):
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
                if filename.endswith(".tmp") and candidate.stat().st_mtime > cutoff:
                    continue
                candidate.unlink()
                deleted += 1
            except (OSError, RuntimeError):
                continue
    return deleted
