"""Bounded-memory readers for rotating application logs."""
from __future__ import annotations

from pathlib import Path


def read_log_page(
    path: str | Path,
    page: int = 1,
    lines_per_page: int = 25,
) -> tuple[list[str], int]:
    """Return one page from the end of a log without loading the whole file.

    Page 1 is the newest page, matching the Telegram bot's existing UI.
    The file is scanned twice so memory use is limited to one page.
    """
    if lines_per_page <= 0:
        raise ValueError("lines_per_page must be positive")

    with Path(path).open("r", encoding="utf-8", errors="ignore") as stream:
        total_lines = sum(1 for _ in stream)

    if total_lines == 0:
        return [], 0

    total_pages = (total_lines + lines_per_page - 1) // lines_per_page
    page = max(1, min(page, total_pages))
    page_index = total_pages - page
    start = page_index * lines_per_page
    end = min(start + lines_per_page, total_lines)

    selected: list[str] = []
    with Path(path).open("r", encoding="utf-8", errors="ignore") as stream:
        for index, line in enumerate(stream):
            if index >= end:
                break
            if index >= start:
                selected.append(line)

    return selected, total_pages
