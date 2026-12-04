"""Compatibility bootstrap for Pyrogram 2.x on Python 3.14+."""

import asyncio
import sys


def ensure_pyrogram_event_loop() -> None:
    """Create the legacy default loop Pyrogram expects during module import."""
    if sys.version_info < (3, 14):
        return
    try:
        asyncio.get_event_loop()
    except RuntimeError:
        asyncio.set_event_loop(asyncio.new_event_loop())
