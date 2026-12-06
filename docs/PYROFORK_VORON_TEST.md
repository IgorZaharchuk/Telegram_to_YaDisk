# Pyrofork: read-only test on the Voron chat

This is an isolated experiment. It does not change the production bot or its
Pyrogram installation.

**Maintenance caveat:** Pyrofork 2.3.69 is the latest published stable PyPI
release found for this test, but its upstream GitHub repository was archived
on 14 September 2026. Treat it as a compatibility experiment, not yet as a
recommended production dependency.

## 1. Create a separate environment

Run from the repository root:

```bash
python3 -m venv .venv-pyrofork
. .venv-pyrofork/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements-pyrofork-test.txt
python -c 'import pyrogram; print(pyrogram.__version__, pyrogram.__file__)'
```

The expected package version is Pyrofork 2.3.69. Do not install it into the
production `venv` and do not uninstall or replace Pyrogram there.

## 2. Run the diagnostic

The script reads `API_ID` and `API_HASH` from the project `.env`. It does
not read or use `STRING_SESSION`, the production `user_session`, or the
project database.

```bash
.venv-pyrofork/bin/python tools/diagnose_voron_pyrofork.py
```

At first launch, Pyrofork will ask for Telegram login details. This creates a
separate session under `~/.local/share/tg2ya-pyrofork`. Do not copy the
production session into that directory.

The default target is the already configured Voron chat ID
`-1001859045426`. To stop after a smaller sample, use
`--max-messages 500`; use `--max-messages 0` for the full history.

## 3. Safety and output

The diagnostic only calls chat lookup, forum-topic listing, and history-reading
methods. It does not send messages, download media, join/leave the group,
change settings, or write to the backup database. It records message IDs,
dates, media attribute presence, file metadata, reply/topic fields, and counts;
it does not record message text or captions.

The JSON report is written with mode 0600. Review it locally before sharing.
If Telegram returns FloodWait, the script records the requested wait and stops
instead of retrying automatically.
