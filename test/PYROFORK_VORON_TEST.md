# Pyrofork: read-only test on the Voron chat

The test lives entirely under `test/`. It does not change the production bot
or its installed Pyrogram package.

**Maintenance caveat:** Pyrofork 2.3.69 is the published PyPI version selected
for this experiment. Its upstream repository is archived, so this is a
compatibility investigation, not a recommendation to replace production
Pyrogram.

## 1. Create a separate environment

Run from the repository root:

```bash
python3 -m venv test/.venv-pyrofork
test/.venv-pyrofork/bin/python -m pip install --upgrade pip
test/.venv-pyrofork/bin/python -m pip install -r test/requirements-pyrofork.txt
test/.venv-pyrofork/bin/python -c 'import pyrogram; print(pyrogram.__version__, pyrogram.__file__)'
```

Pyrofork is installed only in `test/.venv-pyrofork`; never install it into the
production `venv`, because both distributions provide the `pyrogram`
import namespace.

## 2. Run the diagnostic

The script reads `API_ID`, `API_HASH`, and the existing `STRING_SESSION`
from the project `.env`. It reuses that session string in memory, so no
Telegram login or new authorization is needed and no session file is created.

```bash
test/.venv-pyrofork/bin/python test/diagnose_voron_pyrofork.py
```

The default target is the already configured Voron chat ID
`-1001859045426`. To stop after a smaller sample, use
`--max-messages 500`; use `--max-messages 0` for the full history.

The test client uses `no_updates=True` and shares the existing account
authorization. Run only one copy of this diagnostic at a time.

## 3. Safety and output

The diagnostic only calls chat lookup, forum-topic listing, and history-reading
methods. It does not send messages, download media, join/leave the group,
change settings, or write to the backup database. It records message IDs,
dates, media attribute presence, file metadata, reply/topic fields, and counts;
it does not record message text or captions.

Reports are written under `test/reports/` with mode 0600. Review the report
locally before sharing. If Telegram returns FloodWait, the script records the
requested wait and stops instead of retrying automatically.
