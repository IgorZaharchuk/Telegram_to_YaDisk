# Pyrofork: read-only test on the Voron chat

All experimental files live under `test/`. The production bot, its installed
Pyrogram package, and backup database are not modified.

**Maintenance caveat:** Pyrofork 2.3.69 is the published version selected for
this experiment. Its upstream repository is archived; this is a compatibility
investigation, not a recommendation to replace production Pyrogram.

## 1. Separate environment

Run from the repository root:

```bash
python3 -m venv test/.venv-pyrofork
test/.venv-pyrofork/bin/python -m pip install --upgrade pip
test/.venv-pyrofork/bin/python -m pip install -r test/requirements-pyrofork.txt
test/.venv-pyrofork/bin/python -c 'import pyrogram; print(pyrogram.__version__, pyrogram.__file__)'
```

Pyrofork must stay in `test/.venv-pyrofork`: both distributions provide the
`pyrogram` import namespace.

## 2. Existing broad-history diagnostic

This was already run and produced the initial Pyrofork result:

```bash
test/.venv-pyrofork/bin/python test/diagnose_voron_pyrofork.py --max-messages 0
```

It reads the global chat history and records high-level media attributes.
It is not the per-topic diagnostic described below.

## 3. Resumable per-topic diagnostic

The new script uses raw MTProto `messages.GetForumTopics` to enumerate topics
and `messages.GetReplies` to read each topic's replies (the high-level
`get_forum_topics()` in this Pyrofork release has an argument-name bug).
Each reply page is capped at 100 messages. It pauses after every
`GetReplies` request, including short and empty final pages and transitions
between topics. The default pause is two seconds (`--delay` can override it).
On Telegram `FloodWait` up to 60 seconds, it waits for the requested interval
plus a one-second safety margin and retries the same request. If Telegram asks
for more than 60 seconds, the script saves its checkpoint and stops instead of
waiting for minutes or hours; continue later with `--resume`. It inspects raw media constructors
(`MessageMediaPhoto`, `MessageMediaDocument`, etc.) and document attributes,
without downloading any file or saving message text/captions. Telegram’s
General topic (id=1) is intentionally excluded from `GetReplies`: its messages
are not a normal reply thread, so use the already generated full-history report
(`voron_pyrofork_20261206_153432.json`) for General. The per-topic report marks
this exclusion explicitly.

Start a fresh run:

```bash
test/.venv-pyrofork/bin/python test/diagnose_voron_topics_pyrofork.py
```

If the process is interrupted for another reason, resume using the same
checkpoint:

```bash
test/.venv-pyrofork/bin/python test/diagnose_voron_topics_pyrofork.py --resume
```

Do not delete or rename `test/reports/voron_topics_checkpoint.json` between
runs. To start a completely new scan, move that checkpoint aside or choose a
new path with `--checkpoint`. Each completed run writes a separate timestamped
JSON report under `test/reports/`.

The checkpoint stores topic IDs, per-topic offsets, message IDs and limited
media metadata; it is written atomically with file mode 0600. It contains no
message text or captions. The diagnostic shares the existing
`STRING_SESSION` in memory, uses `no_updates=True`, creates no new Telegram
authorization, and must not run concurrently with another process using the
same session.

## 4. Safety

Both diagnostics are read-only: no messages are sent, no media is downloaded,
the group is not joined/left, settings are not changed, and the backup database
is not accessed. Review reports locally before sharing; they contain chat and
topic names, message IDs, dates, and media metadata.
