# Проверка Pyrofork на чате tg2ya

Изолированная read-only диагностика. Скрипт не меняет production, не отправляет сообщения и не скачивает медиа. Используется существующая `STRING_SESSION`; повторная авторизация не выполняется.

Чат: `-1003898667691`.

## Запуск

Из корня репозитория:

```bash
test/.venv-pyrofork/bin/python -m py_compile test/diagnose_tg2ya_pyrofork_algorithms.py
test/.venv-pyrofork/bin/python test/diagnose_tg2ya_pyrofork_algorithms.py
```

По умолчанию читается вся доступная история. Если контрольные точки A и B уже созданы, классификацию можно повторить без подключения к Telegram:

```bash
test/.venv-pyrofork/bin/python test/diagnose_tg2ya_pyrofork_algorithms.py --offline-classify
```

В старых checkpoint-файлах не сохранены флаги `round_message` и `voice`. Поэтому офлайн-режим явно помечает `video_note`/`voice`, если их тип подтверждается соответствующей записью алгоритма A; число таких выводов отражается в отчёте. Это не новый запрос к Telegram.

Для короткого контрольного прогона:

```bash
test/.venv-pyrofork/bin/python test/diagnose_tg2ya_pyrofork_algorithms.py --max-messages 300
```

## Алгоритмы

- **A — high-level:** `get_chat_history()`, разбор Pyrofork Message и его полей photo/video/document/audio и др.; прогресс и контрольные точки группируются по 100 сообщений.
- **B — raw MTProto:** `messages.GetHistory(limit=100)`, разбор сырых media-конструкторов и атрибутов документа.
- **C — offline classifier:** повторная классификация уже полученных raw-страниц по типам media и DocumentAttribute; дополнительных запросов к Telegram не делает. Нормализует категории в стиле high-level Pyrofork: `photo`, `video`, `video_note`, `audio`, `voice`, `animation`, `sticker`, `document`. Для видео учитывается `DocumentAttributeVideo`; один MIME `video/mp4` без этого атрибута оставляет файл в `document`. Также формируется сравнение A и C по каждому общему ID. Флаг `--offline-classify` использует только существующие checkpoint A/B и гарантирует ноль запросов к Telegram.

Между пачками выдерживается пауза 2 секунды. FloodWait до 60 секунд в raw-проходе обрабатывается ожиданием; более длительный FloodWait останавливает проход с сохранением контрольной точки. Скрипт не пытается обходить ограничения Telegram.

## Результаты

В `test/reports/` создаются:
- отдельные checkpoint-файлы A и B с метаданными и ID сообщений;
- итоговый JSON с количественными сводками, сравнением ID проходов и расхождениями классификации A против C.

Тексты сообщений и подписи к медиа не сохраняются. Файлы медиа не загружаются. Файлы отчётов создаются с правами доступа `0600`.


## Проверка распределения файлов по папкам тем

Отдельный read-only проход повторяет правило `TelegramDownloader.get_topic_id_from_message()` из `telegram_client.py`. Сначала получает полный список тем через raw `messages.GetForumTopics`, затем читает историю чата пачками по 100 сообщений. Медиа не скачиваются.

Запуск:

```bash
test/.venv-pyrofork/bin/python -m py_compile test/diagnose_tg2ya_pyrofork_topic_folders.py
test/.venv-pyrofork/bin/python test/diagnose_tg2ya_pyrofork_topic_folders.py
```

Отчёт `tg2ya_pyrofork_topic_folders_*.json` содержит:
- количество файлов по каждой теме и по итоговому имени папки;
- ID и название темы, назначенные каждому файловому сообщению;
- список ID файлов в каждой теме;
- первое файловое сообщение темы (минимальный message_id), включая проверку, является ли оно корневым сообщением темы;
- файлы, назначенные в `general`, неизвестные topic_id и совпадения имён папок после очистки;
- контрольные числа по темам с файлами и без файлов.

Алгоритм назначения topic_id и очистки имени папки повторяет production-функции. Это аудит логики распределения по истории Telegram; он не изменяет БД и не подтверждает наличие уже загруженных файлов на Яндекс.Диске. Сверка с БД выполняется отдельно после анализа отчёта.


### Уточнение диагностики topic_id

Для Pyrofork сначала проверяются явные поля `message_thread_id`, `topic_id`, `topic.id`, затем high-level и вложенные MTProto-поля `reply_to`, и только после этого применяется fallback production-логики. В отчёте дополнительно сохраняются присутствующие поля и `topic_id_source_counts`, чтобы было видно, откуда взят ID темы. Это диагностическое расширение; production-код не меняется.
