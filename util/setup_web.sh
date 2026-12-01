#!/usr/bin/env bash
set -euo pipefail

# Non-destructive web setup. Reverse-proxy, authentication and TLS are managed
# by the server owner; this script must never replace existing Nginx/SSL files.
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

echo "Установка зависимостей веб-панели..."
if [[ -x "$PROJECT_DIR/venv/bin/python" ]]; then
    "$PROJECT_DIR/venv/bin/python" -m pip install flask gunicorn python-dotenv requests
else
    python3 -m pip install --user flask gunicorn python-dotenv requests
fi

echo
echo "Зависимости установлены."
echo "Скрипт не изменял Nginx, htpasswd, сертификаты, SSL или сайты."
echo "Запуск веб-панели (из каталога проекта):"
echo "  venv/bin/gunicorn -w 1 -b 127.0.0.1:5000 web.server:app --timeout 30"
echo
echo "Настройте существующий reverse proxy вручную, сохранив текущую авторизацию и TLS."
