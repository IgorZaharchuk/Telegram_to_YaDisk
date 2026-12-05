#!/usr/bin/env bash
set -euo pipefail

# Non-destructive web setup. Reverse-proxy, authentication and TLS are managed
# by the server owner; this script must never replace existing Nginx/SSL files.
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT_PARENT="$(dirname "$PROJECT_DIR")"
cd "$PROJECT_DIR"

echo "Установка зависимостей веб-панели..."
if [[ ! -x "$PROJECT_DIR/venv/bin/python" ]]; then
    python3 -m venv "$PROJECT_DIR/venv"
fi
"$PROJECT_DIR/venv/bin/python" -m pip install --upgrade pip
"$PROJECT_DIR/venv/bin/python" -m pip install -r "$PROJECT_DIR/requirements.txt"

echo
echo "Настройка доступа Nginx к статическим файлам..."
if ! id www-data >/dev/null 2>&1; then
    echo "Пользователь www-data не найден; ACL для Nginx не настраивался."
    echo "Проверьте пользователя worker-процессов Nginx и права на путь к static-файлам."
else
    if ! command -v setfacl >/dev/null 2>&1; then
        sudo apt-get install -y acl
    fi
    if ! command -v setfacl >/dev/null 2>&1; then
        echo "Не удалось установить setfacl; доступ Nginx к CSS не настроен." >&2
        exit 1
    fi

    # Nginx (www-data) needs directory traversal, not permission to list/read
    # the user's home directory. Project/static files keep their own permissions.
    sudo setfacl -m u:www-data:--x "$PROJECT_PARENT"
    getfacl -cp "$PROJECT_PARENT" | grep -Fx 'user:www-data:--x' >/dev/null
    echo "Nginx получил только право прохода через: $PROJECT_PARENT"
fi

echo
echo "Зависимости и права доступа настроены."
echo "Скрипт не изменял Nginx, htpasswd, сертификаты, SSL или сайты."
echo "Запуск веб-панели (из каталога проекта):"
echo "  venv/bin/gunicorn -w 1 -b 127.0.0.1:5000 web.server:app --timeout 30"
echo
echo "Настройте существующий reverse proxy вручную, сохранив текущую авторизацию и TLS."
