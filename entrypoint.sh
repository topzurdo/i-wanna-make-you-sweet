#!/bin/bash
set -e

# Создаём необходимые директории
mkdir -p /var/lib/asterisk/sounds/custom
chmod -R 777 /var/lib/asterisk/sounds/custom

# Запускаем Flask приложение
echo "Starting AI Caller API..."
exec python3 ai_caller.py
