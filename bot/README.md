Короткая инструкция:

1) Положить токен бота и OWNER_ID в секреты/переменные окружения: BOT_TOKEN, OWNER_ID
2) Установить зависимости: pip install -r requirements.txt
3) Деплой в Yandex Functions (см. yc_deploy.md)

S3 (Yandex Object Storage)
- Если хотите хранить расписания в object storage, задайте переменные окружения:
  - AWS_ACCESS_KEY_ID
  - AWS_SECRET_ACCESS_KEY
  - S3_BUCKET (по умолчанию `brpct-schedules`)
  - S3_ENDPOINT (по умолчанию `https://storage.yandexcloud.net`)
- Скрипт попытается создать бакет автоматически (если есть права).

Команды бота (пользователь):
- /list — список групп
- /get <группа> — получить расписание группы
- /subscribe <группа> — подписаться
- /unsubscribe <группа>

Владелец (OWNER_ID):
- отправить файл .xlsx как документ в чат с ботом — бот распарсит и сохранит
- /broadcast — разослать всем подписчикам

Файлы хранятся локально в /tmp/brpct_data (или в DATA_DIR если переопределено)
