Деплой (кратко):

1. Создать функцию в Yandex Cloud (Python 3.11/3.12).
2. Добавить секреты/переменные:
   - BOT_TOKEN
   - OWNER_ID
3. Загрузить файлы проекта (или собрать zip с содержимым каталога `bot/`).
4. Настроить HTTP trigger (public) и привязать callback URL как webhook у Telegram: 
   https://api.telegram.org/bot<BOT_TOKEN>/setWebhook?url=<https_endpoint>
5. Убедиться, что у функции есть разрешения на доступ к S3 (если хотите выгружать в bucket).

S3 notes:
- Задайте секреты AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY в Yandex Function (они используются библиотекой boto3).
- Переменная окружения S3_BUCKET по умолчанию `brpct-schedules`. Можно оставить пустой — тогда S3 не будет использован.
- Функция попытается создать бакет при первом запуске (если есть права).
Примечание: для теста можно отправлять POST запросы в функцию с телеграм-структурой update.
