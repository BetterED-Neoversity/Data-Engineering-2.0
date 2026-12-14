# Шаблон налаштувань підключення до Kafka для тем 5, 6 і фінального проєкту.
# Скопіюйте цей файл у configs.py і вкажіть дані, які отримали в LMS.
# configs.py додано до .gitignore — не публікуйте свої паролі в репозиторії.

kafka_config = {
    "bootstrap_servers": ["<host>:<port>"],
    "username": "<username>",
    "password": "<password>",
    "security_protocol": "SASL_PLAINTEXT",
    "sasl_mechanism": "PLAIN",
}
