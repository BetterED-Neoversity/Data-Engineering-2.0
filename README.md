# Data Engineering 2.0

Код до прикладів із конспектів дисципліни Data Engineering (Neoversity). Склонуйте репозиторій на початку курсу: приклади знадобляться і під час читання конспектів, і для домашніх завдань.

## Структура

Номер папки відповідає номеру теми курсу. До тем 1, 2 і 9 окремого коду немає.

| Папка | Тема | Що всередині |
|---|---|---|
| `lecture-3` | Тема 3. Apache Spark. Основи і синтаксис | Фільтрація, агрегації, join, lazy execution і cache |
| `lecture-4` | Тема 4. Apache Spark. Оптимізація та Spark UI | Аналіз виконання в Spark UI, join і shuffle |
| `lecture-5` | Тема 5. Apache Kafka | Створення топіка, producer, consumer |
| `lecture-6` | Тема 6. Spark Streaming | Стримінг із CSV, режими виведення, watermark, Spark + Kafka |
| `lecture-7` | Тема 7. Apache Airflow | Перший DAG із розгалуженням, робота з MySQL і сенсором |
| `lecture-8` | Тема 8. Multi-hop datalake у Databricks | Перехід landing → bronze у Databricks |
| `lecture-10` | Тема 10. Огляд Data Engineering Tools. Частина 2 | Приклад на Apache Flink (PyFlink) |
| `lecture-11` | Тема 11. Підготовка до фінального проєкту | Читання з MySQL через JDBC, `foreachBatch` |

## Версії

Приклади розраховані на ті самі версії, що й інструкції з налаштування середовища в «Огляді дисципліни»:

- Apache Spark / PySpark **4.1.2** (версії Spark і PySpark мають збігатися), Java **17**;
- конектор Kafka для Spark: `org.apache.spark:spark-sql-kafka-0-10_2.13` тієї самої версії, що й ваш Spark;
- Apache Airflow **3.x**;
- Python-бібліотека `kafka-python` для прикладів теми 5.

## Підготовка

1. Датасет `nuek-vuh3.csv` для тем 3 і 4 завантажте за посиланням із конспекту теми 3 і покладіть у папку, з якої запускаєте скрипт.
2. Для прикладів із Kafka (теми 5, 6) створіть поруч зі скриптами файл `configs.py` зі словником `kafka_config` (ключі `bootstrap_servers`, `username`, `password`, `security_protocol`, `sasl_mechanism`) і вкажіть дані для підключення з LMS. Не додавайте `configs.py` у свій публічний репозиторій.
3. Скрипти з `lecture-8` запускаються в ноутбуці Databricks, де об'єкт `spark` уже створено.
