# Правки в репозиторії Data-Engineering-2.0 (для валідації автором)

Кожна правка: що було → що стало → чому. Повний построковий diff — у файлі `repo_changes.patch`.

## 1. README.md
- **Було:** один рядок `# DATA-ENGNEERING` (з помилкою в назві).
- **Стало:** опис репозиторію, таблиця «папка → тема курсу», цільові версії (Spark 4.1.2, Java 17, Airflow 3.x, конектор `_2.13`), кроки підготовки.
- **Чому:** в огляді дисципліни сказано, що репозиторій варто склонувати одразу, але без README студент не бачить, яка папка до якої теми і на які версії розраховано код.

## 2. configs.example.py (новий) і .gitignore (новий)
- **Було:** скрипти теми 5 і `lecture-6/4_spark_kafka.py` імпортують `from configs import kafka_config`, але файлу `configs.py` в репозиторії немає — скрипти падають з `ModuleNotFoundError`.
- **Стало:** шаблон `configs.example.py` з потрібними ключами; `configs.py`, датасети та чекпоінти — у `.gitignore`.
- **Чому:** студенти отримують робочий шаблон і не публікують свої паролі у власних публічних репозиторіях (саме так вимагається здавати ДЗ).

## 3. lecture-6/4_spark_kafka.py — ⚠️ безпека + версія конектора
- **Було:** пароль Kafka-брокера і його IP були прописані відкритим текстом (двічі) у публічному репозиторії; конектори `spark-streaming-kafka-0-10_2.12:3.5.1` і `spark-sql-kafka-0-10_2.12:3.5.1`.
- **Стало:** параметри підключення беруться з `kafka_config`; конектор `spark-sql-kafka-0-10_2.13:4.1.2` (змінна `SPARK_VERSION`); пакет DStreams прибрано; додано відсутній імпорт `StringType`.
- **Чому:** курс перейшов на Spark 4.x (Scala 2.13), а конектор має збігатися з версією Spark — так сказано в зелених правках до ДЗ теми 6, теми 11 і фінального проєкту. `StringType` використовувався в схемі, але не імпортувався (`from pyspark.sql.functions import *` його не дає).
- **Важливо:** пароль уже був публічним, тому його треба **змінити на брокері**. Прибрати його з коду недостатньо: він лишається в історії комітів.

## 4. lecture-4/2_sparkui_joins.py
- **Було:** `nuek_repart.join(nuek_repart, nuek_df.zipcode_of_incident == nuek_df.zipcode_of_incident, 'inner')`.
- **Стало:** self-join через псевдоніми `l` / `r` з умовою `col("l.zipcode_of_incident") == col("r.zipcode_of_incident")`.
- **Чому:** стара умова посилається на ту саму колонку з обох боків, тож Spark отримує неоднозначну умову (по суті декартів добуток), а не join за індексом.

## 5. lecture-7/1_first_dag.py — Airflow 3
- **Було:** `from airflow import DAG`, `from airflow.operators.python import ...`, `schedule_interval=`.
- **Стало:** `from airflow.sdk import DAG`, `from airflow.providers.standard.operators.python import ...`, `schedule=`.
- **Чому:** конспект теми 7 побудовано на Airflow 3, а в ньому `schedule_interval` прибрано, Python-оператори винесено в провайдер standard.

## 6. lecture-7/2_mysql_operator.py — Airflow 3
- **Було:** `MySqlOperator`, `airflow.sensors.sql.SqlSensor`, `schedule_interval=None`, задача `mark_success` з `dag_run.set_state(State.SUCCESS)` і `provide_context=True`.
- **Стало:** `SQLExecuteQueryOperator` (`conn_id=`), `SqlSensor` з `airflow.providers.common.sql`, `schedule=None`, у сенсора `soft_fail=True` замість задачі `mark_success`, для refresh — `split_statements=True`, SQL-коментарі `#` → `--`.
- **Чому:** в Airflow 3 `MySqlOperator` і `provide_context` прибрано. Задачі більше не мають прямого доступу до бази метаданих, тому `dag_run.set_state()` всередині задачі не працює. `soft_fail=True` дає той самий результат: якщо даних немає що оновлювати, сенсор і refresh пропускаються, а запуск DAG завершується успішно.
- **Для автора:** звірте, будь ласка, з кодом у конспекті теми 7. Якщо конспект досі показує `mark_success`, код у конспекті і в репозиторії треба узгодити.

## 7. lecture-11/2_for_each_batch.py
- **Було:** у функції використано невизначену змінну `kafka_df`; опечатка `musql_server`.
- **Стало:** `kafka_df` формується з `batch_df` (рядок пакується в JSON-колонку `value`); `mysql_server`; коментар про те, що це фрагмент і решта змінних визначається раніше.

## Не змінювалося, але варто перевірити автору
- `lecture-3/2_joins.py`: `cast(TimestampType())` для текстових дат. У Spark 4.x увімкнено ANSI mode, тож нерозпізнаний формат дати дасть помилку, а не NULL. Конспект теми 3 це пояснює. Варто перевірити, чи датасет парситься без помилок, або явно задати формат через `to_timestamp(col, "MM/dd/yyyy hh:mm:ss a")`.
- `lecture-11/1_spark_to_rds.py`: публічний IP бази залишено, логін і пароль — заглушки. Узгодьте, чи має IP бути в публічному репозиторії.
- `lecture-8/2_land_to_bronze_2.py`: `pk_list.pop()` змінює список, переданий у функцію. На роботу прикладу це не впливає, але для навчального коду краще передавати копію (`list(pk_list)`).
