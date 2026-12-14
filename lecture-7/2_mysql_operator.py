from datetime import datetime
# Airflow 3.x: DAG — з Task SDK; SQL-оператор і сенсор — з провайдера common.sql
# (MySqlOperator прибрано, замість нього SQLExecuteQueryOperator з MySQL-з'єднанням)
from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

# Аргументи за замовчуванням для DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 8, 4, 0, 0),
}

# Назва з'єднання з базою даних MySQL
connection_name = "goit_mysql_db"

# Визначення DAG
with DAG(
        'working_with_mysql_db',
        default_args=default_args,
        schedule=None,  # DAG не має запланованого інтервалу виконання
        catchup=False,  # Вимкнути запуск пропущених задач
        tags=["oleksiy"]  # Теги для класифікації DAG
) as dag:

    # Завдання для створення схеми бази даних (якщо не існує)
    create_schema = SQLExecuteQueryOperator(
        task_id='create_schema',
        conn_id=connection_name,
        sql="""
        CREATE DATABASE IF NOT EXISTS oleksiy;
        """
    )

    # Завдання для створення таблиці (якщо не існує)
    create_table = SQLExecuteQueryOperator(
        task_id='create_table',
        conn_id=connection_name,
        sql="""
        CREATE TABLE IF NOT EXISTS oleksiy.games (
        `edition` text,
        `edition_id` int DEFAULT NULL,
        `edition_url` text,
        `year` int DEFAULT NULL,
        `city` text,
        `country_flag_url` text,
        `country_noc` text,
        `start_date` text,
        `end_date` text,
        `competition_date` text,
        `isHeld` text
        );
        """
    )

    # Сенсор для порівняння кількості рядків у таблицях `oleksiy.games` і `olympic_dataset.games`
    check_for_data = SqlSensor(
        task_id='check_if_counts_same',
        conn_id=connection_name,
        sql="""WITH count_in_copy AS (
                select COUNT(*) nrows_copy from oleksiy.games
                ),
                count_in_original AS (
                select COUNT(*) nrows_original from olympic_dataset.games
                )
               SELECT nrows_copy <> nrows_original FROM count_in_copy
               CROSS JOIN count_in_original
               ;""",
        mode='poke',  # Режим перевірки: періодична перевірка умови
        poke_interval=5,  # Перевірка кожні 5 секунд
        timeout=6,  # Тайм-аут після 6 секунд (1 повторна перевірка)
        # Якщо кількість рядків однакова, сенсор не дочекається умови.
        # soft_fail=True позначає його як skipped (а не failed), тож refresh теж пропускається,
        # а запуск DAG завершується успішно. В Airflow 3 задачі не мають прямого доступу
        # до бази метаданих, тому старий підхід із dag_run.set_state() більше не працює.
        soft_fail=True,
    )

    # Завдання для оновлення даних у таблиці `oleksiy.games`
    refresh_data = SQLExecuteQueryOperator(
        task_id='refresh',
        conn_id=connection_name,
        sql="""
            TRUNCATE oleksiy.games;  -- Очищення таблиці
            INSERT INTO oleksiy.games SELECT * FROM olympic_dataset.games;  -- Вставка даних з іншої таблиці
        """,
        split_statements=True,  # Виконуємо два SQL-оператори по черзі
    )

    # Встановлення залежностей між завданнями
    create_schema >> create_table >> check_for_data >> refresh_data
  
