from datetime import datetime
# Airflow 3.x: DAG і TriggerRule — з Task SDK; SQL-оператор і сенсор — з провайдера common.sql
# (MySqlOperator прибрано, замість нього SQLExecuteQueryOperator з MySQL-з'єднанням)
from airflow.sdk import DAG, TriggerRule as tr
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.empty import EmptyOperator


# Функція, яка фіксує в логах очікуваний сценарій: таблиці вже однакові
def log_no_refresh_needed():
    print("Кількість рядків у таблицях однакова — оновлення не потрібне.")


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
    )

    # Завдання для оновлення даних у таблиці `oleksiy.games`
    refresh_data = SQLExecuteQueryOperator(
        task_id='refresh',
        conn_id=connection_name,
        sql="""
            TRUNCATE oleksiy.games;
            INSERT INTO oleksiy.games SELECT * FROM olympic_dataset.games;
        """,
        split_statements=True,  # Виконуємо два SQL-оператори по черзі
    )

    # Завдання, яке виконується, якщо сенсор завершився невдачею (таблиці однакові)
    mark_success_task = PythonOperator(
        task_id='mark_success',
        trigger_rule=tr.ONE_FAILED,  # Виконати, якщо хоча б одне попереднє завдання завершилося невдачею
        python_callable=log_no_refresh_needed,
    )

    # Фінальне завдання: визначає підсумковий статус запуску DAG
    end_task = EmptyOperator(
        task_id='end',
        trigger_rule=tr.ONE_SUCCESS,  # Виконати, якщо хоча б одна з гілок завершилася успішно
    )

    # Встановлення залежностей між завданнями
    create_schema >> create_table >> check_for_data >> refresh_data
    check_for_data >> mark_success_task
    [refresh_data, mark_success_task] >> end_task
