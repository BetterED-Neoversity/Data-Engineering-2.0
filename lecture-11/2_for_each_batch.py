# Фрагмент коду: змінні kafka_server, topic, mysql_server, db, table_name,
# jdbc_user, jdbc_password та потік event_stream_enriched визначаються раніше у вашому скрипті.
from pyspark.sql.functions import to_json, struct


# Функція для обробки кожної партії даних
def foreach_batch_function(batch_df, batch_id):

    # Kafka очікує колонку value (і за потреби key), тому пакуємо рядок у JSON
    kafka_df = batch_df.select(to_json(struct(*batch_df.columns)).alias("value"))

    # Відправка збагачених даних до Kafka
    kafka_df \
        .write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_server) \
        .option("topic", topic) \
        .save()

    # Збереження збагачених даних до MySQL
    batch_df.write \
        .format("jdbc") \
        .option("url", f"jdbc:mysql://{mysql_server}:3306/{db}") \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .option("dbtable", table_name) \
        .option("user", jdbc_user) \
        .option("password", jdbc_password) \
        .mode("append") \
        .save()

# Налаштування потоку даних для обробки кожної партії за допомогою вказаної функції
event_stream_enriched \
    .writeStream \
    .foreachBatch(foreach_batch_function) \
    .outputMode("update") \
    .start() \
    .awaitTermination()
