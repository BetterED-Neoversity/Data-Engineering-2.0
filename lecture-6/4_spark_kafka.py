from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType
from pyspark.sql import SparkSession
from configs import kafka_config
import os

# Пакет, необхідний для читання Kafka зі Spark.
# Для Spark 4.x потрібен конектор для Scala 2.13 тієї самої версії, що й ваш Spark
# (версію покаже команда spark-submit --version). Для Structured Streaming
# достатньо spark-sql-kafka; пакет spark-streaming-kafka (DStreams) не потрібен.
SPARK_VERSION = "4.1.2"
os.environ[
    'PYSPARK_SUBMIT_ARGS'] = f'--packages org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION} pyspark-shell'

# Параметри підключення беремо з configs.py (див. configs.example.py), а не прописуємо в коді
jaas_config = (
    'org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="{kafka_config["username"]}" password="{kafka_config["password"]}";'
)

# Створення SparkSession
spark = (SparkSession.builder
         .appName("KafkaStreaming")
         .master("local[*]")
         .getOrCreate())

# Читання потоку даних із Kafka
# Вказівки, як саме ми будемо під'єднуватися, паролі, протоколи
# maxOffsetsPerTrigger - будемо читати 5 записів за 1 тригер.
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("kafka.security.protocol", kafka_config['security_protocol']) \
    .option("kafka.sasl.mechanism", kafka_config['sasl_mechanism']) \
    .option("kafka.sasl.jaas.config", jaas_config) \
    .option("subscribe", "oleksiy_spark_streaming_in") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", "5") \
    .load()

# Визначення схеми для JSON,
# оскільки Kafka має структуру ключ-значення, а значення має формат JSON. 
json_schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("value", IntegerType(), True)
])

# Маніпуляції з даними
clean_df = df.selectExpr("CAST(key AS STRING) AS key_deserialized", "CAST(value AS STRING) AS value_deserialized", "*") \
    .drop('key', 'value') \
    .withColumnRenamed("key_deserialized", "key") \
    .withColumn("value_json", from_json(col("value_deserialized"), json_schema)) \
    .withColumn("timestamp", from_unixtime(col("value_json.timestamp").cast(DoubleType())).cast("timestamp")) \
    .withColumn("value", col("value_json.value")) \
    .drop("value_json", "value_deserialized") \
    .withColumn("new_value", concat_ws("-", lit("I_love_spark"), col("value")))

# Виведення даних на екран
displaying_df = clean_df.writeStream \
    .trigger(availableNow=True) \
    .outputMode("append") \
    .format("console") \
    .option("checkpointLocation", "/tmp/checkpoints-2") \
    .start() \
    .awaitTermination()

# Підготовка даних для запису в Kafka: формування ключ-значення
prepare_to_kafka_df = clean_df.select(
    col("key"),
    to_json(struct(col("value"), col("new_value"))).alias("value")
)

# Запис оброблених даних у Kafka-топік 'oleksiy_spark_streaming_out'
query = prepare_to_kafka_df.writeStream \
    .trigger(processingTime='5 seconds') \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("topic", "oleksiy_spark_streaming_out") \
    .option("kafka.security.protocol", kafka_config['security_protocol']) \
    .option("kafka.sasl.mechanism", kafka_config['sasl_mechanism']) \
    .option("kafka.sasl.jaas.config", jaas_config) \
    .option("checkpointLocation", "/tmp/checkpoints-3") \
    .start() \
    .awaitTermination()
