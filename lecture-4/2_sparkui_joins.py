from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Створюємо сесію Spark
spark = SparkSession.builder \
    .master("local[3]") \
    .config("spark.sql.shuffle.partitions", "3") \
    .config("spark.sql.autoBroadcastJoinThreshold", "0") \
    .appName("MyGoitSparkSandbox") \
    .getOrCreate()

# Завантажуємо датасет
nuek_df = spark.read.csv('./nuek-vuh3.csv', header=True)

nuek_repart = nuek_df.repartition(3)

# Для self-join задаємо псевдоніми: умова nuek_df.col == nuek_df.col посилається
# на ту саму колонку з обох боків, тож Spark отримує неоднозначну умову (по суті декартів добуток)
left = nuek_repart.alias("l")
right = nuek_repart.alias("r")

joined_df = left.join(right, col("l.zipcode_of_incident") == col("r.zipcode_of_incident"), 'inner')

joined_df.count()

input("Press Enter to continue...")

# Закриваємо сесію Spark
spark.stop()
