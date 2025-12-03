from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.avro.functions import from_avro

spark = SparkSession.builder \
    .appName("KafkaToConsole") \
    .config("spark.sql.streaming.schemaInference", "true") \
    .config("spark.bigquery.projectId", "business-intelligence-478717") \
    .getOrCreate()

# Lectura desde Kafka
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "stock_topic") \
    .load()

# Ruta absoluta al esquema Avro
with open("./producer/schema.avsc", "r") as f:
    avro_schema = f.read()

# Decodificación Avro
decoded = raw.select(from_avro(col("value"), avro_schema).alias("data")).select("data.*")

# --- MODIFICACIÓN CLAVE: ESCRITURA EN CONSOLA ---
query = decoded.writeStream \
    .format("console") \
    .option("truncate", "false") \
    .outputMode("append") \
    .start()

query.awaitTermination()

#Se ejecuta con:
#$env:SPARK_HOME="C:\spark\spark-3.5.1-bin-hadoop3"
#$env:HADOOP_HOME="C:\spark\spark-3.5.1-bin-hadoop3"
#$env:PATH="$env:SPARK_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"
#$env:PYSPARK_PYTHON="C:/Users/starr/Documents/Github/DataLake/.venv/Scripts/python.exe"

#spark-submit --packages org.apache.spark:spark-avro_2.12:3.5.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 consumer_spark_console.py
