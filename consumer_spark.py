import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.avro.functions import from_avro 
from pyspark.sql.types import DoubleType, StringType

# 2. CONFIGURACIÓN DE CONEXIÓN Y RUTAS (GLOBAL)

GCS_TEMPORARY_BUCKET = "temporarygcsbucket5212" 

# Configuración de Kafka LOCAL (Docker)
KAFKA_BROKERS = "localhost:9092"
TOPIC_NAME = "stock_topic"

# Configuración de BigQuery
PROJECT_ID = "business-intelligence-478717"
DATASET_ID = "stock_streaming_data"
RAW_TABLE_ID = "raw_transactions_data"
TARGET_TABLE = f"{DATASET_ID}.{RAW_TABLE_ID}" 

GCS_CHECKPOINT_PATH = f"gs://{GCS_TEMPORARY_BUCKET}/checkpoint/raw_data_stream"


# 3. CREACIÓN DE SESIÓN SPARK Y CONFIGURACIÓN DE AUTENTICACIÓN
spark = SparkSession.builder \
    .appName("SparkKafkaBigQueryRaw") \
    .config("spark.sql.streaming.schemaInference", "false") \
    .config("spark.bigquery.project", PROJECT_ID) \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 4. LECTURA DESDE KAFKA (SIN SSL)
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKERS) \
    .option("subscribe", TOPIC_NAME) \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .load()

# 5. ESQUEMA AVRO PARA DECODIFICACIÓN
value_schema_str = """
{
    "type": "record",
    "name": "StockRecord",
    "fields": [
        {"name": "Date", "type": "string"},
        {"name": "Ticker", "type": "string"},
        {"name": "Open", "type": "double"},
        {"name": "High", "type": "double"},
        {"name": "Low", "type": "double"},
        {"name": "Close", "type": "double"},
        {"name": "Volume", "type": "double"},
        {"name": "Dividends", "type": "double"},
        {"name": "Stock_Splits", "type": "double"}
    ]
}
"""

# 6. DESERIALIZACIÓN Y PROCESAMIENTO (AHORA ES EL DATAFRAME FINAL)
decoded = raw.select(
    # Aplicar decodificación Avro
    from_avro(col("value"), value_schema_str, {"mode": "PERMISSIVE"}).alias("data")
).select(
    # Proyectar las columnas directamente al esquema final
    col("data.Date").cast(StringType()).alias("Date"),
    col("data.Ticker").cast(StringType()).alias("Ticker"),
    col("data.Open").cast(DoubleType()).alias("Open"),
    col("data.High").cast(DoubleType()).alias("High"),
    col("data.Low").cast(DoubleType()).alias("Low"),
    col("data.Close").cast(DoubleType()).alias("Close"),
    col("data.Volume").cast(DoubleType()).alias("Volume"),
    col("data.Dividends").cast(DoubleType()).alias("Dividends"),
    col("data.Stock_Splits").cast(DoubleType()).alias("Stock_Splits"),
    
    
)


# 7. ELIMINAMOS LA LÓGICA DE VENTANA. El DataFrame 'decoded' ahora es la fuente de datos.
raw_data_to_save = decoded


# 8. ESCRITURA EN BIGQUERY (SINK)
query = raw_data_to_save.writeStream \
    .format("com.google.cloud.spark.bigquery") \
    .option("table", TARGET_TABLE) \
    .option("checkpointLocation", GCS_CHECKPOINT_PATH) \
    .option("temporaryGcsBucket", GCS_TEMPORARY_BUCKET) \
    .trigger(processingTime='5 seconds') \
    .outputMode("append") \
    .start()

# 9. INICIAR EL PROCESO DE STREAMING
print(f"Iniciando el proceso de streaming a la tabla BigQuery: {TARGET_TABLE}")
print(f"Usando Checkpoint GCS: {GCS_CHECKPOINT_PATH}")
query.awaitTermination()
