import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, round, to_date, current_timestamp, sha2, concat_ws
from pyspark.sql.types import LongType 

# --- 1. CONFIGURACIÓN DE BIGQUERY Y GCS ---
PROJECT_ID = "business-intelligence-478717"
DATASET_RAW = "stock_streaming_data"
DATASET_DW = "data_warehouse"

RAW_TABLE = f"{PROJECT_ID}.{DATASET_RAW}.raw_transactions_data"
DIMENSION_TABLE = f"{PROJECT_ID}.{DATASET_DW}.DIM_EMPRESA_" 

FACT_TABLE_DESTINATION = f"{PROJECT_ID}.{DATASET_DW}.FACT_TRANSACCIONES_ENRIQUECIDA"

GCS_BUCKET_NAME = "temporarygcsbucket5212"

# Configuración de rendimiento: Usamos un número fijo de particiones para forzar el chunking
FIXED_OUTPUT_PARTITIONS = 200 

# --- 2. INICIALIZACIÓN DE LA SESIÓN PYSPARK
def init_spark_session(project_id: str, gcs_bucket_name: str) -> SparkSession:
    """
    Crea y configura la SparkSession con el conjunto de configuraciones más robusto 
    para forzar la autenticación mediante la clave de servicio (Service Account Key) en GCS.
    """
    print("--- 1. Iniciando Spark Session y configurando ---")
    
    # Obtener la ruta del archivo de la Service Account desde la variable de entorno
    SERVICE_ACCOUNT_FILE_PATH = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "")
    
    # --- DEPENDENCIAS DE PAQUETES (Versión probada y robusta) ---
    spark_jars_packages = "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.42.0"
    
    # Configuración de log4j (para reducir el spam de logs Java)
    log4j_config = os.path.join(os.getcwd(), 'log4j.properties')
    if not os.path.exists(log4j_config):
        with open(log4j_config, 'w') as f:
            f.write("log4j.rootCategory=WARN, console\n")

    spark = (
        SparkSession.builder.appName("BigQueryETLFactTable")
        .config("spark.jars.packages", spark_jars_packages)
        

        .config("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem")
        

        .config("fs.gs.auth.service.account.enable", "true")
        .config("fs.gs.auth.service.account.json.keyfile", SERVICE_ACCOUNT_FILE_PATH)
        

        .config("credentialsFile", SERVICE_ACCOUNT_FILE_PATH)

 
        .config("parentProject", project_id)
        .config("temporaryGcsBucket", gcs_bucket_name) 
        

        .config("spark.driver.extraJavaOptions", f"-Dlog4j.configuration=file:{log4j_config}")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    
    spark.sparkContext.setLogLevel("WARN")
    print("Sesión PySpark iniciada correctamente con conectores de GCS/BQ.")
    
    # Comprobación de credenciales para el usuario
    if not SERVICE_ACCOUNT_FILE_PATH:
            print("\n*** [ADVERTENCIA CRÍTICA] La variable GOOGLE_APPLICATION_CREDENTIALS NO está definida. ***")
            print("*** La autenticación fallará. Asegúrate de definirla antes de la ejecución. ***")
    else:
            print(f"Usando credenciales de: {SERVICE_ACCOUNT_FILE_PATH}")

    return spark

def run_complex_etl():
    # Inicializar Spark
    spark = init_spark_session(PROJECT_ID, GCS_BUCKET_NAME)
    
    # --- 3. CARGA DE DATOS DE BIGQUERY ---
    print(f"\nLeyendo datos RAW de BigQuery: {RAW_TABLE}")
    try:
        raw_df = (
            spark.read.format("bigquery")
            .option("table", RAW_TABLE)
            .load()
        )
        
        print(f"Leyendo tabla de dimensión: {DIMENSION_TABLE}")
        dim_df = (
            spark.read.format("bigquery")
            .option("table", DIMENSION_TABLE)
            .load()
        )
        # Seleccionar y renombrar la clave de la dimensión para el join
        dim_df = dim_df.select(
            col("ID_EMPRESA").alias("EmpresaID"), 
            col("TICKER_SYMBOL")
        )
        
    except Exception as e:
        print(f"[ERROR] al cargar datos desde BigQuery. Asegúrate de que las tablas existan y tengas permisos: {e}") 
        spark.stop()
        return

    # --- 4. CÁLCULO DE INDICADORES DERIVADOS (KPIs) Y ENRIQUECIMIENTO ---
    raw_df = raw_df.withColumn(
        "VALOR_TOTAL_TRANSACCION", 
        col("Close") * col("Volume") # Calculo del valor total de la transacción
    ).withColumn(
        "FECHA_TRANSACCION", 
        to_date(col("Date"))  #Normalización de fecha
    )

    # Realizar el join (unión) con la tabla de dimensión
    enriched_df = raw_df.join(
        dim_df, 
        raw_df.Ticker == dim_df.TICKER_SYMBOL, 
        "inner"
    ).drop("TICKER_SYMBOL") 
    print("Unión con la dimensión completada.") #Se une la tabla transaccional (raw_df) con la dimensión de empresa (dim_df)

    # Agrupar a nivel diario por empresa
    aggregated_df = enriched_df.groupBy("FECHA_TRANSACCION", "EmpresaID").agg(
        sum("VALOR_TOTAL_TRANSACCION").alias("Suma_Valor_Total"),
        sum("Volume").alias("CANTIDAD_ACCIONES_TOTAL_DIA")
    )
    
    # Calcular el Precio Medio Ponderado por Volumen (VWAP)
    vwap_df = aggregated_df.withColumn(
        "PRECIO_MEDIO_PONDERADO", 
        round(col("Suma_Valor_Total") / col("CANTIDAD_ACCIONES_TOTAL_DIA"), 4)
    ).drop("Suma_Valor_Total")

    print("Cálculo de VWAP diario completado.")

    # 4.5. Generación de Claves y Metadatos de Carga
    final_fact_df = vwap_df.withColumn("LOAD_DATETIME", current_timestamp())
    
    # Generar la clave primaria única (transaction_key)
    final_fact_df = final_fact_df.withColumn(
        "ID_TRANSACCION_KEY",
        sha2(concat_ws("_", col("EmpresaID"), col("FECHA_TRANSACCION"), col("PRECIO_MEDIO_PONDERADO")), 256) 
    )

    # --- 5. GENERAR LA TABLA DE HECHOS FINAL (Selección, Renombre) ---
    print("\n--- Preparando el esquema final de la Tabla de Hechos (¡Corrigiendo tipos!) ---")
    
    final_fact_df = final_fact_df.select(
        col("ID_TRANSACCION_KEY").alias("transaction_key"),
        col("EmpresaID").alias("ID_EMPRESA"),
        
        # Convierte el tipo Date a Timestamp, que coincide con el TIMESTAMP de BigQuery
        col("FECHA_TRANSACCION").cast("timestamp").alias("FECHA_TRANSACCION"),
        
        col("PRECIO_MEDIO_PONDERADO"),
        
        # LongType() en PySpark es necesario para el INTEGER/INT64 de BigQuery
        col("CANTIDAD_ACCIONES_TOTAL_DIA").cast(LongType()).alias("CANTIDAD_ACCIONES_TOTAL_DIA"),
        
        col("LOAD_DATETIME").alias("load_datetime")
    )
    
    final_fact_df.printSchema()

    # --- 6. ESCRITURA OPTIMIZADA EN CHUNKS (Particiones Fijas) ---
    num_partitions = FIXED_OUTPUT_PARTITIONS 
    print(f"Forzando la escritura en {num_partitions} chunks/particiones para máxima eficiencia.")

    try:
        (
            final_fact_df
            .repartition(num_partitions) 
            .write.format("bigquery")
            .option("table", FACT_TABLE_DESTINATION)
            .option("temporaryGcsBucket", GCS_BUCKET_NAME) 
            .mode("append") 
            .save()
        )
        print("[OK] Proceso ETL complejo PySpark finalizado exitosamente. Máxima eficiencia lograda.")
    except Exception as e:
        print(f"[ERROR] al intentar escribir en BigQuery/GCS. Verifica permisos y autenticación: {e}")
        raise
        
    spark.stop()

if __name__ == "__main__":
    run_complex_etl()

#$env:GOOGLE_APPLICATION_CREDENTIALS="C:\Users\starr\Documents\Github\DataLake\gcp_service_account.json"; $GCP_SERVICE_ACCOUNT_PATH="C:\Users\starr\Documents\Github\DataLake\gcp_service_account.json"; $GCS_STAGING_BUCKET_NAME="temporarygcsbucket5212"; $PYTHON_SCRIPT_PATH="C:\Users\starr\Documents\Github\DataLake\DataWarehouse\pyspark_etl_fact_table.py"; spark-submit --master local[*] --packages com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.42.0 --conf spark.driver.memory=4g --conf spark.executor.memory=4g --name "FACT_Transacciones_Enriquecida_Carga" --conf "temporaryGcsBucket=$GCS_STAGING_BUCKET_NAME" --conf "spark.hadoop.fs.gs.auth.service.account.json.keyfile=$GCP_SERVICE_ACCOUNT_PATH" --conf "spark.hadoop.google.cloud.auth.service.account.enable=true" --conf "spark.hadoop.google.cloud.auth.service.account.json.keyfile=$GCP_SERVICE_ACCOUNT_PATH" --conf "spark.hadoop.fs.gs.auth.type=SERVICE_ACCOUNT_JSON_KEYFILE" --conf "spark.hadoop.fs.gs.impl=com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem" --conf "spark.hadoop.google.cloud.auth.service.account.metadata.service.enable=false" "$PYTHON_SCRIPT_PATH"