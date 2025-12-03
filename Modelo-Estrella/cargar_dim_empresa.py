import pandas as pd
from google.cloud import bigquery

# 2. CONFIGURACIÓN DEL DATA WAREHOUSE
PROJECT_ID = "business-intelligence-478717"
DATASET_DW = "data_warehouse" 
TABLE_DIM_EMPRESA = "DIM_EMPRESA_"
TARGET_TABLE = f"{PROJECT_ID}.{DATASET_DW}.{TABLE_DIM_EMPRESA}"

DATASET_RAW = "stock_streaming_data"
TABLE_RAW = "raw_transactions_data"
SOURCE_TABLE = f"{PROJECT_ID}.{DATASET_RAW}.{TABLE_RAW}"


def load_simple_company_dimension():
    """
    Extrae Tickers únicos de la tabla RAW y los carga en DIM_EMPRESA_.
    La columna ID_EMPRESA y TICKER_SYMBOL contienen el mismo valor (el Ticker).
    """
    print(f"Iniciando carga incremental de la tabla de dimensión: {TABLE_DIM_EMPRESA}")
    
    try:
        # Inicialización del cliente de BigQuery (usa credenciales ADC)
        client = bigquery.Client()
    except Exception as e:
        print(f"---------------------Error al inicializar el cliente de BigQuery: {e}")
        print("Asegúrese de estar autenticado y tener el paquete 'db-dtypes' instalado.")
        return

    # 3. CONSULTA SQL para obtener Tickers ÚNICOS de la tabla de datos crudos
    query_extract_tickers = f"""
    SELECT DISTINCT Ticker FROM `{SOURCE_TABLE}`
    """
    
    print(f"-> Extrayendo Tickers únicos de la tabla de origen: {SOURCE_TABLE}")
    
    try:
        df_raw_tickers = client.query(query_extract_tickers).to_dataframe()
    except Exception as e:
        print(f"---------------------Error al consultar la tabla de origen BigQuery ({SOURCE_TABLE}): {e}")
        return

    if df_raw_tickers.empty:
        print("------------------------La tabla de origen no contiene datos. No hay Tickers para cargar.")
        return

    # 4. Lógica Incremental: Identificar Tickers ya cargados
    try:
        query_existing_tickers = f"SELECT ID_EMPRESA FROM `{TARGET_TABLE}`"
        df_existing = client.query(query_existing_tickers).to_dataframe()
        existing_tickers = set(df_existing['ID_EMPRESA'].unique())
    except Exception:
        # Esto es normal si la tabla aún no existe o está vacía
        print(f"----------------------La tabla de destino ({TARGET_TABLE}) no contiene datos existentes (se asumirá tabla vacía).")
        existing_tickers = set()

    # Renombrar la columna 'Ticker' de la fuente para facilitar la comparación
    df_raw_tickers.rename(columns={'Ticker': 'ID_EMPRESA'}, inplace=True)
    
    # Filtrar solo los Tickers que NO están en el conjunto de tickers existentes
    df_new_tickers = df_raw_tickers[~df_raw_tickers['ID_EMPRESA'].isin(existing_tickers)]
    
    if df_new_tickers.empty:
        print("-----------------------No se encontraron nuevos Tickers para cargar. La dimensión está actualizada.")
        return

    print(f"-> {len(df_new_tickers)} nuevos Tickers identificados para carga.")

    # 5. PREPARAR EL DATAFRAME para la carga
    df_to_load = df_new_tickers.copy()
    # Asignar el mismo valor de Ticker tanto a ID_EMPRESA (PK) como a TICKER_SYMBOL
    df_to_load['TICKER_SYMBOL'] = df_to_load['ID_EMPRESA']

    # 6. DEFINIR ESQUEMA y CONFIGURACIÓN de carga
    schema = [
        bigquery.SchemaField("ID_EMPRESA", "STRING", mode="REQUIRED", description="Clave Primaria (Ticker Bursátil)"),
        bigquery.SchemaField("TICKER_SYMBOL", "STRING", mode="REQUIRED", description="Símbolo Bursátil (Duplicado)"),
    ]

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND, # Añadir solo los nuevos
    )

    # 7. CARGAR DATOS EN BIGQUERY
    print(f"Cargando {len(df_to_load)} filas en la tabla: {TARGET_TABLE} (WRITE_APPEND)")
    
    try:
        job = client.load_table_from_dataframe(
            df_to_load, TARGET_TABLE, job_config=job_config
        ) 
        job.result() 

        print(f"++++++++++++++++++++++++++++++¡Carga de la Dimensión Empresa ({TABLE_DIM_EMPRESA}) completada con éxito!")
        print(f"Se cargaron {job.output_rows} filas en {TARGET_TABLE}.")

    except Exception as e:
        print(f"-------------------------------Error durante la carga de BigQuery: {e}")

if __name__ == "__main__":
    load_simple_company_dimension()