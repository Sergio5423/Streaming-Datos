import pandas as pd
from google.cloud import bigquery
import os

# 2. CONFIGURACIÓN DEL DATA WAREHOUSE
PROJECT_ID = "business-intelligence-478717"
DATASET_ID = "data_warehouse"
TABLE_ID = "DIM_FECHA"
TARGET_TABLE = f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}"

# 3. RANGO DE FECHAS A GENERAR
START_DATE = '1962-01-01'
END_DATE = '2024-12-31'

# 4. Mapeo de meses a español
MESES_ESPANOL = {
    1: 'Enero', 2: 'Febrero', 3: 'Marzo', 4: 'Abril', 5: 'Mayo', 6: 'Junio',
    7: 'Julio', 8: 'Agosto', 9: 'Septiembre', 10: 'Octubre', 11: 'Noviembre', 12: 'Diciembre'
}

def create_date_dimension_table():
    """
    Genera el DataFrame de la Dimensión de Fecha y lo carga en BigQuery.
    """
    print(f"Iniciando la generación de la tabla de dimensión de fecha (rango: {START_DATE} a {END_DATE}).")
    
    # Inicializar el cliente de BigQuery
    try:
        client = bigquery.Client()
    except Exception as e:
        print(f"-------- Error al inicializar el cliente de BigQuery. Asegúrese de estar autenticado.")
        print(f"Detalle del error: {e}")
        return

    # 5. Generar el rango de fechas diario
    date_range = pd.date_range(start=START_DATE, end=END_DATE, freq='D')
    
    # 6. Crear el DataFrame con las columnas de la dimensión
    df = pd.DataFrame({
        'ID_FECHA': date_range.date,
        'ANIO': date_range.year,
        'TRIMESTRE': date_range.quarter,
        'MES': date_range.month,
        'DIA': date_range.day
    })

    # 7. Mapear el nombre del mes en español
    df['NOMBRE_MES'] = df['MES'].map(MESES_ESPANOL)

    # 8. Definir el esquema de BigQuery para la carga
    schema = [
        bigquery.SchemaField("ID_FECHA", "DATE", mode="REQUIRED", description="Clave primaria, fecha completa (YYYY-MM-DD)"),
        bigquery.SchemaField("ANIO", "INT64", mode="REQUIRED", description="Año"),
        bigquery.SchemaField("TRIMESTRE", "INT64", mode="REQUIRED", description="Trimestre (1-4)"),
        bigquery.SchemaField("MES", "INT64", mode="REQUIRED", description="Número de mes (1-12)"),
        bigquery.SchemaField("NOMBRE_MES", "STRING", mode="REQUIRED", description="Nombre del mes en español"),
        bigquery.SchemaField("DIA", "INT64", mode="REQUIRED", description="Día del mes"),
    ]

    # Configurar el trabajo de carga: WRITE_TRUNCATE limpia la tabla antes de cargar
    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    print(f"Generando {len(df)} días de datos de fecha.")
    print(f"Cargando datos en la tabla: {TARGET_TABLE} (WRITE_TRUNCATE)")
    
    # 9. Cargar el DataFrame en BigQuery
    try:
        job = client.load_table_from_dataframe(
            df, TARGET_TABLE, job_config=job_config
        ) 

        job.result() 

        print(f"-------------- ¡Carga de la Dimensión de Fecha completada con éxito!")
        print(f"Se cargaron {job.output_rows} filas en {TARGET_TABLE}.")

    except Exception as e:
        print(f"-------------- Error durante la carga de BigQuery: {e}")

if __name__ == "__main__":
    create_date_dimension_table()