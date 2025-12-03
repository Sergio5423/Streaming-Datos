# 1. IMPORTS
import pandas as pd
from google.cloud import bigquery
import requests
import time
import json
import os

# 2. CONFIGURACIÓN DEL DATA WAREHOUSE
PROJECT_ID = "business-intelligence-478717"
DATASET_DW = "data_warehouse" 
TABLE_DIM_EMPRESA = "DIM_EMPRESA"
TARGET_TABLE = f"{PROJECT_ID}.{DATASET_DW}.{TABLE_DIM_EMPRESA}"

# El DataSet y la Tabla de datos crudos (origen)
DATASET_RAW = "stock_streaming_data"
TABLE_RAW = "raw_transactions_data"
SOURCE_TABLE = f"{PROJECT_ID}.{DATASET_RAW}.{TABLE_RAW}"

# 3. CONFIGURACIÓN DE AUTENTICACIÓN PARA GEMINI (REQUERIDO PARA ENRIQUECIMIENTO)
# ----------------------------------------------------------------------------------
# ¡IMPORTANTE! Reemplaza con tu clave API de Gemini
# ----------------------------------------------------------------------------------
GEMINI_API_KEY = "AIzaSyCrQhfwtjTUc3rASEE0n_1b42j7KM7RvuY" # ¡Mantenemos la clave para referencia, pero recuerda NO compartirla!
GEMINI_API_URL = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash-preview-09-2025:generateContent"

def get_company_name_from_gemini(ticker: str) -> str:
    """
    Usa la API de Gemini con Google Search para encontrar el nombre de la empresa,
    implementando Retroceso Exponencial (Exponential Backoff) para manejar límites de tasa (429).
    """
    if GEMINI_API_KEY == "YOUR_GEMINI_API_KEY_HERE":
        print("    [!] Clave API no configurada. Usando 'Enriquecimiento Manual'.")
        return "Enriquecimiento Manual"

    user_query = f"¿Cuál es el nombre completo de la empresa con el símbolo bursátil (ticker) {ticker}?"
    
    payload = {
        "contents": [{"parts": [{"text": user_query}]}],
        "tools": [{"google_search": {}}],
        "systemInstruction": {"parts": [{"text": "Actúa como un analista de mercados financieros. Responde ÚNICAMENTE con el nombre de la empresa sin frases adicionales."}]},
    }
    headers = {'Content-Type': 'application/json'}
    
    # Parámetros para Retroceso Exponencial
    MAX_RETRIES = 5
    initial_delay = 2  # Segundos
    
    for attempt in range(MAX_RETRIES):
        delay = initial_delay * (2 ** attempt)
        
        try:
            response = requests.post(
                f"{GEMINI_API_URL}?key={GEMINI_API_KEY}", 
                headers=headers, 
                data=json.dumps(payload),
                timeout=30 # Tiempo de espera para la respuesta
            )
            
            # Si el estado es 429, no lanzamos el error inmediatamente, sino que reintentamos
            if response.status_code == 429:
                if attempt < MAX_RETRIES - 1:
                    print(f"    [!] Ticker {ticker}: Límite de tasa (429). Reintentando en {delay:.0f} segundos...")
                    time.sleep(delay)
                    continue
                else:
                    # Si es el último intento y falla, lanzamos el error
                    response.raise_for_status() 
            
            # Para cualquier otro error HTTP (4xx o 5xx que no sea 429), se lanza aquí
            response.raise_for_status() 

            # Si la respuesta es exitosa (código 200)
            result = response.json()
            text = result.get('candidates', [{}])[0].get('content', {}).get('parts', [{}])[0].get('text', f"Búsqueda Fallida: {ticker}").strip()
            
            # Limpieza básica de la respuesta
            if len(text) > 100:
                 return "Respuesta Larga, revisar"
            
            return text

        except requests.exceptions.Timeout:
            if attempt < MAX_RETRIES - 1:
                print(f"    [!] Ticker {ticker}: Tiempo de espera agotado (Timeout). Reintentando en {delay:.0f} segundos...")
                time.sleep(delay)
                continue
            else:
                return "Error de Timeout"
        except requests.exceptions.HTTPError as http_err:
            # Manejar errores que no son 429 (ej: 400 Bad Request, 500 Internal Server Error)
            print(f"    [!] Error HTTP inesperado: {http_err} (Ticker: {ticker}).")
            return f"Error API: {http_err.response.status_code}"
        except Exception as e:
            print(f"    [!] Error general de búsqueda para {ticker}: {e}")
            return "Error General de Búsqueda"
            
    return "Fallo_Max_Reintentos"


def load_company_dimension():
    """
    Extrae Tickers únicos, los enriquece (simulado) y los carga de forma incremental.
    """
    print("Iniciando carga incremental de DIM_EMPRESA con enriquecimiento simulado.")
    
    try:
        client = bigquery.Client()
    except Exception as e:
        print(f"❌ Error al inicializar el cliente de BigQuery: {e}")
        return

    # 3. CONSULTA SQL para obtener Tickers ÚNICOS de la tabla de datos crudos
    query_extract_tickers = f"SELECT DISTINCT Ticker FROM `{SOURCE_TABLE}`"
    print(f"-> Extrayendo Tickers únicos de la tabla de origen: {SOURCE_TABLE}")
    
    try:
        df_raw_tickers = client.query(query_extract_tickers).to_dataframe()
    except Exception as e:
        print(f"❌ Error al consultar la tabla de origen BigQuery ({SOURCE_TABLE}): {e}")
        return

    if df_raw_tickers.empty:
        print("ℹ️ La tabla de origen no contiene datos. No hay Tickers para cargar.")
        return

    # 4. IDENTIFICAR NUEVOS Tickers (Lógica incremental)
    try:
        query_existing_tickers = f"SELECT ID_EMPRESA FROM `{TARGET_TABLE}`"
        df_existing = client.query(query_existing_tickers).to_dataframe()
        existing_tickers = set(df_existing['ID_EMPRESA'].unique())
    except Exception:
        print(f"⚠️ La tabla de destino ({TARGET_TABLE}) parece no existir o está vacía.")
        existing_tickers = set()

    df_raw_tickers.rename(columns={'Ticker': 'ID_EMPRESA'}, inplace=True)
    df_new_tickers = df_raw_tickers[~df_raw_tickers['ID_EMPRESA'].isin(existing_tickers)]
    
    if df_new_tickers.empty:
        print("✅ No se encontraron nuevos Tickers para cargar. La dimensión está actualizada.")
        return

    print(f"-> {len(df_new_tickers)} nuevos Tickers identificados para enriquecer.")

    # 5. ENRIQUECIMIENTO (Simulado con Gemini/Google Search)
    new_data = []
    
    # Usamos una pausa pequeña aquí para dar una chance inicial de evitar el 429,
    # aunque el backoff es el mecanismo principal de defensa.
    API_CALL_DELAY = 1.0 
    
    for index, row in df_new_tickers.iterrows():
        ticker = row['ID_EMPRESA']
        
        print(f"   Buscando enriquecimiento para Ticker: {ticker}...")
        
        # Llama a la función con retroceso exponencial
        company_name = get_company_name_from_gemini(ticker)
        
        new_data.append({
            'ID_EMPRESA': ticker,
            'TICKER_SYMBOL': ticker,
            'NOMBRE_EMPRESA': company_name,
            'SECTOR': "N/A - Enriquecer después",
            'INDUSTRIA': "N/A - Enriquecer después",
            'MERCADO': "N/A - Enriquecer después"
        })
        # Pausa entre llamadas exitosas para mantener el ritmo bajo
        time.sleep(API_CALL_DELAY) 

    df_to_load = pd.DataFrame(new_data)

    # 6. DEFINIR ESQUEMA y CONFIGURACIÓN de carga
    schema = [
        bigquery.SchemaField("ID_EMPRESA", "STRING", mode="REQUIRED", description="Clave Primaria (Ticker)"),
        bigquery.SchemaField("TICKER_SYMBOL", "STRING", mode="REQUIRED", description="Símbolo Bursátil"),
        bigquery.SchemaField("NOMBRE_EMPRESA", "STRING", mode="NULLABLE", description="Nombre completo de la empresa (Enriquecido)"),
        bigquery.SchemaField("SECTOR", "STRING", mode="NULLABLE", description="Sector de la empresa"),
        bigquery.SchemaField("INDUSTRIA", "STRING", mode="NULLABLE", description="Industria de la empresa"),
        bigquery.SchemaField("MERCADO", "STRING", mode="NULLABLE", description="Mercado de cotización"),
    ]

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )

    # 7. CARGAR DATOS EN BIGQUERY
    print(f"Cargando {len(df_to_load)} filas en la tabla: {TARGET_TABLE} (WRITE_APPEND)")
    
    try:
        job = client.load_table_from_dataframe(
            df_to_load, TARGET_TABLE, job_config=job_config
        ) 
        job.result() 

        print(f"✅ ¡Carga de la Dimensión Empresa completada con éxito!")
        print(f"Se cargaron {job.output_rows} filas en {TARGET_TABLE}.")

    except Exception as e:
        print(f"❌ Error durante la carga de BigQuery: {e}")

if __name__ == "__main__":
    load_company_dimension()