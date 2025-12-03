import pandas as pd
from kafka import KafkaProducer
import avro.schema
import avro.io
import io

#Date,Ticker,Open,High,Low,Close,Volume,Dividends,Stock Splits

# Leer datos Parquet
df = pd.read_parquet("data/all_stock_data.parquet")

# Cargar esquema Avro
schema_path = "producer/schema.avsc"
schema = avro.schema.parse(open(schema_path, "r").read())

# Configurar productor Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092", 
    compression_type="gzip",
    acks="all"
)

# Enviar cada fila como mensaje Avro
writer = avro.io.DatumWriter(schema)

for idx, row in enumerate(df.itertuples(index=False)):
    record = {
        "Date": str(row.Date),
        "Ticker": row.Ticker,
        "Open": float(row.Open),
        "High": float(row.High),
        "Low": float(row.Low),
        "Close": float(row.Close),
        "Volume": float(row.Volume),
        "Dividends": float(row.Dividends),
        "Stock_Splits": float(row._8)
    }

    bytes_writer = io.BytesIO()
    encoder = avro.io.BinaryEncoder(bytes_writer)
    writer.write(record, encoder)

    producer.send("stock_topic", bytes_writer.getvalue())

    if idx % 1000 == 0:
        print(f"Enviados {idx} registros...")

producer.flush()
producer.close()
print("Todos los datos procesados")
