# src/consumers/bronze_stream.py
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

from src.utils.spark_session import get_spark_session, cargar_configuracion
from src.utils.kafka_connectors import asegurar_bucket_minio

def iniciar_ingesta_bronze():
    cfg = cargar_configuracion()
    
    # Variables desde settings.yaml
    topic_name = cfg["kafka"]["topic_vital_signs"]
    bootstrap_servers = cfg["kafka"]["bootstrap_servers"]
    bucket_name = cfg["storage"]["bronze_bucket"]
    bronze_path = cfg["storage"]["bronze_path"]
    checkpoint_path = f"s3a://{bucket_name}/_checkpoints/vital_signs/"

    # 1. Asegurar Infraestructura en MinIO
    asegurar_bucket_minio(bucket_name)

    # 2. Inicializar Spark Session y limitar particiones de shuffle
    spark = get_spark_session("UCI-Bronze-Streaming-Ingestion")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    spark.sparkContext.setLogLevel("WARN")

    # 3. Definición del Esquema del JSON de la UCI
    metricas_schema = StructType([
        StructField("frecuencia_cardiaca_bpm", IntegerType(), True),
        StructField("saturacion_oxigeno_spo2", IntegerType(), True),
        StructField("presion_sistolica_mmhg", IntegerType(), True)
    ])

    uci_event_schema = StructType([
        StructField("id_evento", StringType(), True),
        StructField("timestamp_registro", StringType(), True),
        StructField("id_paciente", StringType(), True),
        StructField("cama_uci", StringType(), True),
        StructField("nombre_paciente", StringType(), True),
        StructField("metricas", metricas_schema, True)
    ])

    print(f"📥 Suscribiéndose al tópico Kafka: '{topic_name}'...")

    # 4. Lectura del Stream desde Kafka controlando volumen por batch
    kafka_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", bootstrap_servers) \
        .option("subscribe", topic_name) \
        .option("startingOffsets", "latest") \
        .option("maxOffsetsPerTrigger", 5000) \
        .load()

    # 5. Deserialización del JSON y estructuración de columnas
    parsed_stream = kafka_stream \
        .selectExpr("CAST(value AS STRING) as json_payload") \
        .select(from_json(col("json_payload"), uci_event_schema).alias("data")) \
        .select(
            col("data.id_evento").alias("id_evento"),
            col("data.timestamp_registro").cast(TimestampType()).alias("timestamp_evento"),
            col("data.id_paciente").alias("id_paciente"),
            col("data.cama_uci").alias("cama_uci"),
            col("data.nombre_paciente").alias("nombre_paciente"),
            col("data.metricas.frecuencia_cardiaca_bpm").alias("frecuencia_cardiaca_bpm"),
            col("data.metricas.saturacion_oxigeno_spo2").alias("saturacion_oxigeno_spo2"),
            col("data.metricas.presion_sistolica_mmhg").alias("presion_sistolica_mmhg"),
            current_timestamp().alias("ingestion_timestamp")
        )

    # 6. Escritura en Streaming en MinIO (Capa Bronze en Parquet)
    print(f"🚀 Transmisión iniciada. Guardando eventos crudos en MinIO -> {bronze_path}")
    
    query = parsed_stream.writeStream \
        .format("parquet") \
        .option("path", bronze_path) \
        .option("checkpointLocation", checkpoint_path) \
        .outputMode("append") \
        .trigger(processingTime="5 seconds") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    iniciar_ingesta_bronze()