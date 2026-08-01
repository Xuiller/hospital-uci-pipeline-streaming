# src/consumers/gold_stream.py
from pyspark.sql.functions import col, window, avg, sum, count, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

from src.utils.spark_session import get_spark_session, cargar_configuracion
from src.utils.kafka_connectors import asegurar_bucket_minio

def iniciar_agregacion_gold():
    cfg = cargar_configuracion()
    
    bucket_gold = cfg["storage"]["gold_bucket"]
    silver_path = cfg["storage"]["silver_path"]
    gold_path = cfg["storage"]["gold_path"]
    checkpoint_path = f"s3a://{bucket_gold}/_checkpoints/kpi_pacientes_minuto/"

    asegurar_bucket_minio(bucket_gold)

    # 1. Forzar máximo 2 particiones en la sesión de Spark
    spark = get_spark_session("UCI-Gold-KPI-Aggregations")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    spark.sparkContext.setLogLevel("WARN")

    silver_schema = StructType([
        StructField("id_evento", StringType(), True),
        StructField("timestamp_evento", TimestampType(), True),
        StructField("id_paciente", StringType(), True),
        StructField("cama_uci", StringType(), True),
        StructField("nombre_paciente", StringType(), True),
        StructField("frecuencia_cardiaca_bpm", IntegerType(), True),
        StructField("saturacion_oxigeno_spo2", IntegerType(), True),
        StructField("presion_sistolica_mmhg", IntegerType(), True),
        StructField("ingestion_timestamp", TimestampType(), True),
        StructField("estado_salud", StringType(), True),
        StructField("es_crisis", IntegerType(), True)
    ])

    print("📥 Leyendo stream desde la Capa Silver (MinIO)...")

    # 2. Controlar micro-batches limitando la cantidad de archivos a 10 por batch
    silver_stream = spark.readStream \
        .schema(silver_schema) \
        .option("maxFilesPerTrigger", 10) \
        .parquet(silver_path) \
        .withWatermark("timestamp_evento", "2 minutes")

    gold_kpis = silver_stream \
        .groupBy(
            window(col("timestamp_evento"), "1 minute"),
            col("id_paciente"),
            col("nombre_paciente"),
            col("cama_uci")
        ) \
        .agg(
            avg("frecuencia_cardiaca_bpm").alias("promedio_fc_bpm"),
            avg("saturacion_oxigeno_spo2").alias("promedio_spo2"),
            sum("es_crisis").alias("total_eventos_crisis"),
            count("id_evento").alias("total_registros_minuto")
        ) \
        .select(
            col("window.start").alias("inicio_ventana"),
            col("window.end").alias("fin_ventana"),
            col("id_paciente"),
            col("nombre_paciente"),
            col("cama_uci"),
            col("promedio_fc_bpm"),
            col("promedio_spo2"),
            col("total_eventos_crisis"),
            col("total_registros_minuto"),
            current_timestamp().alias("procesado_gold_timestamp")
        )

    print(f"🚀 Guardando KPIs analíticos en MinIO -> {gold_path}")

    # 3. Establecer un trigger razonable para liberar la CPU (ej. cada 10 segundos)
    query = gold_kpis.writeStream \
        .format("parquet") \
        .option("path", gold_path) \
        .option("checkpointLocation", checkpoint_path) \
        .outputMode("append") \
        .trigger(processingTime="10 seconds") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    iniciar_agregacion_gold()