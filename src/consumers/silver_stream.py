# src/consumers/silver_stream.py
from pyspark.sql.functions import col, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

from src.utils.spark_session import get_spark_session, cargar_configuracion
from src.utils.kafka_connectors import asegurar_bucket_minio

def iniciar_transformacion_silver():
    cfg = cargar_configuracion()
    
    bucket_silver = cfg["storage"]["silver_bucket"]
    bronze_path = cfg["storage"]["bronze_path"]
    silver_path = cfg["storage"]["silver_path"]
    checkpoint_path = f"s3a://{bucket_silver}/_checkpoints/vital_signs_cleaned/"

    # 1. Asegurar Infraestructura
    asegurar_bucket_minio(bucket_silver)

    # 2. Inicializar Spark Session y limitar particiones de shuffle
    spark = get_spark_session("UCI-Silver-Streaming-Transformation")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    spark.sparkContext.setLogLevel("WARN")

    # 3. Esquema esperado de los archivos Parquet en Bronze
    bronze_schema = StructType([
        StructField("id_evento", StringType(), True),
        StructField("timestamp_evento", TimestampType(), True),
        StructField("id_paciente", StringType(), True),
        StructField("cama_uci", StringType(), True),
        StructField("nombre_paciente", StringType(), True),
        StructField("frecuencia_cardiaca_bpm", IntegerType(), True),
        StructField("saturacion_oxigeno_spo2", IntegerType(), True),
        StructField("presion_sistolica_mmhg", IntegerType(), True),
        StructField("ingestion_timestamp", TimestampType(), True)
    ])

    print("📥 Leyendo stream desde la Capa Bronze (MinIO)...")

    # 4. Leer archivos Parquet desde Bronze limitando archivos por trigger
    bronze_stream = spark.readStream \
        .schema(bronze_schema) \
        .option("maxFilesPerTrigger", 20) \
        .parquet(bronze_path)

    # 5. Transformaciones, Limpieza y Catalogación de Salud
    silver_df = bronze_stream \
        .filter(
            (col("frecuencia_cardiaca_bpm") > 0) & 
            (col("saturacion_oxigeno_spo2") > 0) &
            col("id_paciente").isNotNull()
        ) \
        .withColumn(
            "estado_salud",
            when(
                (col("saturacion_oxigeno_spo2") < 90) | (col("frecuencia_cardiaca_bpm") > 120), 
                "CRISIS"
            ).when(
                (col("saturacion_oxigeno_spo2") < 94) | (col("frecuencia_cardiaca_bpm") > 100), 
                "ALERTA"
            ).otherwise("NORMAL")
        ) \
        .withColumn("es_crisis", when(col("estado_salud") == "CRISIS", 1).otherwise(0))

    # 6. Guardar en MinIO (Capa Silver)
    print(f"🚀 Guardando datos transformados en MinIO -> {silver_path}")

    query = silver_df.writeStream \
        .format("parquet") \
        .option("path", silver_path) \
        .option("checkpointLocation", checkpoint_path) \
        .outputMode("append") \
        .trigger(processingTime="5 seconds") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    iniciar_transformacion_silver()