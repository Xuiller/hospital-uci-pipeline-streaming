# src/utils/kafka_connectors.py
import os
import sys
import yaml
import boto3
from botocore.client import Config

# Añade la raíz del proyecto al path de Python dinámicamente
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

def cargar_configuracion():
    ruta_config = os.path.join(os.path.dirname(__file__), "../../config/settings.yaml")
    with open(ruta_config, "r") as f:
        return yaml.safe_load(f)

def asegurar_bucket_minio(bucket_name: str):
    """Garantiza la existencia de un bucket en MinIO con credenciales de entorno."""
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY", "uci_admin")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY", "uci_secure_password_2026")

    try:
        s3 = boto3.client(
            's3',
            endpoint_url=minio_endpoint,
            aws_access_key_id=minio_access_key,
            aws_secret_access_key=minio_secret_key,
            config=Config(signature_version='s3v4'),
            region_name="us-east-1"
        )
        buckets = [b['Name'] for b in s3.list_buckets().get('Buckets', [])]
        if bucket_name not in buckets:
            print(f"🪣 Creando bucket '{bucket_name}' en MinIO...")
            s3.create_bucket(Bucket=bucket_name)
            print(f"✅ Bucket '{bucket_name}' listo.")
    except Exception as e:
        print(f"⚠️ Error al verificar/crear bucket {bucket_name}: {e}")