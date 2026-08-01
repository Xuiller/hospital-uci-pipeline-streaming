# src/dashboard/app.py
import os
import io
import streamlit as st
import pandas as pd
import pyarrow.parquet as pq
import boto3
from botocore.client import Config
import plotly.express as px

# 🎨 1. Configuración de la página (Única declaración al inicio)
st.set_page_config(
    page_title="Monitoreo UCI - Capa Gold",
    page_icon="🏥",
    layout="wide"
)

# 🛡️ Variables de entorno MinIO
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "uci_admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "uci_secure_password_2026")
BUCKET_NAME = os.getenv("GOLD_BUCKET", "uci-gold")
PREFIX = "kpi_pacientes_minuto/"

st.title("🏥 Centro de Monitoreo UCI - Capa Gold")
st.subheader("Indicadores Clínicos en Tiempo Real (MinIO / S3)")

def obtener_cliente_s3():
    return boto3.client(
        's3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )

def cargar_datos_gold():
    """Lee todos los archivos Parquet acumulados en la Capa Gold usando Boto3 + PyArrow."""
    try:
        s3 = obtener_cliente_s3()
        response = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=PREFIX)
        
        if 'Contents' not in response:
            return pd.DataFrame()

        dfs = []
        for obj in response['Contents']:
            key = obj['Key']
            if key.endswith('.parquet'):
                file_obj = s3.get_object(Bucket=BUCKET_NAME, Key=key)
                buffer = io.BytesIO(file_obj['Body'].read())
                table = pq.read_table(buffer)
                dfs.append(table.to_pandas())

        if dfs:
            return pd.concat(dfs, ignore_index=True)
        else:
            return pd.DataFrame()
            
    except Exception as e:
        st.error(f"Error al conectar con MinIO: {e}")
        return pd.DataFrame()

# ⏱️ Decorador nativo: re-ejecuta esta función automáticamente cada 5 segundos
@st.fragment(run_every="5s")
def renderizar_dashboard_en_vivo():
    df_gold = cargar_datos_gold()

    if not df_gold.empty:
        # Asegurar tipos y orden cronológico
        df_gold['inicio_ventana'] = pd.to_datetime(df_gold['inicio_ventana'])
        df_gold = df_gold.sort_values(by='inicio_ventana', ascending=False)

        # 1. Métricas Principales (KPIs)
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Pacientes Monitoreados", df_gold['id_paciente'].nunique())
        col2.metric("Registros Procesados", int(df_gold['total_registros_minuto'].sum()))
        col3.metric("🚨 Total Crisis Detectadas", int(df_gold['total_eventos_crisis'].sum()))
        col4.metric("Promedio SpO2 Global", f"{df_gold['promedio_spo2'].mean():.1f}%")

        st.markdown("---")

        # 2. Gráficos Interactivos
        col_left, col_right = st.columns(2)

        with col_left:
            st.subheader("🫀 Frecuencia Cardíaca Promedio por Cama")
            fig_fc = px.bar(
                df_gold.head(20),
                x='cama_uci',
                y='promedio_fc_bpm',
                color='total_eventos_crisis',
                labels={'cama_uci': 'Cama UCI', 'promedio_fc_bpm': 'FC Promedio (BPM)'},
                color_continuous_scale='Reds',
                title="Últimas Ventanas Clínicas"
            )
            st.plotly_chart(fig_fc, use_container_width=True)

        with col_right:
            st.subheader("🩸 Niveles de Oxigenación (SpO2) por Cama")
            fig_spo2 = px.scatter(
                df_gold.head(20),
                x='cama_uci',
                y='promedio_spo2',
                size='total_registros_minuto',
                color='promedio_spo2',
                color_continuous_scale='RdYlGn_r',
                title="Saturación de Oxígeno Promedio"
            )
            st.plotly_chart(fig_spo2, use_container_width=True)

        st.markdown("---")

        # 3. Tabla de Datos
        st.subheader("📋 Tabla Analítica de la Capa Gold")
        st.dataframe(df_gold, use_container_width=True)

    else:
        st.info("⏳ Esperando archivos en la Capa Gold de MinIO... Asegúrate de tener corriendo `gold_stream.py`.")

# 🚀 Llamada a la función del fragmento
renderizar_dashboard_en_vivo()