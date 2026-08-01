FROM apache/spark:3.5.0

USER root

# Instalación de librerías esenciales para Streaming, MinIO y Dashboard
RUN pip install --no-cache-dir \
    kafka-python \
    pyspark \
    pandas \
    pyarrow \
    boto3 \
    pyyaml \
    streamlit \
    plotly \
    s3fs

WORKDIR /opt/spark-apps