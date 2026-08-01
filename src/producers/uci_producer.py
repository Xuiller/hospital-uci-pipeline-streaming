# src/producers/uci_producer.py
import json
import time
import random
import os
import argparse
from datetime import datetime
from kafka import KafkaProducer

# 🛡️ Leemos la configuración del entorno de forma segura
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC_VITAL_SIGNS", "uci-vital-signs")

# Listas para generar nombres realistas de pacientes dinámicamente
NOMBRES = ["Juan", "María", "Carlos", "Ana", "Luis", "Elena", "Pedro", "Sofia", "Jorge", "Lucía", "Diego", "Carmen"]
APELLIDOS = ["Pérez", "Gómez", "Ruiz", "Torres", "Vargas", "Mendoza", "Castro", "Ríos", "Silva", "Morales"]

def generar_pacientes_uci(cantidad):
    """Genera dinámicamente una lista de N pacientes asignados a camas de UCI."""
    pacientes = []
    for i in range(1, cantidad + 1):
        nombre = f"{random.choice(NOMBRES)} {random.choice(APELLIDOS)}"
        pacientes.append({
            "id_paciente": f"PAC-{100 + i}",
            "cama": f"UCI-{i:02d}", # Formato UCI-01, UCI-02...
            "nombre": nombre
        })
    return pacientes

def crear_productor_kafka():
    """Inicializa la conexión con el cluster de Kafka."""
    print(f"📡 Conectando al broker de Kafka en: {KAFKA_BOOTSTRAP_SERVERS}...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=5
        )
        print("✅ Conexión a Kafka establecida exitosamente.")
        return producer
    except Exception as e:
        print(f"❌ Error al conectar con Kafka: {e}")
        raise e

def generar_evento_biomedico(paciente):
    """Simula la lectura instantánea de un monitor de UCI."""
    # 8% de probabilidad de generar un evento de crisis/alerta
    es_crisis = random.random() < 0.08

    if es_crisis:
        frecuencia_cardiaca = random.randint(125, 165)  # Taquicardia severa
        saturacion_oxigeno = random.randint(80, 89)     # Hipoxia crítica
        presion_sistolica = random.randint(145, 185)
    else:
        frecuencia_cardiaca = random.randint(60, 95)    # Normal
        saturacion_oxigeno = random.randint(95, 100)   # Normal
        presion_sistolica = random.randint(110, 130)   # Normal

    return {
        "id_evento": f"EVT-{random.randint(100000, 999999)}",
        "timestamp_registro": datetime.now().isoformat(),
        "id_paciente": paciente["id_paciente"],
        "cama_uci": paciente["cama"],
        "nombre_paciente": paciente["nombre"],
        "metricas": {
            "frecuencia_cardiaca_bpm": frecuencia_cardiaca,
            "saturacion_oxigeno_spo2": saturacion_oxigeno,
            "presion_sistolica_mmhg": presion_sistolica
        }
    }

def emitir_signos_vitales(num_pacientes, intervalo):
    pacientes = generar_pacientes_uci(num_pacientes)
    producer = crear_productor_kafka()
    
    print(f"\n🏥 Simulación iniciada para {num_pacientes} camas/pacientes en UCI.")
    print(f"🚀 Enviando eventos al tópico '{TOPIC_NAME}' cada {intervalo} segundos.")
    print("Presione Ctrl + C para detener la transmisión.\n")

    try:
        while True:
            # Seleccionamos un paciente al azar en la UCI para enviar su evento de monitoreo
            paciente = random.choice(pacientes)
            evento = generar_evento_biomedico(paciente)

            producer.send(TOPIC_NAME, value=evento)
            
            spo2 = evento["metricas"]["saturacion_oxigeno_spo2"]
            fc = evento["metricas"]["frecuencia_cardiaca_bpm"]
            
            alerta_flag = "🚨 [CRISIS]" if spo2 < 90 or fc > 120 else "🟢 [NORMAL]"
            print(f"{alerta_flag} {evento['timestamp_registro']} | {paciente['cama']} ({paciente['nombre']}) ➔ FC: {fc} bpm, SpO2: {spo2}%")

            time.sleep(intervalo)

    except KeyboardInterrupt:
        print("\n⏹️ Transmisión detenida por el usuario.")
    finally:
        producer.close()

if __name__ == "__main__":
    # ⚙️ Configuración de parámetros por consola
    parser = argparse.ArgumentParser(description="Simulador de Monitores UCI para Apache Kafka")
    parser.add_argument(
        "--pacientes", "-p", 
        type=int, 
        default=10, 
        help="Cantidad de pacientes/camas a simular en la UCI (Por defecto: 10)"
    )
    parser.add_argument(
        "--intervalo", "-i", 
        type=float, 
        default=1.0, 
        help="Intervalo de emisión en segundos entre lecturas (Por defecto: 1.0 s)"
    )
    
    args = parser.parse_args()
    emitir_signos_vitales(num_pacientes=args.pacientes, intervalo=args.intervalo)