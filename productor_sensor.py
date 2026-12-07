"""Actividad 2 - Productor de sensores.
Envía cada segundo telemetría bruta al topic 'telemetria-bruta'."""
from kafka import KafkaProducer
from datetime import datetime
import json
import random
import time

TOPIC = "telemetria-bruta"

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

print("Productor de sensores iniciado (Ctrl+C para detener)...")
try:
    while True:
        sensor_id = f"S-0{random.randint(1, 4)}"
        mensaje = {
            "sensor_id": sensor_id,
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        producer.send(TOPIC, key=sensor_id, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nDeteniendo productor...")
finally:
    producer.flush()
    producer.close()
