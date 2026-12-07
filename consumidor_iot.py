"""Actividad 1 - Consumidor IoT.
Lee de 'telemetria-iot', enriquece con ubicacion/responsable/timestamp
y guarda en MongoDB (coleccion telemetria_enriquecida)."""
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

TOPIC = "telemetria-iot"

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

mongo = MongoClient("mongodb://localhost:27017")
coleccion = mongo["invernadero"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-enriquecimiento",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor IoT iniciado. Esperando mensajes...")
try:
    for msg in consumer:
        dato = msg.value
        info = sensores_info.get(dato["sensor_id"], {"ubicacion": "Desconocida", "responsable": "N/A"})
        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info["ubicacion"],
            "responsable": info["responsable"],
            "timestamp": datetime.now().isoformat(),
        }
        coleccion.insert_one(documento)
        documento.pop("_id", None)  # insert_one agrega _id; lo quitamos solo para imprimir
        print(f"Guardado en MongoDB: {documento}")
except KeyboardInterrupt:
    print("\nDeteniendo consumidor...")
finally:
    consumer.close()
    mongo.close()
