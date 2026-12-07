"""Actividad 2 - Consumidor MongoDB.
Lee solo de 'alertas-criticas' e inserta en la colección alertas_temperatura."""
from kafka import KafkaConsumer
from pymongo import MongoClient
import json

TOPIC = "alertas-criticas"

mongo = MongoClient("mongodb://localhost:27017")
coleccion = mongo["invernadero"]["alertas_temperatura"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Consumidor MongoDB iniciado. Esperando alertas...")
try:
    for msg in consumer:
        documento = dict(msg.value)
        coleccion.insert_one(documento)
        documento.pop("_id", None)
        print(f"Insertado en MongoDB: {documento}")
except KeyboardInterrupt:
    print("\nDeteniendo consumidor...")
finally:
    consumer.close()
    mongo.close()
