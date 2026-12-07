"""Actividad 2 - Filtro de alertas (consumidor + productor).
Lee de 'telemetria-bruta'; si temperatura > 30 re-publica en 'alertas-criticas',
si no, descarta el mensaje."""
from kafka import KafkaConsumer, KafkaProducer
import json

TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL = 30

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=["localhost:9092"],
    group_id="grupo-filtro",
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
)

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8") if k else None,
)

print(f"Filtro iniciado: {TOPIC_ENTRADA} -> (temp > {UMBRAL}) -> {TOPIC_SALIDA}")
try:
    for msg in consumer:
        dato = msg.value
        if dato["temperatura"] > UMBRAL:
            producer.send(TOPIC_SALIDA, key=msg.key, value=dato)
            print(f"ALERTA reenviada: {dato}")
        else:
            print(f"Descartado (temp {dato['temperatura']} <= {UMBRAL})")
except KeyboardInterrupt:
    print("\nDeteniendo filtro...")
finally:
    producer.flush()
    producer.close()
    consumer.close()
