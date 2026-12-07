# Kafka: Actividades 1, 2 y 3

**Alumna:** Tanny Geraldine Correa Chávez · UPQ

Scripts de la práctica de Apache Kafka (UPQ). Todos asumen Kafka en `localhost:9092` y MongoDB en `localhost:27017`.

## Requisitos
```bash
pip install kafka-python-ng pymongo pyspark==3.5.0   # Spark necesita Java 8/11/17
docker-compose up -d                                  # Kafka (modulo02kafka)
docker run -d --name mongo -p 27017:27017 mongo:7     # MongoDB
```

## Crear los topics
```bash
docker exec -it kafka-broker-1 bash
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
```

## Actividad 1: Enriquecimiento de datos en vuelo
| Script | Qué hace |
|---|---|
| `productor_iot.py` | Cada 2 s envía `sensor_id` (S-01..S-04) y `temperatura` (15-38 ºC) a `telemetria-iot`. |
| `consumidor_iot.py` | Lee el topic, agrega `ubicacion`, `responsable` y `timestamp`, y guarda en MongoDB (`invernadero.telemetria_enriquecida`). |

Orden: ejecutar `consumidor_iot.py` y luego `productor_iot.py`.

## Actividad 2: Pipeline de dos topics
| Script | Qué hace |
|---|---|
| `productor_sensor.py` | Cada 1 s envía telemetría con `timestamp` a `telemetria-bruta`. |
| `filtro_alertas.py` | Consume `telemetria-bruta`; si `temperatura > 30` re-publica en `alertas-criticas`, si no, descarta. |
| `consumidor_mongodb.py` | Consume `alertas-criticas` y guarda en MongoDB (`invernadero.alertas_temperatura`). |

Orden: `consumidor_mongodb.py`, `filtro_alertas.py`, `productor_sensor.py` (3 terminales).

## Actividad 3: Spark Structured Streaming
Requiere el pipeline de la Actividad 2 en marcha.
| Script | Qué hace |
|---|---|
| `spark_conteo.py` | Número de alertas por sensor, impreso cada 5 s (modo `complete`). |
| `spark_ventana.py` | Temperatura media por sensor en ventana de 30 s con slide de 10 s (modo `update`, watermark 30 s). |

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_conteo.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_ventana.py
```

## Comprobar MongoDB
```bash
docker exec -it mongo mongosh
use invernadero
db.telemetria_enriquecida.find().limit(10)
db.alertas_temperatura.find({temperatura: {$lte: 30}}).count()   // debe dar 0
```
