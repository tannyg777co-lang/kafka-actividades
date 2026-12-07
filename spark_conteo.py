"""Actividad 3 - Script A: número de alertas por sensor (cada 5 s, modo complete)."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (
    SparkSession.builder.appName("ConteoAlertasPorSensor")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

crudo = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "latest")
    .load()
)

alertas = (
    crudo.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
)

conteo = alertas.groupBy("sensor_id").count()

query = (
    conteo.writeStream.outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="5 seconds")
    .start()
)
query.awaitTermination()
