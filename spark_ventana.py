"""Actividad 3 - Script B: temperatura media por sensor con ventana deslizante
de 30 s (slide 10 s), usando el timestamp del mensaje como tiempo del evento."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, round as sround
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (
    SparkSession.builder.appName("VentanaTempMedia")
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
    .withColumn("ts", to_timestamp(col("timestamp")))
)

resultado = (
    alertas.withWatermark("ts", "30 seconds")
    .groupBy(window(col("ts"), "30 seconds", "10 seconds"), col("sensor_id"))
    .agg(sround(avg("temperatura"), 2).alias("temp_media"))
    .select("window", "sensor_id", "temp_media")
)

query = (
    resultado.writeStream.outputMode("update")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)
query.awaitTermination()
