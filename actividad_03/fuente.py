import os

from pyspark.sql import SparkSession, functions as F, types as T

ESQUEMA = T.StructType([
    T.StructField("sensor_id", T.StringType()),
    T.StructField("temperatura", T.DoubleType()),
    T.StructField("timestamp", T.StringType()),
])


def iniciar(nombre):
    spark = (SparkSession.builder.appName(nombre)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    kafka = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    alertas = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", kafka)
               .option("subscribe", "alertas-criticas")
               .option("startingOffsets", "earliest")
               .load()
               .select(F.from_json(F.col("value").cast("string"), ESQUEMA).alias("alerta"))
               .select("alerta.*")
               .where(F.col("sensor_id").isNotNull()))
    print(f"{nombre} | Spark {spark.version} | Kafka {kafka} | zona UTC", flush=True)
    return spark, alertas
