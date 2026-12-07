import os

from pyspark.sql import functions as F

from actividad_03.fuente import iniciar


def main():
    spark, alertas = iniciar("Temperatura media por ventana")
    medias = (alertas.withColumn("tiempo_evento", F.to_timestamp("timestamp"))
              .withWatermark("tiempo_evento", "30 seconds")
              .groupBy(F.window("tiempo_evento", "30 seconds", "10 seconds"), "sensor_id")
              .agg(F.round(F.avg("temperatura"), 2).alias("temp_media"))
              .select("window", "sensor_id", "temp_media"))
    flujo = (medias.writeStream.format("console")
             .queryName("media_por_ventana")
             .outputMode("update")
             .option("truncate", "false")
             .option("numRows", 50)
             .option("checkpointLocation", os.getenv("CHECKPOINT_DIR", "/checkpoints/ventana"))
             .trigger(processingTime="10 seconds")
             .start())
    try:
        flujo.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
