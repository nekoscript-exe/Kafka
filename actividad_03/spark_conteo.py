import os

from actividad_03.fuente import iniciar


def main():
    spark, alertas = iniciar("Conteo de alertas por sensor")
    conteo = alertas.groupBy("sensor_id").count().orderBy("sensor_id")
    flujo = (conteo.writeStream.format("console")
             .queryName("conteo_por_sensor")
             .outputMode("complete")
             .option("checkpointLocation", os.getenv("CHECKPOINT_DIR", "/checkpoints/conteo"))
             .trigger(processingTime="5 seconds")
             .start())
    try:
        flujo.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
