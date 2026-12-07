# Kafka, MongoDB y Spark Structured Streaming

**Ian Azael Hernandez Silva · Manejo masivo de datos**

Práctica de telemetría de cuatro sensores de un invernadero. Kafka recibe las lecturas, Python aplica las reglas y MongoDB conserva los documentos. Spark lee las alertas en paralelo y muestra dos agregaciones en consola.

| Actividad | Scripts | Resultado |
| --- | --- | --- |
| 1 | `actividad_01/productor_iot.py`, `actividad_01/consumidor_iot.py` | Lecturas con ubicación, responsable y hora de recepción en `telemetria_enriquecida`. |
| 2 | `actividad_02/productor_sensor.py`, `actividad_02/filtro_alertas.py`, `actividad_02/consumidor_mongodb.py` | Lecturas superiores a 30 °C en `alertas-criticas` y `alertas_temperatura`. |
| 3 | `actividad_03/spark_conteo.py`, `actividad_03/spark_ventana.py` | Conteo por sensor cada 5 s y temperatura media en ventanas de 30 s con avance de 10 s. |

## Ejecución

Se requiere Docker con Docker Compose. La primera ejecución descarga las imágenes y construye el entorno Python y Spark.

```bash
./scripts/iniciar.sh
./scripts/demo.sh 1
./scripts/demo.sh 2
./scripts/demo.sh 3
./scripts/detener.sh
```

La actividad 3 inicia también el pipeline de la actividad 2. `detener.sh` conserva los volúmenes de Kafka, MongoDB y los dos checkpoints de Spark. El proyecto usa Kafka `127.0.0.1:9092` desde el host y `kafka:29092` entre contenedores. Si hay conflicto, copia `.env.example` a `.env` y ajusta los puertos.

- [Guía de ejecución presencial y capturas](docs/GUIA_PRESENCIAL.md)
- [Informe de validación](docs/VALIDACION.md)
- [Evidencias de la ejecución](evidencias/)
- [Borrador del informe académico en PDF](output/pdf/Informe_Kafka_borrador.pdf)
- [Consigna original](https://app.notion.com/p/bc57d18e7bfb83d5b3a281e8a578c197)
