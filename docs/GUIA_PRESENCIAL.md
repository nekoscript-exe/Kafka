# Guía de ejecución presencial

## Preparación

Desde la raíz del proyecto, comprueba Docker, los servicios y los puertos. Estos comandos solo inspeccionan el equipo.

```bash
cd ~/Proyectos/Kafka
docker compose version
docker ps -a
ss -ltn
./scripts/iniciar.sh
docker compose build herramientas
```

El inicio espera la salud de Kafka y MongoDB y crea los tres topics si faltan. Usa `KAFKA_PORT`, `MONGO_PORT`, `SPARK_CONTEO_PORT` y `SPARK_VENTANA_PORT` en `.env` si necesitas cambiar los puertos del host. Sustituye también los números en los comandos de inspección que se ejecuten desde el host.

## Demostración en terminales

Para iniciar cada actividad en segundo plano, usa `./scripts/demo.sh 1`, `./scripts/demo.sh 2` o `./scripts/demo.sh 3`. Luego abre una terminal para cada componente y usa `docker compose logs -f SERVICIO`. Pulsa Ctrl+C para salir de los logs.

Para iniciar los componentes de forma individual, ejecuta una línea por terminal desde la raíz. Inicia primero los consumidores, luego el productor. Usa esta modalidad con los servicios de la actividad detenidos.

```bash
# Actividad 1
docker compose up --no-deps --no-build consumidor-iot
docker compose up --no-deps --no-build productor-iot

# Actividad 2
docker compose up --no-deps --no-build consumidor-mongodb
docker compose up --no-deps --no-build filtro-alertas
docker compose up --no-deps --no-build productor-sensor

# Actividad 3, con la actividad 2 en marcha
docker compose up --no-deps --no-build spark-conteo
docker compose up --no-deps --no-build spark-ventana
```

Deja correr la actividad 1 al menos 20 segundos. Espera de 60 a 90 segundos para tener varios lotes de Spark. El arranque inicial de Spark puede tardar algunos segundos. Cada consulta escribe en un volumen distinto. Al reanudar, Spark recupera el estado y los offsets desde su checkpoint. La consola muestra la hora UTC.

## Inspección y pruebas

```bash
docker compose ps
docker compose logs -f kafka mongo
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --describe
docker compose exec -T kafka /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka:29092 describe --status
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic alertas-criticas --from-beginning --max-messages 5
docker compose exec mongo mongosh kafka_academico
```

En `mongosh` puedes inspeccionar los documentos completos con `db.telemetria_enriquecida.find().limit(10)` y `db.alertas_temperatura.find().limit(10)`. Para comprobar el umbral usa `db.alertas_temperatura.countDocuments({temperatura: {$lte: 30}})`.

Con las consultas activas, abre Spark UI para [conteo](http://127.0.0.1:4040) y [ventana](http://127.0.0.1:4041). La pestaña **Structured Streaming** muestra las consultas, los micro-lotes y sus tiempos.

```bash
docker compose run --rm --no-deps herramientas
docker compose run --rm --no-deps herramientas python3 -m tests.integracion smoke
# Ejecutar mientras estén activas las actividades indicadas
docker compose run --rm --no-deps herramientas python3 -m tests.integracion 1
docker compose run --rm --no-deps herramientas python3 -m tests.integracion 2
docker compose logs --no-color --no-log-prefix spark-conteo > /tmp/kafka-conteo.log
docker compose logs --no-color --no-log-prefix spark-ventana > /tmp/kafka-ventana.log
python3 -m tests.spark_resultados /tmp/kafka-conteo.log /tmp/kafka-ventana.log
```

La prueba 2 publica tres lecturas reales con timestamps distintos. Verifica la publicación de las tres en `telemetria-bruta` y busca exactamente esas marcas en el topic de alertas y en MongoDB. La lectura de 30.1 °C también llega a Spark si está activo.

Para verificar los listeners publicados desde Ubuntu, crea un entorno virtual para los clientes Python. Ajusta las dos variables si cambiaste los puertos.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 MONGO_URI=mongodb://127.0.0.1:27017 \
  .venv/bin/python -m tests.integracion smoke
```

## Reproducir las cuatro capturas

Abre una terminal amplia, cambia a la raíz y limpia la pantalla con `clear` antes de cada comando. En Ubuntu GNOME pulsa **Impr Pant**, elige **Ventana**, selecciona la terminal y guarda la imagen con el nombre indicado dentro de `evidencias/`. Maximiza la ventana o reduce el tamaño de letra si alguna tabla se corta.

| Archivo | Comando | Qué mostrar |
| --- | --- | --- |
| `01-mongodb-enriquecida.png` | `./scripts/consultar.sh 1` | Total de al menos diez y diez filas con ubicación, responsable y timestamp. |
| `02-mongodb-alertas.png` | `./scripts/consultar.sh 2` | Total, conteo superior a 30 °C y conteo menor o igual a 30 °C en cero. |
| `03-spark-conteo.png` | `./scripts/tablas_spark.sh conteo` | Dos micro-lotes completos donde suba al menos un conteo. |
| `04-spark-ventana.png` | `./scripts/tablas_spark.sh ventana` | Dos micro-lotes con las columnas `window`, `sensor_id` y `temp_media`. |

Si los últimos lotes de Spark no muestran cambios visibles, espera al siguiente lote con alertas y vuelve a ejecutar el comando. Los comandos de Spark extraen las dos últimas tablas completas con filas tal como las imprimió cada consulta. Puedes seguir toda la salida con `docker compose logs -f spark-conteo` y `docker compose logs -f spark-ventana`.


Para volver a imprimir los lotes exactos de las capturas guardadas, usa los logs entregados.

```bash
./scripts/tablas_spark.sh conteo resultados/spark-conteo.log
sed '/^Batch: 29$/,$d' resultados/spark-ventana.log | ./scripts/tablas_spark.sh ventana /dev/stdin
```

## Cierre y entrega

Ejecuta `./scripts/detener.sh` al terminar. El proyecto se puede volver a iniciar desde los volúmenes conservados. Tras revisar la entrega, publicar en el repositorio autorizado e incorporar su enlace en la portada del PDF. Si el repositorio es privado, invitar a `@javivedev` y verificar que tenga acceso antes de entregar.
