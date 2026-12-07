# Informe de validación

**Ian Azael Hernandez Silva · Manejo masivo de datos**  
Lifelya, Ubuntu 26.04.1 LTS. Ejecución del 6 de diciembre de 2026, hora de Ciudad de México. Los timestamps de Kafka, MongoDB y Spark que aparecen en las evidencias están en UTC.

## Entorno y aislamiento

Antes de arrancar se inspeccionaron Docker Compose 5.8.1, las imágenes, los contenedores, los puertos y las prácticas Spark locales. Los puertos 9092, 27017, 4040 y 4041 estaban libres. El host tenía Python 3.14.4 y Java 25. Para Spark se reutilizó la imagen Apache Spark ya presente en Lifelya, con Python 3.10.12, Scala 2.12.18 y Java 17.0.17. Los clientes del host se instalaron en `.venv` para verificar el listener externo.

El laboratorio 2025/26 documenta Spark 3.5.0 con Hadoop, y el de 2026/27 un módulo Kafka en KRaft. Sus configuraciones sirvieron de referencia para revisar qué se podía reutilizar. Se usó la imagen local de Spark y un proyecto Compose propio, con red, broker, MongoDB y volúmenes dedicados. No se modificaron los proyectos vecinos. [BigDataAplicadoLab 2025/26](https://github.com/josepgarcia/BigDataAplicadoLab-2526) · [BigDataAplicadoLab 2026/27](https://github.com/josepgarcia/BigDataAplicadoLab_2627)

| Componente | Configuración verificada |
| --- | --- |
| Kafka | Apache Kafka 3.9.1, un broker y controlador KRaft. Listener interno `kafka:29092` y externo `127.0.0.1:9092`. |
| MongoDB | 8.0.17, base `kafka_academico`. |
| Spark | 3.5.8 con Scala 2.12.18 y conector `spark-sql-kafka-0-10_2.12:3.5.8`. |
| Python | `confluent-kafka==2.12.2`, `pymongo==4.15.5` y `dnspython==2.8.0`. |

## Pruebas y resultados reales

| Prueba | Resultado observado | Registro |
| --- | --- | --- |
| Disponibilidad y Kafka real | Los dos healthchecks pasaron. Se creó cada topic con una partición y réplica. El quórum mostró al nodo 1 como líder. Un mensaje fue publicado y releído desde el host y otro desde Docker. | [Inicio](../resultados/infraestructura.log), [KRaft](../resultados/kraft.log), [host](../resultados/kafka-host.log), [red de Compose](../resultados/kafka-interno.log) |
| Unitarias | Cuatro pruebas pasaron. Se comprobó el esquema, el rango de 15 a 38 °C, el enriquecimiento de los cuatro sensores y el umbral estricto. | [Unitarias](../resultados/unitarias.log) |
| Actividad 1 | La primera prueba integradora validó 19 documentos y los cuatro sensores. La captura posterior mostró 197 documentos y una muestra de diez. | [Integración](../resultados/actividad-1.log), [consulta](../evidencias/01-mongodb-enriquecida.txt) |
| Actividad 2 | Se leyeron 29.9, 30.0 y 30.1 °C en `telemetria-bruta`. Solo 30.1 °C apareció con su timestamp en `alertas-criticas` y MongoDB. La captura posterior registró 121 alertas, todas superiores a 30 °C. | [Integración](../resultados/actividad-2.log), [consulta](../evidencias/02-mongodb-alertas.txt) |
| Actividad 3, conteo | Se verificaron 11 lotes no vacíos después de reiniciar. El total pasó de 91 a 107. Entre los lotes 51 y 52, S-03 pasó de 25 a 26 alertas. | [Validación](../resultados/spark-validacion.log), [consola](../evidencias/03-spark-conteo.txt), [log](../resultados/spark-conteo.log) |
| Actividad 3, ventana | Se verificaron siete lotes no vacíos y diez inicios de ventana alineados a intervalos de 10 segundos. Once pares de ventana y sensor cambiaron su media. El checkpoint registró el avance del watermark. | [Validación](../resultados/spark-validacion.log), [consola](../evidencias/04-spark-ventana.txt), [log](../resultados/spark-ventana.log), [checkpoints](../resultados/spark-ui-checkpoints.log) |
| Detención y reinicio | Se ejecutaron las tres variantes de `demo.sh` y `detener.sh`. Dos documentos de referencia conservaron todos sus valores, Kafka recuperó su log y Spark retomó los números de lote guardados. | [Reinicio](../resultados/reinicio.log), [checkpoints](../resultados/spark-ui-checkpoints.log) |

Los conteos de MongoDB y Spark corresponden a instantes distintos del flujo. Las temperaturas son lecturas generadas por los productores de la práctica. Las consultas, los mensajes Kafka y los documentos corresponden a ejecuciones reales.

## Evidencias y entrega

Las cuatro imágenes son capturas de ventanas de terminal XTerm en un escritorio virtual Xvfb. Las dos primeras ejecutaron consultas reales de MongoDB. Las dos de Spark muestran tablas de los logs guardados de sus consultas. La carpeta `evidencias/` incluye el texto de cada captura y la [guía presencial](GUIA_PRESENCIAL.md) documenta cómo repetirlas.

El repositorio local todavía no tiene remoto. El borrador del PDF queda pendiente de revisión y de incorporar la URL definitiva. Si se elige un repositorio privado, el profesor debe tener acceso como `@javivedev`.
