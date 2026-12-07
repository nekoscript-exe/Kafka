"""Clientes y formato compartidos por los componentes Python."""
import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, Producer
from pymongo import MongoClient

IOT = "telemetria-iot"
BRUTA = "telemetria-bruta"
ALERTAS = "alertas-criticas"
SENSORES = ("S-01", "S-02", "S-03", "S-04")
KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


def utc_ahora():
    return datetime.now(timezone.utc)


def lectura():
    return {"sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15, 38), 2)}


def productor():
    return Producer({"bootstrap.servers": KAFKA, "enable.idempotence": True,
                     "message.timeout.ms": 10000})


def publicar(cliente, topic, datos, *, clave=None):
    entrega = []
    cliente.produce(topic, key=clave or datos["sensor_id"],
                    value=json.dumps(datos, ensure_ascii=False).encode("utf-8"),
                    on_delivery=lambda error, mensaje: entrega.append((error, mensaje)))
    if cliente.flush(12) or not entrega:
        raise TimeoutError(f"Kafka no confirmó la publicación en {topic}")
    error, mensaje = entrega[0]
    if error:
        raise KafkaException(error)
    return mensaje


def consumidor(grupo):
    return Consumer({"bootstrap.servers": KAFKA, "group.id": grupo,
                     "auto.offset.reset": "earliest", "enable.auto.commit": False})


def consumir(topic, grupo, procesar):
    cliente = consumidor(grupo)
    cliente.subscribe([topic])
    print(f"Escuchando {topic} ({grupo})")
    try:
        while True:
            mensaje = cliente.poll(1)
            if mensaje is None:
                continue
            if mensaje.error():
                raise KafkaException(mensaje.error())
            procesar(json.loads(mensaje.value()), mensaje)
            for particion in cliente.commit(message=mensaje, asynchronous=False):
                if particion.error:
                    raise KafkaException(particion.error)
    finally:
        cliente.close()


def mongo():
    return MongoClient(os.getenv("MONGO_URI", "mongodb://127.0.0.1:27017"),
                       serverSelectionTimeoutMS=5000, tz_aware=True)


def guardar(coleccion, datos, mensaje):
    clave = f"{mensaje.topic()}:{mensaje.partition()}:{mensaje.offset()}"
    coleccion.update_one({"_id": clave}, {"$setOnInsert": datos}, upsert=True)


def emitir(topic, generar, intervalo):
    cliente = productor()
    while True:
        inicio = time.monotonic()
        datos = generar()
        publicar(cliente, topic, datos)
        print(topic, datos)
        time.sleep(max(0, intervalo - (time.monotonic() - inicio)))


def ejecutar(funcion):
    def terminar(_senal, _marco):
        sys.exit(0)

    signal.signal(signal.SIGTERM, terminar)
    try:
        funcion()
    except KeyboardInterrupt:
        pass
