"""Pruebas con el broker y la base de datos reales del proyecto."""
import argparse
import json
import time
from datetime import datetime
from uuid import uuid4

from confluent_kafka import KafkaException, TopicPartition

from actividad_01.consumidor_iot import SENSORES_INFO
from comun import ALERTAS, BRUTA, IOT, KAFKA, consumidor, mongo, productor, publicar, utc_ahora


def esperar(consulta, limite=75):
    fin = time.monotonic() + limite
    while time.monotonic() < fin:
        resultado = consulta()
        if resultado:
            return resultado
        time.sleep(0.5)
    raise TimeoutError("No se observó el resultado en el plazo de la prueba")


def leer_offsets(cliente, topic, inicial, final):
    if inicial >= final:
        return
    cliente.assign([TopicPartition(topic, 0, inicial)])
    limite = time.monotonic() + 15
    while time.monotonic() < limite:
        evento = cliente.poll(1)
        if evento is None:
            continue
        if evento.error():
            raise KafkaException(evento.error())
        if evento.offset() >= final:
            return
        yield evento.offset(), json.loads(evento.value())
        if evento.offset() == final - 1:
            return
    raise TimeoutError(f"No se pudo leer {topic}[{inicial}:{final}]")


def smoke():
    with mongo() as cliente:
        assert cliente.admin.command("ping")["ok"] == 1
        print(f"MongoDB {cliente.server_info()['version']}: ping OK")
    datos = {"sensor_id": "S-01", "temperatura": 23.45}
    escrito = publicar(productor(), IOT, datos)
    cliente = consumidor(f"smoke-{uuid4()}")
    try:
        offset = escrito.offset()
        assert escrito.partition() == 0
        assert list(leer_offsets(cliente, IOT, offset, offset + 1)) == [(offset, datos)]
        print(f"Kafka {KAFKA}: producción y consumo confirmados en {IOT}[0] offset={offset}: {datos}")
    finally:
        cliente.close()


def actividad_1():
    with mongo() as cliente:
        coleccion = cliente.kafka_academico.telemetria_enriquecida

        def suficientes():
            total = coleccion.count_documents({})
            sensores = coleccion.distinct("sensor_id")
            return total if total >= 10 and set(sensores) == set(SENSORES_INFO) else 0

        total = esperar(suficientes)
        for doc in coleccion.find({}, {"_id": 0}):
            assert set(doc) == {"sensor_id", "temperatura", "ubicacion", "responsable", "timestamp"}
            assert isinstance(doc["temperatura"], float) and 15 <= doc["temperatura"] <= 38
            assert isinstance(doc["timestamp"], datetime) and doc["timestamp"] <= utc_ahora()
            for campo, valor in SENSORES_INFO[doc["sensor_id"]].items():
                assert doc[campo] == valor
        print(f"Actividad 1: {total} documentos persistidos y validados para los cuatro sensores")


def actividad_2():
    kafka = consumidor(f"verificar-umbral-{uuid4()}")
    try:
        inicio = kafka.get_watermark_offsets(TopicPartition(ALERTAS, 0), timeout=10)[1]
        salida = productor()
        enviados = []
        for temperatura in (29.9, 30.0, 30.1):
            datos = {"sensor_id": "S-04", "temperatura": temperatura, "timestamp": utc_ahora().isoformat()}
            evento = publicar(salida, BRUTA, datos)
            assert list(leer_offsets(kafka, BRUTA, evento.offset(), evento.offset() + 1)) == [
                (evento.offset(), datos)
            ]
            enviados.append(datos)
            print(f"{BRUTA}[0] offset={evento.offset()}: {datos}")

        with mongo() as cliente:
            coleccion = cliente.kafka_academico.alertas_temperatura
            marcas = {"$in": [dato["timestamp"] for dato in enviados]}
            filtro = {"sensor_id": "S-04", "timestamp": marcas}
            esperar(lambda: coleccion.find_one(enviados[-1]))
            final = kafka.get_watermark_offsets(TopicPartition(ALERTAS, 0), timeout=10)[1]
            reenviados = [(offset, datos) for offset, datos in leer_offsets(kafka, ALERTAS, inicio, final)
                          if datos["timestamp"] in marcas["$in"] and datos["sensor_id"] == "S-04"]
            assert [datos for _, datos in reenviados] == [enviados[-1]], reenviados
            guardados = list(coleccion.find(filtro, {"_id": 0}))
            assert guardados == [enviados[-1]], guardados
            invalidas = coleccion.count_documents({"temperatura": {"$lte": 30}})
            assert invalidas == 0
            print(f"{ALERTAS}[0] offset={reenviados[0][0]}: solo se publicó 30.1 °C")
            print("MongoDB para los tres timestamps:", guardados)
            print(f"MongoDB total={coleccion.count_documents({})} con temperatura <= 30 °C: {invalidas}")
    finally:
        kafka.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prueba", choices=["smoke", "1", "2"])
    prueba = parser.parse_args().prueba
    {"smoke": smoke, "1": actividad_1, "2": actividad_2}[prueba]()
