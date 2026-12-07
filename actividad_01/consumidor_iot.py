from comun import IOT, consumir, ejecutar, guardar, mongo, utc_ahora

SENSORES_INFO = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}


def enriquecer(datos):
    return {**datos, **SENSORES_INFO[datos["sensor_id"]], "timestamp": utc_ahora()}


def main():
    with mongo() as cliente:
        coleccion = cliente.kafka_academico.telemetria_enriquecida

        def procesar(datos, mensaje):
            documento = enriquecer(datos)
            guardar(coleccion, documento, mensaje)
            print("Enriquecido", documento)

        consumir(IOT, "actividad-01-mongodb", procesar)


if __name__ == "__main__":
    ejecutar(main)
