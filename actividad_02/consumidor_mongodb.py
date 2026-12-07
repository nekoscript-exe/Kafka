from comun import ALERTAS, consumir, ejecutar, guardar, mongo


def main():
    with mongo() as cliente:
        coleccion = cliente.kafka_academico.alertas_temperatura

        def procesar(datos, mensaje):
            guardar(coleccion, datos, mensaje)
            print("Alerta guardada", datos)

        consumir(ALERTAS, "actividad-02-mongodb", procesar)


if __name__ == "__main__":
    ejecutar(main)
