from comun import ALERTAS, BRUTA, consumir, ejecutar, productor, publicar


def es_critica(temperatura):
    return temperatura > 30


def main():
    salida = productor()

    def procesar(datos, _mensaje):
        if es_critica(datos["temperatura"]):
            publicar(salida, ALERTAS, datos)
            print("Alerta publicada", datos)
        else:
            print("Lectura descartada", datos)

    consumir(BRUTA, "actividad-02-filtro", procesar)


if __name__ == "__main__":
    ejecutar(main)
