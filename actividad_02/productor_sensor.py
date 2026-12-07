from comun import BRUTA, ejecutar, emitir, lectura, utc_ahora


def lectura_con_timestamp():
    return {**lectura(), "timestamp": utc_ahora().isoformat(timespec="microseconds")}


def main():
    emitir(BRUTA, lectura_con_timestamp, 1)


if __name__ == "__main__":
    ejecutar(main)
