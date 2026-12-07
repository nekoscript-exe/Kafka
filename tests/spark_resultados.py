"""Verifica tablas reales capturadas de los dos procesos Spark."""
import re
import sys
from datetime import datetime
from pathlib import Path


def lotes(ruta):
    texto = Path(ruta).read_text()
    return [cuerpo for cuerpo in re.split(r"(?m)^Batch: \d+", texto)[1:]]


def comprobar_conteo(ruta):
    tablas = []
    for cuerpo in lotes(ruta):
        tabla = {sensor: int(n) for sensor, n in
                 re.findall(r"\|\s*(S-0[1-4])\s*\|\s*(\d+)\s*\|", cuerpo)}
        if tabla:
            tablas.append(tabla)
    assert len(tablas) >= 2, "Se necesitan dos tablas con datos para el conteo"
    for anterior, posterior in zip(tablas, tablas[1:]):
        assert all(posterior.get(sensor, 0) >= n for sensor, n in anterior.items())
    assert tablas[0] != tablas[-1], "El conteo acumulado debe actualizarse"
    print(f"Conteo: {len(tablas)} tablas con datos, {sum(tablas[0].values())} → "
          f"{sum(tablas[-1].values())} alertas; último lote: {tablas[-1]}")


def comprobar_ventana(ruta):
    tablas = []
    inicios = set()
    cambios_media = set()
    medias_anteriores = {}
    for cuerpo in lotes(ruta):
        filas = re.findall(r"\|\{([\d :\-]+), ([\d :\-]+)\}\s*\|\s*(S-0[1-4])"
                           r"\s*\|\s*([\d.]+)\s*\|", cuerpo)
        if filas:
            tablas.append(filas)
        for inicio, fin, sensor, media in filas:
            desde, hasta = datetime.fromisoformat(inicio), datetime.fromisoformat(fin)
            assert (hasta - desde).total_seconds() == 30
            assert desde.second % 10 == 0
            assert 30 < float(media) <= 38
            inicios.add(desde)
            clave = (desde, sensor)
            if clave in medias_anteriores and medias_anteriores[clave] != media:
                cambios_media.add(clave)
            medias_anteriores[clave] = media
    assert len(tablas) >= 3 and len(inicios) >= 3, "Se necesitan tres lotes no vacíos y varias ventanas"
    assert cambios_media, "Se esperaba una media actualizada para un mismo sensor y ventana"
    print(f"Ventanas: {len(tablas)} lotes con datos, {len(inicios)} inicios en múltiplos de 10 s, "
          f"duración de 30 s; {len(cambios_media)} pares ventana/sensor actualizaron su media")


if __name__ == "__main__":
    comprobar_conteo(sys.argv[1])
    comprobar_ventana(sys.argv[2])
