import unittest
from datetime import datetime, timezone

from actividad_01.consumidor_iot import enriquecer
from actividad_02.filtro_alertas import es_critica
from actividad_02.productor_sensor import lectura_con_timestamp
from comun import SENSORES, lectura, utc_ahora


class MensajesTest(unittest.TestCase):
    def test_formato_iot_y_rango(self):
        for _ in range(100):
            mensaje = lectura()
            self.assertEqual(set(mensaje), {"sensor_id", "temperatura"})
            self.assertIn(mensaje["sensor_id"], SENSORES)
            self.assertIsInstance(mensaje["temperatura"], float)
            self.assertTrue(15 <= mensaje["temperatura"] <= 38)

    def test_formato_bruto_y_timestamp(self):
        for _ in range(100):
            mensaje = lectura_con_timestamp()
            self.assertEqual(set(mensaje), {"sensor_id", "temperatura", "timestamp"})
            self.assertIn(mensaje["sensor_id"], SENSORES)
            self.assertIsInstance(mensaje["temperatura"], float)
            self.assertTrue(15 <= mensaje["temperatura"] <= 38)
            self.assertEqual(datetime.fromisoformat(mensaje["timestamp"]).tzinfo, timezone.utc)

    def test_enriquecimiento_de_cuatro_sensores(self):
        esperado = {
            "S-01": ("Invernadero Norte", "Ana"),
            "S-02": ("Invernadero Sur", "Pedro"),
            "S-03": ("Almacén Semillas", "Laura"),
            "S-04": ("Zona de Cuarentena", "Marc"),
        }
        for sensor, metadatos in esperado.items():
            inicio = utc_ahora()
            documento = enriquecer({"sensor_id": sensor, "temperatura": 25.5})
            self.assertEqual(set(documento), {
                "sensor_id", "temperatura", "ubicacion", "responsable", "timestamp",
            })
            self.assertEqual(documento["sensor_id"], sensor)
            self.assertEqual(documento["temperatura"], 25.5)
            self.assertEqual((documento["ubicacion"], documento["responsable"]), metadatos)
            self.assertTrue(inicio <= documento["timestamp"] <= utc_ahora())

    def test_umbral_estricto(self):
        self.assertEqual([es_critica(t) for t in (29.9, 30.0, 30.1)], [False, False, True])


if __name__ == "__main__":
    unittest.main()
