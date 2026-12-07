const c = db.getSiblingDB("kafka_academico").alertas_temperatura;
print("kafka_academico.alertas_temperatura");
print("Total de documentos:", c.countDocuments({}));
print("Temperatura > 30 °C:", c.countDocuments({ temperatura: { $gt: 30 } }));
print("Temperatura <= 30 °C:", c.countDocuments({ temperatura: { $lte: 30 } }));
print("sensor_id | temperatura | timestamp (UTC)");
c.find({}, { _id: 0 }).sort({ timestamp: -1 }).limit(10).forEach(d =>
  print([d.sensor_id, d.temperatura, d.timestamp].join(" | "))
);
