const c = db.getSiblingDB("kafka_academico").telemetria_enriquecida;
print("kafka_academico.telemetria_enriquecida");
print("Total de documentos:", c.countDocuments({}));
print("Muestra de 10 documentos (timestamp UTC)");
print("sensor_id | temperatura | ubicacion | responsable | timestamp");
c.find({}, { _id: 0 }).sort({ timestamp: -1 }).limit(10).forEach(d =>
  print([d.sensor_id, d.temperatura, d.ubicacion, d.responsable, d.timestamp.toISOString()].join(" | "))
);
