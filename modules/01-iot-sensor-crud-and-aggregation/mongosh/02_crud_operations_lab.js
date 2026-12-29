// =============================================================================
// Module 01 - Step 2: 10 Intermediate NoSQL Document CRUD Operations
// Runtime:  mongosh (MongoDB 7.0+)
// Author:   @Blkphxenix
// =============================================================================

const dbRef = db.getSiblingDB("telemetry_pilot");
const col = dbRef.sensores_datos;

// 01. CREATE (insertOne): Add humidity sensor reading in Barcelona (valor: 65)
const op01 = col.insertOne({
  sensor_id: "S401",
  tipo: "Humedad",
  valor: 65.0,
  unidad: "%",
  estado: "activo",
  ubicacion: {
    ciudad: "Barcelona",
    coordenadas: [41.3874, 2.1686]
  },
  timestamp: new Date("2026-03-15T10:30:00Z"),
  tags: ["interno", "almacen"]
});

// 02. READ (find + $gt): Temperature readings strictly above 30 C
const op02HighTempCount = col.countDocuments({
  tipo: "Temperatura",
  valor: { $gt: 30 }
});

// 03. UPDATE (updateMany + $set): Normalize unit of all Pressure sensors to "hPa"
const op03 = col.updateMany(
  { tipo: "Presion" },
  { $set: { unidad: "hPa" } }
);

// 04. DELETE (deleteMany): Purge decommissioned sensor S999 or retired units
const op04 = col.deleteMany({
  $or: [{ sensor_id: "S999" }, { estado: "decommissioned" }]
});

// 05. CREATE (insertOne nested subdocuments): Sensor with >= 3 registros_historicos
const op05 = col.insertOne({
  sensor_id: "S402",
  tipo: "Temperatura",
  valor: 31.8,
  unidad: "C",
  estado: "activo",
  ubicacion: {
    ciudad: "Madrid",
    coordenadas: [40.4168, -3.7038]
  },
  timestamp: new Date("2026-03-15T12:00:00Z"),
  tags: ["interno", "laboratorio"],
  registros_historicos: [
    { valor: 29.4, timestamp: new Date("2026-03-15T09:00:00Z") },
    { valor: 30.6, timestamp: new Date("2026-03-15T10:00:00Z") },
    { valor: 31.8, timestamp: new Date("2026-03-15T11:00:00Z") }
  ]
});

// 06. READ (find multikey array): Documents tagged with "laboratorio"
const op06LabCount = col.countDocuments({
  tags: "laboratorio"
});

// 07. UPDATE (updateOne + $addToSet): Tag a specific document by _id as "calibrado"
const targetDoc = col.findOne({ sensor_id: "S402" });
const op07 = targetDoc
  ? col.updateOne({ _id: targetDoc._id }, { $addToSet: { tags: "calibrado" } })
  : { matchedCount: 0, modifiedCount: 0 };

// 08. UPDATE / FIELD REMOVAL ($unset): Strip coordinates from Lisboa sensors
const op08 = col.updateMany(
  { "ubicacion.ciudad": "Lisboa" },
  { $unset: { "ubicacion.coordenadas": "" } }
);

// 09. READ ($exists + $ne: null): Documents with an explicitly defined, non-null unit
const op09ValidUnitCount = col.countDocuments({
  unidad: { $exists: true, $ne: null }
});

// 10. UPDATE (updateMany + $inc): Apply +5 lx offset to all Luminosidad sensors
const op10 = col.updateMany(
  { tipo: "Luminosidad" },
  { $inc: { valor: 5 } }
);

printjson({
  op01_inserted_id: op01.insertedId,
  op02_high_temp_docs: op02HighTempCount,
  op03_pressure_units_normalized: op03.modifiedCount,
  op04_decommissioned_deleted: op04.deletedCount,
  op05_nested_history_inserted_id: op05.insertedId,
  op06_lab_tagged_docs: op06LabCount,
  op07_calibrated_tag_added: op07.modifiedCount,
  op08_lisboa_coords_redacted: op08.modifiedCount,
  op09_defined_non_null_unit_docs: op09ValidUnitCount,
  op10_luminosity_incremented: op10.modifiedCount
});
