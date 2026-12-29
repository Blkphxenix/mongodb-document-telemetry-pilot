// =============================================================================
// Module 01 - Step 1: Collection $jsonSchema Validation & ESR Compound Indexes
// Runtime:  mongosh (MongoDB 7.0+)
// Author:   @Blkphxenix
// =============================================================================

const dbRef = db.getSiblingDB("telemetry_pilot");

const sensorSchemaValidator = {
  $jsonSchema: {
    bsonType: "object",
    required: ["sensor_id", "tipo", "valor", "ubicacion", "timestamp", "tags"],
    properties: {
      sensor_id: {
        bsonType: "string",
        pattern: "^S[0-9]{3,4}$",
        description: "Alphanumeric sensor identifier (e.g., S101)"
      },
      tipo: {
        bsonType: "string",
        enum: ["Temperatura", "Humedad", "Presion", "Luminosidad"],
        description: "Supported telemetry measurement family"
      },
      valor: {
        bsonType: ["double", "int", "long"],
        description: "Numeric sensor reading"
      },
      unidad: {
        bsonType: ["string", "null"],
        description: "Measurement unit (C, %, hPa, mbar, lx) or null when uncalibrated"
      },
      estado: {
        bsonType: "string",
        enum: ["activo", "mantenimiento", "decommissioned"]
      },
      ubicacion: {
        bsonType: "object",
        required: ["ciudad"],
        properties: {
          ciudad: { bsonType: "string" },
          coordenadas: {
            bsonType: "array",
            minItems: 2,
            maxItems: 2,
            items: { bsonType: ["double", "int"] }
          }
        }
      },
      timestamp: {
        bsonType: ["date", "string"]
      },
      tags: {
        bsonType: "array",
        items: { bsonType: "string" }
      },
      registros_historicos: {
        bsonType: "array",
        items: {
          bsonType: "object",
          required: ["valor", "timestamp"],
          properties: {
            valor: { bsonType: ["double", "int"] },
            timestamp: { bsonType: ["date", "string"] }
          }
        }
      }
    }
  }
};

if (!dbRef.getCollectionNames().includes("sensores_datos")) {
  dbRef.createCollection("sensores_datos", { validator: sensorSchemaValidator });
} else {
  dbRef.runCommand({
    collMod: "sensores_datos",
    validator: sensorSchemaValidator,
    validationLevel: "strict"
  });
}

// ESR (Equality -> Sort -> Range) compound index for operational queries
dbRef.sensores_datos.createIndex(
  { tipo: 1, "ubicacion.ciudad": 1, timestamp: -1, valor: 1 },
  { name: "ix_esr_tipo_ciudad_ts_valor" }
);

// Multikey index on tags array for environment filtering
dbRef.sensores_datos.createIndex(
  { tags: 1 },
  { name: "ix_multikey_tags" }
);

print("Configured $jsonSchema validator and ESR/Multikey indexes on telemetry_pilot.sensores_datos");
