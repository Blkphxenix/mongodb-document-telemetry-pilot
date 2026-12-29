# Module 01 — IoT Sensor Document Validation, 10-Step CRUD & Aggregation Pipeline

> **Language:** **English** | [Español](./README.es.md)

End-to-end MongoDB document engineering lab modeling environmental IoT sensor payloads (`sensores_datos`) across five European monitoring sites (`Madrid`, `Barcelona`, `Lisboa`, `Valencia`, `Porto`). Covers strict `$jsonSchema` validation, compound **ESR** (*Equality → Sort → Range*) and **Multikey** indexing, ten intermediate NoSQL CRUD mutations, and multi-stage `$facet` aggregation pipelines.

---

## 1. Architecture & Artifacts

| Artifact | Role |
| :--- | :--- |
| [`mongosh/01_schema_and_esr_indexes.js`](./mongosh/01_schema_and_esr_indexes.js) | Enforces `$jsonSchema` validation on nested `ubicacion` and `registros_historicos` arrays; builds compound ESR index (`ix_esr_tipo_ciudad_ts_valor`) and Multikey index (`ix_multikey_tags`). |
| [`mongosh/02_crud_operations_lab.js`](./mongosh/02_crud_operations_lab.js) | Executes 10 document CRUD operations (`insertOne`, `$gt`, `$set`, `deleteMany`, nested subdocument arrays, Multikey tag search, `$addToSet`, `$unset` geo-redaction, `$exists`/`$ne: null`, `$inc`). |
| [`mongosh/03_telemetry_aggregation_pipeline.js`](./mongosh/03_telemetry_aggregation_pipeline.js) | Multi-stage `$match` → `$addFields` → `$facet` rollup computing site-level statistics, thermal anomaly counts (`> 30 °C`), and `$unwind` tag/history metrics. |
| [`run_iot_telemetry_lab.py`](./run_iot_telemetry_lab.py) | Reproducible Python driver supporting live `PyMongo` execution (`--uri`) with automatic offline document-engine fallback, audit JSON/CSV export, and 200 DPI plotting. |
| [`data/sensores_seed.json`](./data/sensores_seed.json) | Deterministic 140-document synthetic telemetry fixture (seed `2026`). |

---

## 2. Reconciled CRUD & Aggregation Audit (`140` → `137` Documents)

| Step | MongoDB Operation | Filter / Payload Target | Reconciled Impact |
| :-: | :--- | :--- | :--- |
| **01** | `insertOne` | New `Humedad` reading in `Barcelona` (`valor: 65.0`) | `1` inserted (`S401`) |
| **02** | `find` (`$gt`) | `{ tipo: "Temperatura", valor: { $gt: 30 } }` | `11` thermal breach docs |
| **03** | `updateMany` (`$set`) | Normalize legacy `"mbar"` pressure sensors to `"hPa"` | `22` documents normalized |
| **04** | `deleteMany` (`$or`) | Purge retired `sensor_id: "S999"` and `decommissioned` units | `5` documents purged |
| **05** | `insertOne` (nested) | Sensor `S402` with `3` subdocuments in `registros_historicos` | `1` doc (`3` nested samples) |
| **06** | `find` (Multikey) | `{ tags: "laboratorio" }` | `34` lab-tagged documents |
| **07** | `updateOne` (`$addToSet`) | Idempotently append `"calibrado"` tag to `S402` | `1` document updated |
| **08** | `updateMany` (`$unset`) | Redact `ubicacion.coordenadas` across `Lisboa` sensors | `27` documents redacted (`0` coords left) |
| **09** | `find` (`$exists`, `$ne`) | `{ unidad: { $exists: true, $ne: null } }` | `134` calibrated documents |
| **10** | `updateMany` (`$inc`) | Apply `+5` lx offset across `"Luminosidad"` sensors | `33` sensors (`511.87` → `516.87` lx mean) |

---

## 3. Diagnostic Output

![Module 01 IoT Telemetry Diagnostic](./plots/01_iot_sensor_anomalies_and_calibration.png)

---

## 4. Execution

```bash
# Python driver (auto-connects via PyMongo if mongod is running, otherwise runs deterministic offline engine)
python modules/01-iot-sensor-crud-and-aggregation/run_iot_telemetry_lab.py

# Direct mongosh execution against a local or container MongoDB 7.0+ instance
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/01_schema_and_esr_indexes.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/02_crud_operations_lab.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/03_telemetry_aggregation_pipeline.js
```
