# MongoDB Document Modeling, CRUD & Analytical ETL Lab

> **Language:** **English** | [Español](./README.es.md)

![MongoDB](https://img.shields.io/badge/MongoDB-7.0%2B%20%7C%20mongosh-47A248?style=flat&logo=mongodb&logoColor=white)
![Python](https://img.shields.io/badge/Python-PyMongo%20%7C%20Pandas-3776AB?style=flat&logo=python&logoColor=white)
![SQL to NoSQL](https://img.shields.io/badge/Migration-T--SQL%20FOR%20JSON%20%E2%86%92%20BSON-336791?style=flat)
![Tests](https://img.shields.io/badge/tests-unittest%20passing-2EA043?style=flat)
![License](https://img.shields.io/badge/license-MIT-E60012?style=flat)

Hands-on **MongoDB document modeling, `$jsonSchema` validation, compound ESR (*Equality → Sort → Range*) indexing, multi-stage Aggregation Pipelines, SQL-to-NoSQL JSON migration, and `PyMongo` → `Pandas` ETL** repository by **`@Blkphxenix`**.

Every module pairs native **`mongosh` (JavaScript)** scripts with a reproducible **Python (`PyMongo` + `Pandas`)** driver that connects automatically to a live `mongod` instance when available and falls back cleanly to a deterministic offline document engine so every CSV/JSON audit and `200 DPI` chart is verifiable out of the box.

---

## 1. Completed Modules

| # | Module | Core Focus | Artifacts | Reconciled Engineering Takeaway |
| :-: | :--- | :--- | :--- | :--- |
| **01** | **[IoT Sensor Document Validation, 10-Step CRUD & Aggregation](./modules/01-iot-sensor-crud-and-aggregation/README.md)** | `$jsonSchema` · `ESR & Multikey Indexes` · `10 CRUD Ops` · `$facet` | `3 mongosh .js` · `Python runner` · `140-doc JSON` · `CSV/JSON audit` | Validated `140 → 137` environmental IoT documents across `5` cities: normalized `22` legacy `"mbar"` sensors to `"hPa"`, geo-redacted `27` `Lisboa` payloads via `$unset`, applied `+5 lx` `$inc` calibration (`511.87 → 516.87 lx`), and isolated `11` thermal breaches (`> 30 °C`). |
| **02** | **[Relational-to-Document Orders Migration & SLA Analytics](./modules/02-relational-to-document-orders/README.md)** | `T-SQL FOR JSON` · `Embedded items[]` · `BSON Typing` · `$unwind` | `T-SQL .sql` · `mongosh .js` · `PyMongo pipeline` · `1,615-order JSON` | Migrated `1,615` anonymized retail orders (`$6.43M` net value, `170` null-shipped headers cleanly omitted in JSON): verified BSON integer typing (`45` rejected orders on `int(3)` vs `0` on `"3"`), `31.70%` late shipment SLA breach rate (`36.62%` in `Store 01`), and `348`-doc partition cleanup. |
| **03** | **[REST API to `PyMongo` & `Pandas` Flattened ETL](./modules/03-rest-api-pymongo-pandas-etl/README.md)** | `HTTP Extract` · `Unique Upsert` · `pd.json_normalize` · `.explode()` | `Python ETL` · `mongosh .js` · `36-species JSON cache` · `2 CSVs` | Extracted `36` nested REST JSON species payloads, normalized metric units (`#25 Pikachu`: `0.4 m`, `6.0 kg`), enforced idempotent `ux_id_poke` upserts (`36` unique docs after duplicate replay), and flattened `base_stats.*` into a `36 × 18` `Pandas` catalog (`61.11%` dual-type). |
| **00** | **[IoT Gateway Telemetry Starter Pilot](./pipelines/01_iot_gateway_telemetry_pilot.js)** | `mongosh Starter` · `$jsonSchema` · `ESR Index` | `1 standalone mongosh .js` | Compact single-file `mongosh` reference for `sensor_events` collection validation, compound ESR index creation, and `$match → $group → $project` critical alert rate rollup. |

---

## 2. Diagnostic Results Gallery

### Module 01 — IoT Sensor Thermal Anomalies & 10-Step Document CRUD Impact
![Module 01 IoT Telemetry Diagnostic](./modules/01-iot-sensor-crud-and-aggregation/plots/01_iot_sensor_anomalies_and_calibration.png)

### Module 02 — Relational-to-Document Order SLA Breaches & Unwound Category Revenue
![Module 02 Orders Fulfillment SLA and Revenue](./modules/02-relational-to-document-orders/plots/02_orders_fulfillment_sla_and_revenue.png)

### Module 03 — Flattened REST API → `PyMongo` → `Pandas` Analytics
![Module 03 API to PyMongo and Pandas ETL](./modules/03-rest-api-pymongo-pandas-etl/plots/03_api_etl_type_stat_distributions.png)

---

## 3. Quickstart & Verification

```bash
# 1. Install Python dependencies
pip install -r requirements.txt

# 2. Reproduce all 3 modules (uses live PyMongo if mongod is running on :27017, or deterministic offline engine)
python modules/01-iot-sensor-crud-and-aggregation/run_iot_telemetry_lab.py
python modules/02-relational-to-document-orders/pymongo_orders_pipeline.py
python modules/03-rest-api-pymongo-pandas-etl/api_to_mongodb_etl.py

# 3. Run automated unit & privacy-hygiene test suite
python -m unittest discover -s tests -v
```

### Direct `mongosh` Execution (MongoDB 7.0+)

```bash
mongosh "mongodb://localhost:27017/telemetry_pilot" pipelines/01_iot_gateway_telemetry_pilot.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/01_schema_and_esr_indexes.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/02_crud_operations_lab.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/03_telemetry_aggregation_pipeline.js
mongosh "mongodb://localhost:27017/bikestore_nosql" modules/02-relational-to-document-orders/mongosh/01_orders_indexes_and_funnel_pipeline.js
mongosh "mongodb://localhost:27017/api_testing" modules/03-rest-api-pymongo-pandas-etl/mongosh/01_pokemon_unwind_type_benchmarks.js
```

---

## 4. Repository Layout

```text
mongodb-document-telemetry-pilot/
├── modules/
│   ├── 01-iot-sensor-crud-and-aggregation/     # $jsonSchema, ESR/Multikey indexes, 10 CRUD ops & $facet
│   ├── 02-relational-to-document-orders/       # T-SQL FOR JSON -> 1,615 BikeStore docs, BSON typing & SLA
│   └── 03-rest-api-pymongo-pandas-etl/         # REST API -> PyMongo unique upsert -> Pandas flattening
├── pipelines/
│   └── 01_iot_gateway_telemetry_pilot.js       # Standalone mongosh gateway telemetry starter script
├── tests/
│   └── test_mongodb_modules.py                 # Automated KPI reconciliation & privacy guard suite
├── README.md                                   # English documentation
├── README.es.md                                # Spanish documentation
├── requirements.txt
└── LICENSE
```

---

## License

Distributed under the [MIT](./LICENSE) License.
