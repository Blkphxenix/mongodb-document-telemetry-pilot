# MongoDB Document Schema & Aggregation Pipeline Pilot

![MongoDB](https://img.shields.io/badge/MongoDB-7.0%2B-47A248?style=flat&logo=mongodb&logoColor=white)
![Status](https://img.shields.io/badge/status-Pilot%20%2F%20In%20Progress-181717?style=flat)
![License](https://img.shields.io/badge/license-MIT-E60012?style=flat)

Pilot repository by **Julián E. De La Cruz (`@Blkphxenix`)** for practicing semi-structured document modeling, `$jsonSchema` validation rules, compound ESR (Equality-Sort-Range) indexing, and multi-stage MongoDB Aggregation Pipelines (`$match`, `$unwind`, `$group`, `$facet`).

## Pilot Scope & Planned Modules

- [x] **Pilot 01 (`pipelines/01_iot_gateway_telemetry_pilot.js`)** — Collection `$jsonSchema` validator for nested IoT sensor payloads, ESR compound index, and `$match` → `$group` → `$project` anomaly rollup pipeline for `mongosh`.
- [ ] **Module 02** — E-commerce cart event funnel using `$facet` and `$lookup`.
- [ ] **Module 03** — Python `pymongo` to `Pandas` flattened ETL connector.

## Local Execution

```bash
mongosh "mongodb://localhost:27017/telemetry_pilot" pipelines/01_iot_gateway_telemetry_pilot.js
```
