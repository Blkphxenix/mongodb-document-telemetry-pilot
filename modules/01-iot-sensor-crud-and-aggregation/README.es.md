# Módulo 01 — Validación Documental IoT, Laboratorio CRUD de 10 Operaciones y Agregación

> **Idioma:** [English](./README.md) | **Español**

Laboratorio integral de ingeniería documental en MongoDB para telemetría ambiental IoT (`sensores_datos`) en cinco sedes de monitoreo (`Madrid`, `Barcelona`, `Lisboa`, `Valencia`, `Porto`). Implementa validación estricta con `$jsonSchema`, índices compuestos **ESR** (*Equality → Sort → Range*) e índices **Multikey**, diez operaciones CRUD intermedias en formato JSON/BSON y pipelines de agregación multi-etapa con `$facet`.

---

## 1. Arquitectura y Artefactos

| Artefacto | Función |
| :--- | :--- |
| [`mongosh/01_schema_and_esr_indexes.js`](./mongosh/01_schema_and_esr_indexes.js) | Define el validador `$jsonSchema` sobre subdocumentos (`ubicacion`) y arreglos anidados (`registros_historicos`); crea el índice compuesto ESR (`ix_esr_tipo_ciudad_ts_valor`) y el índice Multikey (`ix_multikey_tags`). |
| [`mongosh/02_crud_operations_lab.js`](./mongosh/02_crud_operations_lab.js) | Ejecuta 10 operaciones CRUD documentales (`insertOne`, `$gt`, `$set`, `deleteMany`, arreglos de subdocumentos, consulta Multikey por etiquetas, `$addToSet`, redacción geográfica con `$unset`, `$exists`/`$ne: null` e `$inc`). |
| [`mongosh/03_telemetry_aggregation_pipeline.js`](./mongosh/03_telemetry_aggregation_pipeline.js) | Pipeline `$match` → `$addFields` → `$facet` que resume métricas por sede/familia, anomalías térmicas (`> 30 °C`) y desanidado `$unwind` de etiquetas e historial. |
| [`run_iot_telemetry_lab.py`](./run_iot_telemetry_lab.py) | Ejecutor reproducible en Python compatible con `PyMongo` en vivo (`--uri`) y motor documental determinista offline, exportando auditorías CSV/JSON y gráfico a 200 DPI. |
| [`data/sensores_seed.json`](./data/sensores_seed.json) | Conjunto sintético determinista de 140 documentos de sensores (semilla `2026`). |

---

## 2. Auditoría Reconciliada de Operaciones CRUD (`140` → `137` Documentos)

| Paso | Operación MongoDB | Filtro / Objetivo Documental | Impacto Verificado |
| :-: | :--- | :--- | :--- |
| **01** | `insertOne` | Nueva lectura de `Humedad` en `Barcelona` (`valor: 65.0`) | `1` insertado (`S401`) |
| **02** | `find` (`$gt`) | `{ tipo: "Temperatura", valor: { $gt: 30 } }` | `11` alertas térmicas |
| **03** | `updateMany` (`$set`) | Estandarizar sensores de `Presion` heredados (`"mbar"`) a `"hPa"` | `22` documentos normalizados |
| **04** | `deleteMany` (`$or`) | Depurar unidades retiradas `sensor_id: "S999"` y `decommissioned` | `5` documentos eliminados |
| **05** | `insertOne` (anidado) | Sensor `S402` con `3` subdocumentos en `registros_historicos` | `1` doc (`3` muestras históricas) |
| **06** | `find` (Multikey) | `{ tags: "laboratorio" }` | `34` documentos etiquetados |
| **07** | `updateOne` (`$addToSet`) | Añadir etiqueta `"calibrado"` de forma idempotente a `S402` | `1` documento actualizado |
| **08** | `updateMany` (`$unset`) | Eliminar `ubicacion.coordenadas` en sensores de `Lisboa` | `27` documentos redactados (`0` coords restantes) |
| **09** | `find` (`$exists`, `$ne`) | `{ unidad: { $exists: true, $ne: null } }` | `134` documentos con unidad válida |
| **10** | `updateMany` (`$inc`) | Incrementar `+5` lx de calibración en sensores de `"Luminosidad"` | `33` sensores (media `511.87` → `516.87` lx) |

---

## 3. Diagnóstico Visual

![Diagnóstico Módulo 01 Telemetría IoT](./plots/01_iot_sensor_anomalies_and_calibration.png)

---

## 4. Ejecución

```bash
# Ejecutor en Python (usa PyMongo si mongod está activo, o motor documental offline determinista)
python modules/01-iot-sensor-crud-and-aggregation/run_iot_telemetry_lab.py

# Ejecución directa con mongosh en MongoDB 7.0+
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/01_schema_and_esr_indexes.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/02_crud_operations_lab.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/03_telemetry_aggregation_pipeline.js
```
