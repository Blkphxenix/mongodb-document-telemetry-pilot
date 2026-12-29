# Laboratorio de Modelado Documental, CRUD y ETL Analítico en MongoDB

> **Idioma:** [English](./README.md) | **Español**

![MongoDB](https://img.shields.io/badge/MongoDB-7.0%2B%20%7C%20mongosh-47A248?style=flat&logo=mongodb&logoColor=white)
![Python](https://img.shields.io/badge/Python-PyMongo%20%7C%20Pandas-3776AB?style=flat&logo=python&logoColor=white)
![SQL a NoSQL](https://img.shields.io/badge/Migraci%C3%B3n-T--SQL%20FOR%20JSON%20%E2%86%92%20BSON-336791?style=flat)
![Tests](https://img.shields.io/badge/tests-unittest%20passing-2EA043?style=flat)
![License](https://img.shields.io/badge/license-MIT-E60012?style=flat)

Repositorio práctico de **modelado de documentos en MongoDB, validación con `$jsonSchema`, índices compuestos ESR (*Equality → Sort → Range*), pipelines de agregación multi-etapa, migración relacional a NoSQL (`FOR JSON`) y conectores ETL `PyMongo` → `Pandas`**, desarrollado por **`@Blkphxenix`**.

Cada módulo combina scripts nativos para **`mongosh` (JavaScript)** con un ejecutor reproducible en **Python (`PyMongo` + `Pandas`)** que se conecta automáticamente a una instancia activa de `mongod` cuando está disponible, o utiliza un motor documental determinista offline para que todas las auditorías CSV/JSON y gráficos a `200 DPI` puedan verificarse de inmediato.

---

## 1. Módulos Completados

| # | Módulo | Enfoque Técnico | Artefactos | Resultado Reconciliado |
| :-: | :--- | :--- | :--- | :--- |
| **01** | **[Validación Documental IoT, Laboratorio CRUD y Agregación](./modules/01-iot-sensor-crud-and-aggregation/README.es.md)** | `$jsonSchema` · `Índices ESR y Multikey` · `10 Ops CRUD` · `$facet` | `3 scripts mongosh` · `Driver Python` · `JSON 140 docs` · `CSV/JSON` | Validación de `140 → 137` documentos IoT en `5` ciudades: normalización de `22` sensores `"mbar"` a `"hPa"`, redacción geográfica con `$unset` en `27` sensores de `Lisboa`, calibración `$inc` (`+5 lx`, media `511.87 → 516.87 lx`) y detección de `11` anomalías térmicas (`> 30 °C`). |
| **02** | **[Migración Relacional a Documental de Órdenes y SLA](./modules/02-relational-to-document-orders/README.es.md)** | `T-SQL FOR JSON` · `items[] anidados` · `Tipado BSON` · `$unwind` | `T-SQL .sql` · `mongosh .js` · `Pipeline PyMongo` · `JSON 1,615 órdenes` | Migración de `1,615` órdenes anonimizadas (`$6.43M` USD netos y `170` pedidos sin fecha de envío omitidos limpiamente en JSON): verificación de tipado entero BSON (`45` rechazadas con `int(3)` vs `0` con `"3"`), `31.70%` de envíos tardíos (`36.62%` en `Store 01`) y depuración particionada de `348` docs. |
| **03** | **[Conector ETL de REST API hacia `PyMongo` y `Pandas`](./modules/03-rest-api-pymongo-pandas-etl/README.es.md)** | `Extracción HTTP` · `Upsert Único` · `pd.json_normalize` · `.explode()` | `ETL Python` · `mongosh .js` · `Caché JSON 36 especies` · `2 CSVs` | Extracción de `36` respuestas REST JSON anidadas, conversión métrica (`#25 Pikachu`: `0.4 m`, `6.0 kg`), carga idempotente con índice único `ux_id_poke` (`36` docs únicos tras reejecución) y aplanamiento de `base_stats.*` en un catálogo `Pandas` de `36 × 18` (`61.11%` doble tipo). |
| **00** | **[Piloto Base de Telemetría de Gateways IoT](./pipelines/01_iot_gateway_telemetry_pilot.js)** | `Starter mongosh` · `$jsonSchema` · `Índice ESR` | `1 script mongosh .js` | Script compacto de referencia en `mongosh` para validación de `sensor_events`, índice compuesto ESR y pipeline `$match → $group → $project` de tasa crítica por sede. |

---

## 2. Galería de Diagnósticos Visuales

### Módulo 01 — Anomalías Térmicas IoT e Impacto de las 10 Operaciones CRUD
![Diagnóstico Módulo 01 Telemetría IoT](./modules/01-iot-sensor-crud-and-aggregation/plots/01_iot_sensor_anomalies_and_calibration.png)

### Módulo 02 — Brechas de SLA en Envíos e Ingresos Netos por Categoría (`$unwind`)
![Diagnóstico Módulo 02 Órdenes y SLA](./modules/02-relational-to-document-orders/plots/02_orders_fulfillment_sla_and_revenue.png)

### Módulo 03 — Analítica Aplanada REST API → `PyMongo` → `Pandas`
![Diagnóstico Módulo 03 REST API a PyMongo y Pandas](./modules/03-rest-api-pymongo-pandas-etl/plots/03_api_etl_type_stat_distributions.png)

---

## 3. Inicio Rápido y Verificación

```bash
# 1. Instalar dependencias de Python
pip install -r requirements.txt

# 2. Reproducir los 3 módulos (usa PyMongo en vivo si mongod escucha en :27017, o motor offline determinista)
python modules/01-iot-sensor-crud-and-aggregation/run_iot_telemetry_lab.py
python modules/02-relational-to-document-orders/pymongo_orders_pipeline.py
python modules/03-rest-api-pymongo-pandas-etl/api_to_mongodb_etl.py

# 3. Ejecutar suite automatizada de pruebas unitarias e higiene de privacidad
python -m unittest discover -s tests -v
```

### Ejecución Directa en `mongosh` (MongoDB 7.0+)

```bash
mongosh "mongodb://localhost:27017/telemetry_pilot" pipelines/01_iot_gateway_telemetry_pilot.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/01_schema_and_esr_indexes.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/02_crud_operations_lab.js
mongosh "mongodb://localhost:27017/telemetry_pilot" modules/01-iot-sensor-crud-and-aggregation/mongosh/03_telemetry_aggregation_pipeline.js
mongosh "mongodb://localhost:27017/bikestore_nosql" modules/02-relational-to-document-orders/mongosh/01_orders_indexes_and_funnel_pipeline.js
mongosh "mongodb://localhost:27017/api_testing" modules/03-rest-api-pymongo-pandas-etl/mongosh/01_pokemon_unwind_type_benchmarks.js
```

---

## 4. Estructura del Repositorio

```text
mongodb-document-telemetry-pilot/
├── modules/
│   ├── 01-iot-sensor-crud-and-aggregation/     # $jsonSchema, índices ESR/Multikey, 10 ops CRUD y $facet
│   ├── 02-relational-to-document-orders/       # T-SQL FOR JSON -> 1,615 órdenes BikeStore, BSON y SLA
│   └── 03-rest-api-pymongo-pandas-etl/         # REST API -> Upsert único PyMongo -> Aplanamiento Pandas
├── pipelines/
│   └── 01_iot_gateway_telemetry_pilot.js       # Script base independiente de telemetría en mongosh
├── tests/
│   └── test_mongodb_modules.py                 # Suite automatizada de reconciliación KPI y privacidad
├── README.md                                   # Documentación en inglés
├── README.es.md                                # Documentación en español
├── requirements.txt
└── LICENSE
```

---

## Licencia

Distribuido bajo la licencia [MIT](./LICENSE).
