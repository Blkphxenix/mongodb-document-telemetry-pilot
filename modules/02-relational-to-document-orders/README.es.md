# Módulo 02 — Migración Relacional a Documental de Órdenes y Analítica de SLA

> **Idioma:** [English](./README.md) | **Español**

Módulo de migración SQL-a-NoSQL y analítica operativa que transforma **`1,615` órdenes comerciales anonimizadas** (`BikeStores`) exportadas desde **SQL Server (`FOR JSON PATH`)** hacia **MongoDB (`facturas_ordenes`)**, auditadas mediante **`PyMongo`** y **`mongosh`**.

---

## 1. Hallazgos Técnicos Clave

1. **Por qué `FOR JSON PATH` supera la importación CSV plana:** Entre las `1,615` órdenes existen **`170` pedidos pendientes, en proceso o rechazados** sin `shipped_date`. Exportar desde T-SQL con `FOR JSON PATH` omite de forma limpia los campos `NULL`, conserva enteros nativos (`Int32`) y permite incrustar el arreglo `items` dentro de cada documento para evitar `JOIN`s de tres tablas en lecturas operativas.
2. **Fidelidad de tipos BSON en `PyMongo`:** El filtro tipado `{ "order_status": 3 }` recupera las **`45` órdenes rechazadas (`2.79%`)**, mientras que `{ "order_status": "3" }` devuelve **`0` documentos** debido a la distinción estricta entre enteros BSON y cadenas.
3. **Incumplimiento de SLA y limpieza particionada:** El `31.70%` (`458 / 1,445`) de los envíos supera `required_date` (liderado por `Store 01` con **`36.62%`**, frente a **`26.06%`** en `Store 03`). La prueba aislada con `delete_many({"store_id": 1})` depura exactamente **`348` documentos**, dejando **`1,267`** órdenes activas.

---

## 2. KPIs Reconciliados por Tienda (`1,615` Órdenes · `$6.43M` USD Neto)

| Tienda | Total Órdenes | Completadas (`4`) | Rechazadas (`3`) | Envíos Tardíos (`> required_date`) | Brecha SLA Tardío | Valor Neto (USD) |
| :--- | :-: | :-: | :-: | :-: | :-: | --: |
| **Store 01 · West Coast Bikes** | `348` | `284` | `12` (`3.45%`) | `104 / 284` | **`36.62%`** | `$1,349,016.97` |
| **Store 02 · Metro Flagship** | `1,093` | `1,019` | `14` (`1.28%`) | `317 / 1,019` | **`31.11%`** | `$4,291,515.20` |
| **Store 03 · Regional Hub** | `174` | `142` | `19` (`10.92%`) | `37 / 142` | **`26.06%`** | `$789,819.65` |
| **Total Portafolio** | **`1,615`** | **`1,445`** | **`45` (`2.79%`)** | **`458 / 1,445`** | **`31.70%`** | **`$6,430,351.82`** |

---

## 3. Diagnóstico Visual

![Diagnóstico Módulo 02 Órdenes y SLA](./plots/02_orders_fulfillment_sla_and_revenue.png)

---

## 4. Artefactos y Ejecución

- [`sql/01_export_orders_for_json.sql`](./sql/01_export_orders_for_json.sql) — Consultas T-SQL `FOR JSON PATH` (encabezado plano vs documentos anidados con `items`).
- [`mongosh/01_orders_indexes_and_funnel_pipeline.js`](./mongosh/01_orders_indexes_and_funnel_pipeline.js) — Índices compuestos y pipeline de agregación `$facet` / `$unwind`.
- [`pymongo_orders_pipeline.py`](./pymongo_orders_pipeline.py) — Ingesta `PyMongo`, auditoría de filtros tipados BSON, prueba `delete_many` y exportación de KPIs.
- [`data/bikestore_orders.json`](./data/bikestore_orders.json) — `1,615` documentos de órdenes anonimizados con líneas de detalle anidadas.

```bash
python modules/02-relational-to-document-orders/pymongo_orders_pipeline.py
mongosh "mongodb://localhost:27017/bikestore_nosql" modules/02-relational-to-document-orders/mongosh/01_orders_indexes_and_funnel_pipeline.js
```
