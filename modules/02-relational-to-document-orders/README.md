# Module 02 — Relational-to-Document Orders Migration & Fulfillment SLA Analytics

> **Language:** **English** | [Español](./README.es.md)

Relational-to-NoSQL migration and analytical engineering module transferring **`1,615` anonymized retail cycling orders** (`BikeStores`) from **SQL Server (`FOR JSON PATH`)** into **MongoDB (`facturas_ordenes`)** and querying them via **`PyMongo`** and **`mongosh`**.

---

## 1. Key Engineering Takeaways

1. **Why `FOR JSON PATH` Beats Flat CSV Import:** Across the `1,615` order headers, **`170` unshipped/rejected orders** lack a `shipped_date`. Exporting via T-SQL `FOR JSON PATH` naturally omits `NULL` attributes and preserves `Int32` numeric keys (`order_id`, `order_status`, `store_id`), preventing schema-coercion failures in `mongoimport` / MongoDB Compass while embedding multi-line `items` subdocuments to eliminate 3-table relational `JOIN`s.
2. **Strict BSON Type Fidelity in `PyMongo`:** Querying `{ "order_status": 3 }` matches all **`45` rejected orders (`2.79%`)**, whereas `{ "order_status": "3" }` returns **`0` documents** because BSON distinguishes integer types from UTF-8 strings.
3. **Store SLA & Scoped Partition Cleanup:** `31.70%` (`458 / 1,445`) of shipped orders exceed `required_date` (peaking at **`36.62%`** in `Store 01`, vs **`26.06%`** in `Store 03`). Scoped archival testing via `delete_many({"store_id": 1})` isolates **`348` Store 01 documents**, leaving **`1,267`** active multi-store orders.

---

## 2. Reconciled Store & Status KPIs (`1,615` Orders · `$6.43M` Net Value)

| Store | Total Orders | Completed (`4`) | Rejected (`3`) | Late Shipments (`> required_date`) | Late SLA Breach | Net Order Value (USD) |
| :--- | :-: | :-: | :-: | :-: | :-: | --: |
| **Store 01 · West Coast Bikes** | `348` | `284` | `12` (`3.45%`) | `104 / 284` | **`36.62%`** | `$1,349,016.97` |
| **Store 02 · Metro Flagship** | `1,093` | `1,019` | `14` (`1.28%`) | `317 / 1,019` | **`31.11%`** | `$4,291,515.20` |
| **Store 03 · Regional Hub** | `174` | `142` | `19` (`10.92%`) | `37 / 142` | **`26.06%`** | `$789,819.65` |
| **Portfolio Total** | **`1,615`** | **`1,445`** | **`45` (`2.79%`)** | **`458 / 1,445`** | **`31.70%`** | **`$6,430,351.82`** |

---

## 3. Diagnostic Output

![Module 02 Orders Fulfillment SLA and Revenue](./plots/02_orders_fulfillment_sla_and_revenue.png)

---

## 4. Artifacts & Execution

- [`sql/01_export_orders_for_json.sql`](./sql/01_export_orders_for_json.sql) — T-SQL `FOR JSON PATH` queries (flat header vs embedded `items` array).
- [`mongosh/01_orders_indexes_and_funnel_pipeline.js`](./mongosh/01_orders_indexes_and_funnel_pipeline.js) — Compound indexes + `$facet` / `$unwind` aggregation pipeline.
- [`pymongo_orders_pipeline.py`](./pymongo_orders_pipeline.py) — `PyMongo` migration, BSON typed query checks, partition cleanup audit, and KPI exporter.
- [`data/bikestore_orders.json`](./data/bikestore_orders.json) — `1,615` anonymized order documents with embedded line items.

```bash
python modules/02-relational-to-document-orders/pymongo_orders_pipeline.py
mongosh "mongodb://localhost:27017/bikestore_nosql" modules/02-relational-to-document-orders/mongosh/01_orders_indexes_and_funnel_pipeline.js
```
