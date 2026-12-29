# Module 03 — REST API to `PyMongo` & `Pandas` Flattened ETL Connector

> **Language:** **English** | [Español](./README.es.md)

Modular Python ETL pipeline extracting nested REST JSON payloads (`PokéAPI v2`), normalizing physical units and nested combat subdocuments into **`MongoDB` (`api_testing.pokemon`)** via **`PyMongo`**, and flattening hierarchical BSON structures into analysis-ready **`Pandas` DataFrames** (`pd.json_normalize` + Multikey array explosion).

---

## 1. Pipeline Stages & Engineering Controls

| Stage | Implementation | Data Quality / Idempotency Guarantee |
| :--- | :--- | :--- |
| **1. Extract (`requests`)** | Queries `https://pokeapi.co/api/v2/pokemon/{id}` (`--live-api`) with `4s` socket timeout and deterministic `36`-species local JSON cache fallback (`data/pokeapi_raw_cache.json`). | Zero external API flakiness in offline or CI runs while supporting live HTTP refreshes. |
| **2. Transform (Document Normalization)** | Converts raw API decimeters → meters (`altura_m = height / 10`) and hectograms → kilograms (`peso_kg = weight / 10`), structures `tipos[]`, `habilidades[]`, and computes nested `base_stats.base_stat_total`. | Canonical point verification on `#25 Pikachu` (`0.4 m`, `6.0 kg`, `["electric"]`). |
| **3. Load (`PyMongo` Upsert)** | Connects with `serverSelectionTimeoutMS=2000`, creates unique index `ux_id_poke` on `id_poke` + Multikey index `ix_multikey_tipos`, and executes `update_one({"id_poke": ...}, {"$set": ...}, upsert=True)`. | Duplicate payload replay leaves collection cardinality strictly at **`36` unique documents**. |
| **4. Flatten (`Pandas`)** | `pd.json_normalize(docs, sep="_")` flattens `base_stats.*` into a **`36 × 18`** tabular catalog (`pokemon_flattened_catalog.csv`), while `.explode("tipos")` mirrors MongoDB `$unwind: "$tipos"` (`type_combat_benchmarks.csv`). | **`61.11%`** (`22 / 36`) dual-type prevalence; `Psychic` & `Ice` tie at **`557.5` mean BST** (`n ≥ 2`). |

---

## 2. Diagnostic Output

![Module 03 API to PyMongo and Pandas ETL](./plots/03_api_etl_type_stat_distributions.png)

---

## 3. Artifacts & Execution

- [`api_to_mongodb_etl.py`](./api_to_mongodb_etl.py) — Full Extract → Normalize → `PyMongo` Upsert → `Pandas` Flattening pipeline.
- [`mongosh/01_pokemon_unwind_type_benchmarks.js`](./mongosh/01_pokemon_unwind_type_benchmarks.js) — Equivalent `mongosh` unique index + `$unwind: "$tipos"` aggregation benchmark.
- [`data/pokeapi_raw_cache.json`](./data/pokeapi_raw_cache.json) — Cached raw REST JSON payloads (`36` species).
- [`output/pokemon_flattened_catalog.csv`](./output/pokemon_flattened_catalog.csv) & [`output/type_combat_benchmarks.csv`](./output/type_combat_benchmarks.csv).

```bash
# Default reproducible run (uses cached REST payloads + auto PyMongo / offline engine)
python modules/03-rest-api-pymongo-pandas-etl/api_to_mongodb_etl.py

# Refresh directly from live PokéAPI v2 over HTTPS
python modules/03-rest-api-pymongo-pandas-etl/api_to_mongodb_etl.py --live-api

# Run matching aggregation directly in mongosh
mongosh "mongodb://localhost:27017/api_testing" modules/03-rest-api-pymongo-pandas-etl/mongosh/01_pokemon_unwind_type_benchmarks.js
```
