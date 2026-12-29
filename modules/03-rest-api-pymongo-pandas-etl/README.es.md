# Módulo 03 — Conector ETL de REST API hacia `PyMongo` y Aplanamiento en `Pandas`

> **Idioma:** [English](./README.md) | **Español**

Pipeline ETL modular en Python que consume respuestas JSON anidadas desde una API REST (`PokéAPI v2`), normaliza unidades físicas y subdocumentos hacia **`MongoDB` (`api_testing.pokemon`)** mediante **`PyMongo`**, y aplana estructuras jerárquicas BSON/JSON en **`DataFrames` de `Pandas`** listos para analítica (`pd.json_normalize` + desanidado de arreglos Multikey).

---

## 1. Etapas del Pipeline y Controles de Ingeniería

| Etapa | Implementación | Garantía de Calidad e Idempotencia |
| :--- | :--- | :--- |
| **1. Extracción (`requests`)** | Consulta `https://pokeapi.co/api/v2/pokemon/{id}` (`--live-api`) con timeout explícito de `4s` y respaldo local determinista de `36` especies (`data/pokeapi_raw_cache.json`). | Ejecución reproducible sin fallos de red en entornos offline o CI, permitiendo actualización HTTP en vivo. |
| **2. Transformación Documental** | Convierte decímetros → metros (`altura_m = height / 10`) y hectogramos → kilogramos (`peso_kg = weight / 10`), estructura `tipos[]`, `habilidades[]` y calcula `base_stats.base_stat_total`. | Reconciliación exacta sobre `#25 Pikachu` (`0.4 m`, `6.0 kg`, `["electric"]`). |
| **3. Carga Idempotente (`PyMongo`)** | Conexión segura con `serverSelectionTimeoutMS=2000`, índice único `ux_id_poke` sobre `id_poke` + índice Multikey `ix_multikey_tipos`, y carga vía `update_one(..., upsert=True)`. | La reejecución de payloads duplicados mantiene la colección en exactamente **`36` documentos únicos**. |
| **4. Aplanamiento (`Pandas`)** | `pd.json_normalize(docs, sep="_")` aplana `base_stats.*` en una tabla limpia de **`36 × 18`** (`pokemon_flattened_catalog.csv`), mientras `.explode("tipos")` replica `$unwind: "$tipos"` (`type_combat_benchmarks.csv`). | **`61.11%`** (`22 / 36`) de especies con doble tipo; `Psychic` e `Ice` lideran con **`557.5` BST medio** (`n ≥ 2`). |

---

## 2. Diagnóstico Visual

![Diagnóstico Módulo 03 REST API a PyMongo y Pandas](./plots/03_api_etl_type_stat_distributions.png)

---

## 3. Artefactos y Ejecución

- [`api_to_mongodb_etl.py`](./api_to_mongodb_etl.py) — Conector completo Extracción → Normalización → Upsert `PyMongo` → Aplanamiento `Pandas`.
- [`mongosh/01_pokemon_unwind_type_benchmarks.js`](./mongosh/01_pokemon_unwind_type_benchmarks.js) — Pipeline equivalente en `mongosh` con índice único y agregación `$unwind: "$tipos"`.
- [`data/pokeapi_raw_cache.json`](./data/pokeapi_raw_cache.json) — Caché determinista de respuestas REST JSON (`36` especies).
- [`output/pokemon_flattened_catalog.csv`](./output/pokemon_flattened_catalog.csv) y [`output/type_combat_benchmarks.csv`](./output/type_combat_benchmarks.csv).

```bash
# Ejecución reproducible por defecto (caché JSON + PyMongo automático o motor offline)
python modules/03-rest-api-pymongo-pandas-etl/api_to_mongodb_etl.py

# Extracción HTTP en vivo desde PokéAPI v2
python modules/03-rest-api-pymongo-pandas-etl/api_to_mongodb_etl.py --live-api

# Agregación equivalente directa en mongosh
mongosh "mongodb://localhost:27017/api_testing" modules/03-rest-api-pymongo-pandas-etl/mongosh/01_pokemon_unwind_type_benchmarks.js
```
