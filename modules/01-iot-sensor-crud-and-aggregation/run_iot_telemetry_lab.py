"""
Module 01: IoT Sensor Document Validation, 10-Step CRUD & Aggregation Pipeline.

Supports live MongoDB execution via PyMongo (--uri / MONGODB_URI) and falls back
automatically to a deterministic in-memory document engine so every schema check,
CRUD mutation, CSV/JSON audit artifact, and 200 DPI chart can be reproduced offline.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import random
import re
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

MODULE_DIR = Path(__file__).resolve().parent
DATA_DIR = MODULE_DIR / "data"
OUTPUT_DIR = MODULE_DIR / "output"
PLOTS_DIR = MODULE_DIR / "plots"

CITIES: dict[str, list[float]] = {
    "Madrid": [40.4168, -3.7038],
    "Barcelona": [41.3874, 2.1686],
    "Lisboa": [38.7223, -9.1393],
    "Valencia": [39.4699, -0.3763],
    "Porto": [41.1579, -8.6291],
}

SENSOR_FAMILIES = ("Temperatura", "Humedad", "Presion", "Luminosidad")
SENSOR_ID_RE = re.compile(r"^S[0-9]{3,4}$")


def validate_sensor_document(doc: dict[str, Any]) -> None:
    """Enforces the exact rules defined in 01_schema_and_esr_indexes.js ($jsonSchema)."""
    required = ("sensor_id", "tipo", "valor", "ubicacion", "timestamp", "tags")
    for key in required:
        if key not in doc:
            raise ValueError(f"Missing required field '{key}'")

    if not isinstance(doc["sensor_id"], str) or not SENSOR_ID_RE.match(doc["sensor_id"]):
        raise ValueError(f"Invalid sensor_id: {doc['sensor_id']!r}")
    if doc["tipo"] not in SENSOR_FAMILIES:
        raise ValueError(f"Unsupported sensor tipo: {doc['tipo']!r}")
    if not isinstance(doc["valor"], (int, float)) or isinstance(doc["valor"], bool):
        raise ValueError(f"Numeric valor required, got {type(doc['valor']).__name__}")
    if "unidad" in doc and doc["unidad"] is not None and not isinstance(doc["unidad"], str):
        raise ValueError("unidad must be string or null")
    if "estado" in doc and doc["estado"] not in ("activo", "mantenimiento", "decommissioned"):
        raise ValueError(f"Invalid estado: {doc['estado']!r}")

    ubic = doc["ubicacion"]
    if not isinstance(ubic, dict) or not isinstance(ubic.get("ciudad"), str):
        raise ValueError("ubicacion.ciudad (string) is required")
    if "coordenadas" in ubic:
        coords = ubic["coordenadas"]
        if (
            not isinstance(coords, list)
            or len(coords) != 2
            or not all(isinstance(c, (int, float)) for c in coords)
        ):
            raise ValueError("ubicacion.coordenadas must be a [lat, lon] numeric pair")

    if not isinstance(doc["tags"], list) or not all(isinstance(t, str) for t in doc["tags"]):
        raise ValueError("tags must be an array of strings")

    if "registros_historicos" in doc:
        hist = doc["registros_historicos"]
        if not isinstance(hist, list):
            raise ValueError("registros_historicos must be a list")
        for item in hist:
            if (
                not isinstance(item, dict)
                or "valor" not in item
                or "timestamp" not in item
                or not isinstance(item["valor"], (int, float))
            ):
                raise ValueError("Invalid subdocument in registros_historicos")


def generate_seed_documents(seed: int = 2026) -> list[dict[str, Any]]:
    """Builds a deterministic 140-document IoT telemetry seed fixture."""
    rng = random.Random(seed)
    docs: list[dict[str, Any]] = []
    city_names = list(CITIES.keys())
    env_tags = [["interno", "laboratorio"], ["externo", "azotea"], ["interno", "produccion"], ["interno", "almacen"]]

    for idx in range(1, 136):
        ciudad = city_names[(idx - 1) % len(city_names)]
        tipo = SENSOR_FAMILIES[(idx - 1) % len(SENSOR_FAMILIES)]
        base_coords = CITIES[ciudad]
        coords = [
            round(base_coords[0] + rng.uniform(-0.015, 0.015), 4),
            round(base_coords[1] + rng.uniform(-0.015, 0.015), 4),
        ]

        if tipo == "Temperatura":
            valor = round(rng.uniform(19.5, 36.8), 2)
            unidad: str | None = "C"
        elif tipo == "Humedad":
            valor = round(rng.uniform(35.0, 84.0), 2)
            unidad = "%"
        elif tipo == "Presion":
            valor = round(rng.uniform(998.0, 1026.0), 2)
            # Intentional legacy 'mbar' units to exercise CRUD Op 03 normalization to 'hPa'
            unidad = "mbar" if idx % 3 != 0 else "hPa"
        else:
            valor = round(rng.uniform(180.0, 740.0), 2)
            unidad = "lx"

        # Intentional missing/null units on 6 sensors to exercise CRUD Op 09
        if idx % 23 == 0:
            unidad = None

        day = 1 + (idx % 14)
        hour = 6 + (idx % 16)
        doc: dict[str, Any] = {
            "sensor_id": f"S{100 + idx:03d}",
            "tipo": tipo,
            "valor": valor,
            "unidad": unidad,
            "estado": "activo" if idx % 19 != 0 else "mantenimiento",
            "ubicacion": {
                "ciudad": ciudad,
                "coordenadas": coords,
            },
            "timestamp": f"2026-03-{day:02d}T{hour:02d}:00:00Z",
            "tags": list(env_tags[idx % len(env_tags)]),
        }

        if idx % 9 == 0:
            doc["registros_historicos"] = [
                {"valor": round(valor - 1.4, 2), "timestamp": f"2026-03-{day:02d}T{max(hour - 2, 0):02d}:00:00Z"},
                {"valor": round(valor - 0.6, 2), "timestamp": f"2026-03-{day:02d}T{max(hour - 1, 0):02d}:00:00Z"},
                {"valor": valor, "timestamp": f"2026-03-{day:02d}T{hour:02d}:00:00Z"},
            ]

        validate_sensor_document(doc)
        docs.append(doc)

    # Add 5 decommissioned / S999 documents to exercise CRUD Op 04 purge
    for d_idx in range(5):
        ciudad = city_names[d_idx % len(city_names)]
        retired_doc: dict[str, Any] = {
            "sensor_id": "S999" if d_idx < 3 else f"S98{d_idx}",
            "tipo": "Temperatura",
            "valor": round(24.0 + d_idx, 2),
            "unidad": "C",
            "estado": "activo" if d_idx < 3 else "decommissioned",
            "ubicacion": {"ciudad": ciudad, "coordenadas": list(CITIES[ciudad])},
            "timestamp": f"2026-03-01T0{d_idx}:00:00Z",
            "tags": ["legacy"],
        }
        validate_sensor_document(retired_doc)
        docs.append(retired_doc)

    return docs


def _run_pymongo_mode(uri: str, seed_docs: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any], str] | None:
    """Attempts execution against a live MongoDB server if pymongo + mongod are available."""
    try:
        from pymongo import ASCENDING, DESCENDING, MongoClient
    except ImportError:
        return None

    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=2000)
        client.server_info()
    except Exception:
        return None

    db = client["telemetry_pilot"]
    col = db["sensores_datos"]
    col.drop()
    col.create_index(
        [("tipo", ASCENDING), ("ubicacion.ciudad", ASCENDING), ("timestamp", DESCENDING), ("valor", ASCENDING)],
        name="ix_esr_tipo_ciudad_ts_valor",
    )
    col.create_index([("tags", ASCENDING)], name="ix_multikey_tags")
    col.insert_many(copy.deepcopy(seed_docs))

    pre_lum_mean = round(
        pd.DataFrame([d for d in seed_docs if d["tipo"] == "Luminosidad"])["valor"].mean(), 2
    )

    op01_doc = {
        "sensor_id": "S401",
        "tipo": "Humedad",
        "valor": 65.0,
        "unidad": "%",
        "estado": "activo",
        "ubicacion": {"ciudad": "Barcelona", "coordenadas": [41.3874, 2.1686]},
        "timestamp": "2026-03-15T10:30:00Z",
        "tags": ["interno", "almacen"],
    }
    validate_sensor_document(op01_doc)
    col.insert_one(copy.deepcopy(op01_doc))

    op02_count = col.count_documents({"tipo": "Temperatura", "valor": {"$gt": 30}})
    op03_res = col.update_many({"tipo": "Presion"}, {"$set": {"unidad": "hPa"}})
    op04_res = col.delete_many({"$or": [{"sensor_id": "S999"}, {"estado": "decommissioned"}]})

    op05_doc = {
        "sensor_id": "S402",
        "tipo": "Temperatura",
        "valor": 31.8,
        "unidad": "C",
        "estado": "activo",
        "ubicacion": {"ciudad": "Madrid", "coordenadas": [40.4168, -3.7038]},
        "timestamp": "2026-03-15T12:00:00Z",
        "tags": ["interno", "laboratorio"],
        "registros_historicos": [
            {"valor": 29.4, "timestamp": "2026-03-15T09:00:00Z"},
            {"valor": 30.6, "timestamp": "2026-03-15T10:00:00Z"},
            {"valor": 31.8, "timestamp": "2026-03-15T11:00:00Z"},
        ],
    }
    validate_sensor_document(op05_doc)
    op05_ins = col.insert_one(copy.deepcopy(op05_doc))

    op06_count = col.count_documents({"tags": "laboratorio"})
    op07_res = col.update_one({"_id": op05_ins.inserted_id}, {"$addToSet": {"tags": "calibrado"}})
    op08_res = col.update_many({"ubicacion.ciudad": "Lisboa"}, {"$unset": {"ubicacion.coordenadas": ""}})
    op09_count = col.count_documents({"unidad": {"$exists": True, "$ne": None}})
    op10_res = col.update_many({"tipo": "Luminosidad"}, {"$inc": {"valor": 5}})

    final_docs = list(col.find({}, {"_id": 0}))
    post_lum_mean = round(
        pd.DataFrame([d for d in final_docs if d["tipo"] == "Luminosidad"])["valor"].mean(), 2
    )

    audit = {
        "execution_engine": "pymongo_live",
        "initial_seed_documents": len(seed_docs),
        "final_collection_documents": len(final_docs),
        "op01_insert_barcelona_humidity": 1,
        "op02_find_temp_gt_30_count": op02_count,
        "op03_update_pressure_to_hpa_modified": op03_res.modified_count,
        "op04_delete_decommissioned_count": op04_res.deleted_count,
        "op05_insert_nested_history_subdocs": len(op05_doc["registros_historicos"]),
        "op06_find_tag_laboratorio_count": op06_count,
        "op07_addtoset_tag_calibrado_modified": op07_res.modified_count,
        "op08_unset_lisboa_coordinates_modified": op08_res.modified_count,
        "op09_find_defined_non_null_unit_count": op09_count,
        "op10_inc_luminosidad_plus_5_modified": op10_res.modified_count,
        "luminosidad_mean_before_inc": float(pre_lum_mean),
        "luminosidad_mean_after_inc": float(post_lum_mean),
    }
    client.close()
    return final_docs, audit, "pymongo_live"


def _run_inmemory_mode(seed_docs: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any], str]:
    """Deterministic document engine mirroring all 10 MongoDB CRUD mutations."""
    docs = copy.deepcopy(seed_docs)
    for d in docs:
        validate_sensor_document(d)

    pre_lum_mean = round(
        sum(d["valor"] for d in docs if d["tipo"] == "Luminosidad")
        / sum(1 for d in docs if d["tipo"] == "Luminosidad"),
        2,
    )

    # Op 01: insertOne Barcelona Humedad = 65
    op01_doc = {
        "sensor_id": "S401",
        "tipo": "Humedad",
        "valor": 65.0,
        "unidad": "%",
        "estado": "activo",
        "ubicacion": {"ciudad": "Barcelona", "coordenadas": [41.3874, 2.1686]},
        "timestamp": "2026-03-15T10:30:00Z",
        "tags": ["interno", "almacen"],
    }
    validate_sensor_document(op01_doc)
    docs.append(op01_doc)

    # Op 02: find Temperatura > 30
    op02_count = sum(1 for d in docs if d["tipo"] == "Temperatura" and d["valor"] > 30)

    # Op 03: updateMany Presion -> unidad: "hPa"
    op03_mod = 0
    for d in docs:
        if d["tipo"] == "Presion" and d.get("unidad") != "hPa":
            d["unidad"] = "hPa"
            op03_mod += 1

    # Op 04: deleteMany sensor_id == "S999" or estado == "decommissioned"
    before_del = len(docs)
    docs = [d for d in docs if not (d["sensor_id"] == "S999" or d.get("estado") == "decommissioned")]
    op04_del = before_del - len(docs)

    # Op 05: insertOne with >= 3 registros_historicos subdocuments
    op05_doc = {
        "sensor_id": "S402",
        "tipo": "Temperatura",
        "valor": 31.8,
        "unidad": "C",
        "estado": "activo",
        "ubicacion": {"ciudad": "Madrid", "coordenadas": [40.4168, -3.7038]},
        "timestamp": "2026-03-15T12:00:00Z",
        "tags": ["interno", "laboratorio"],
        "registros_historicos": [
            {"valor": 29.4, "timestamp": "2026-03-15T09:00:00Z"},
            {"valor": 30.6, "timestamp": "2026-03-15T10:00:00Z"},
            {"valor": 31.8, "timestamp": "2026-03-15T11:00:00Z"},
        ],
    }
    validate_sensor_document(op05_doc)
    docs.append(op05_doc)

    # Op 06: find tags contains "laboratorio"
    op06_count = sum(1 for d in docs if "laboratorio" in d.get("tags", []))

    # Op 07: updateOne ($addToSet "calibrado" on S402)
    op07_mod = 0
    for d in docs:
        if d["sensor_id"] == "S402" and "calibrado" not in d["tags"]:
            d["tags"].append("calibrado")
            op07_mod += 1
            break

    # Op 08: updateMany ($unset ubicacion.coordenadas for Lisboa)
    op08_mod = 0
    for d in docs:
        if d["ubicacion"]["ciudad"] == "Lisboa" and "coordenadas" in d["ubicacion"]:
            del d["ubicacion"]["coordenadas"]
            op08_mod += 1

    # Op 09: find unidad exists and != null
    op09_count = sum(1 for d in docs if "unidad" in d and d["unidad"] is not None)

    # Op 10: updateMany Luminosidad ($inc valor +5)
    op10_mod = 0
    for d in docs:
        if d["tipo"] == "Luminosidad":
            d["valor"] = round(d["valor"] + 5.0, 2)
            op10_mod += 1

    for d in docs:
        validate_sensor_document(d)

    post_lum_mean = round(
        sum(d["valor"] for d in docs if d["tipo"] == "Luminosidad")
        / sum(1 for d in docs if d["tipo"] == "Luminosidad"),
        2,
    )

    audit = {
        "execution_engine": "document_engine_offline",
        "initial_seed_documents": len(seed_docs),
        "final_collection_documents": len(docs),
        "op01_insert_barcelona_humidity": 1,
        "op02_find_temp_gt_30_count": op02_count,
        "op03_update_pressure_to_hpa_modified": op03_mod,
        "op04_delete_decommissioned_count": op04_del,
        "op05_insert_nested_history_subdocs": len(op05_doc["registros_historicos"]),
        "op06_find_tag_laboratorio_count": op06_count,
        "op07_addtoset_tag_calibrado_modified": op07_mod,
        "op08_unset_lisboa_coordinates_modified": op08_mod,
        "op09_find_defined_non_null_unit_count": op09_count,
        "op10_inc_luminosidad_plus_5_modified": op10_mod,
        "luminosidad_mean_before_inc": pre_lum_mean,
        "luminosidad_mean_after_inc": post_lum_mean,
    }
    return docs, audit, "document_engine_offline"


def aggregate_telemetry(docs: list[dict[str, Any]]) -> pd.DataFrame:
    """Reproduces 03_telemetry_aggregation_pipeline.js ($match -> $group -> $project)."""
    valid = [d for d in docs if d.get("unidad") is not None]
    records = []
    for d in valid:
        records.append(
            {
                "ciudad": d["ubicacion"]["ciudad"],
                "tipo": d["tipo"],
                "valor": float(d["valor"]),
                "is_thermal_anomaly": int(d["tipo"] == "Temperatura" and d["valor"] > 30),
                "has_geo_coords": int(bool(d["ubicacion"].get("coordenadas"))),
            }
        )
    df = pd.DataFrame(records)
    grouped = (
        df.groupby(["ciudad", "tipo"], as_index=False)
        .agg(
            readings_count=("valor", "count"),
            mean_value=("valor", "mean"),
            min_value=("valor", "min"),
            max_value=("valor", "max"),
            thermal_anomalies=("is_thermal_anomaly", "sum"),
            geo_tagged_docs=("has_geo_coords", "sum"),
        )
        .sort_values(["ciudad", "tipo"])
        .reset_index(drop=True)
    )
    for col in ("mean_value", "min_value", "max_value"):
        grouped[col] = grouped[col].round(2)
    return grouped


def render_diagnostic_plot(summary_df: pd.DataFrame, audit: dict[str, Any], out_path: Path) -> None:
    """Generates a 2-panel 200 DPI portfolio diagnostic figure."""
    plt.rcParams.update(
        {
            "figure.facecolor": "#0D1117",
            "axes.facecolor": "#161B22",
            "axes.edgecolor": "#30363D",
            "axes.labelcolor": "#E6EDF3",
            "xtick.color": "#8B949E",
            "ytick.color": "#8B949E",
            "text.color": "#E6EDF3",
            "grid.color": "#21262D",
            "font.sans-serif": ["Segoe UI", "DejaVu Sans", "Arial"],
        }
    )

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.5, 5.4), dpi=200)
    fig.suptitle(
        "Module 01 · MongoDB IoT Telemetry Validation, CRUD Mutations & Thermal Anomaly Rollup",
        fontsize=13,
        fontweight="bold",
        color="#F0F6FC",
        y=0.97,
    )

    # Panel 1: Temperature mean & anomaly share by city
    temp_df = summary_df[summary_df["tipo"] == "Temperatura"].copy()
    temp_df["anomaly_pct"] = (temp_df["thermal_anomalies"] / temp_df["readings_count"] * 100).round(1)
    temp_df = temp_df.sort_values("anomaly_pct", ascending=True)

    bars1 = ax1.barh(temp_df["ciudad"], temp_df["anomaly_pct"], color="#2EA043", edgecolor="#3FB950", height=0.55)
    ax1.set_title("Thermal Breach Share (Temperatura > 30 °C) by Site", fontsize=11, fontweight="bold", pad=10)
    ax1.set_xlabel("Readings Exceeding 30 °C (%)")
    ax1.set_xlim(0, max(65.0, float(temp_df["anomaly_pct"].max()) + 15))
    ax1.grid(axis="x", linestyle="--", alpha=0.6)

    for bar, (_, row) in zip(bars1, temp_df.iterrows()):
        w = bar.get_width()
        ax1.text(
            w + 1.2,
            bar.get_y() + bar.get_height() / 2,
            f"{w:.1f}% ({int(row['thermal_anomalies'])}/{int(row['readings_count'])} · μ={row['mean_value']:.1f}°C)",
            va="center",
            fontsize=8.8,
            color="#E6EDF3",
        )

    # Panel 2: Document CRUD Mutation & Query Audit Counts
    ops_labels = [
        "Op 10 · $inc Luminosidad (+5 lx)",
        "Op 08 · $unset Lisboa Coords",
        "Op 06 · Multikey Tag 'laboratorio'",
        "Op 03 · $set Presion -> 'hPa'",
        "Op 02 · Thermal Alerts (>30 °C)",
        "Op 04 · Purged Retired Sensors",
    ]
    ops_values = [
        audit["op10_inc_luminosidad_plus_5_modified"],
        audit["op08_unset_lisboa_coordinates_modified"],
        audit["op06_find_tag_laboratorio_count"],
        audit["op03_update_pressure_to_hpa_modified"],
        audit["op02_find_temp_gt_30_count"],
        audit["op04_delete_decommissioned_count"],
    ]
    palette = ["#58A6FF", "#79C0FF", "#A371F7", "#3FB950", "#D29922", "#F85149"]
    bars2 = ax2.barh(ops_labels, ops_values, color=palette, height=0.55)
    ax2.set_title("Executed Document CRUD & Multikey Filter Impact", fontsize=11, fontweight="bold", pad=10)
    ax2.set_xlabel("Affected / Matched Documents")
    ax2.set_xlim(0, max(ops_values) + 10)
    ax2.grid(axis="x", linestyle="--", alpha=0.6)

    for bar, val in zip(bars2, ops_values):
        ax2.text(
            val + 0.8,
            bar.get_y() + bar.get_height() / 2,
            f"{val} docs",
            va="center",
            fontsize=9,
            fontweight="bold",
            color="#E6EDF3",
        )

    fig.tight_layout(rect=[0, 0.02, 1, 0.92])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=200, facecolor=fig.get_facecolor())
    plt.close(fig)


def run_pipeline(uri: str | None = None, force_offline: bool = False) -> dict[str, Any]:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    PLOTS_DIR.mkdir(parents=True, exist_ok=True)

    seed_docs = generate_seed_documents(seed=2026)
    seed_path = DATA_DIR / "sensores_seed.json"
    seed_path.write_text(json.dumps(seed_docs, indent=2, ensure_ascii=False), encoding="utf-8")

    mongo_uri = uri or os.environ.get("MONGODB_URI", "mongodb://localhost:27017/")
    live_res = None if force_offline else _run_pymongo_mode(mongo_uri, seed_docs)
    if live_res is not None:
        final_docs, audit, _ = live_res
    else:
        final_docs, audit, _ = _run_inmemory_mode(seed_docs)

    summary_df = aggregate_telemetry(final_docs)
    summary_csv = OUTPUT_DIR / "iot_city_sensor_summary.csv"
    summary_df.to_csv(summary_csv, index=False, encoding="utf-8")

    audit["valid_aggregated_groups"] = int(len(summary_df))
    audit_path = OUTPUT_DIR / "iot_crud_audit.json"
    audit_path.write_text(json.dumps(audit, indent=2, ensure_ascii=False), encoding="utf-8")

    plot_path = PLOTS_DIR / "01_iot_sensor_anomalies_and_calibration.png"
    render_diagnostic_plot(summary_df, audit, plot_path)
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Module 01 IoT Sensor CRUD & Aggregation Lab")
    parser.add_argument("--uri", default=None, help="MongoDB connection URI (optional)")
    parser.add_argument("--offline", action="store_true", help="Force deterministic offline document engine")
    args = parser.parse_args()

    audit = run_pipeline(uri=args.uri, force_offline=args.offline)
    print(json.dumps(audit, indent=2))


if __name__ == "__main__":
    main()
