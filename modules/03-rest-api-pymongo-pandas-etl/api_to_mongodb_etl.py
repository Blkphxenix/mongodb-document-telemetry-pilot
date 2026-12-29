"""
Module 03: REST API -> MongoDB (PyMongo) -> Pandas Flattened ETL Connector.

Extracts nested JSON payloads from PokéAPI (with deterministic local JSON cache
fallback for reproducible offline/CI runs), normalizes physical units
(decimeters -> meters, hectograms -> kilograms) and nested stat/ability structures,
performs idempotent upserts into `api_testing.pokemon`, and flattens BSON/JSON
subdocuments into analytical Pandas DataFrames.
"""

from __future__ import annotations

import argparse
import copy
import json
import os
from pathlib import Path
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import requests

MODULE_DIR = Path(__file__).resolve().parent
DATA_DIR = MODULE_DIR / "data"
OUTPUT_DIR = MODULE_DIR / "output"
PLOTS_DIR = MODULE_DIR / "plots"

POKEAPI_BASE_URL = "https://pokeapi.co/api/v2/pokemon"

# Canonical 36-species roster spanning Gen 1 archetypes, starters, Pikachu (#25), and multi-types
CANONICAL_ROSTER: list[dict[str, Any]] = [
    {"id": 1, "name": "bulbasaur", "height": 7, "weight": 69, "base_experience": 64, "types": ["grass", "poison"], "abilities": [("overgrow", False), ("chlorophyll", True)], "stats": (45, 49, 49, 65, 65, 45)},
    {"id": 3, "name": "venusaur", "height": 20, "weight": 1000, "base_experience": 263, "types": ["grass", "poison"], "abilities": [("overgrow", False), ("chlorophyll", True)], "stats": (80, 82, 83, 100, 100, 80)},
    {"id": 4, "name": "charmander", "height": 6, "weight": 85, "base_experience": 62, "types": ["fire"], "abilities": [("blaze", False), ("solar-power", True)], "stats": (39, 52, 43, 60, 50, 65)},
    {"id": 6, "name": "charizard", "height": 17, "weight": 905, "base_experience": 267, "types": ["fire", "flying"], "abilities": [("blaze", False), ("solar-power", True)], "stats": (78, 84, 78, 109, 85, 100)},
    {"id": 7, "name": "squirtle", "height": 5, "weight": 90, "base_experience": 63, "types": ["water"], "abilities": [("torrent", False), ("rain-dish", True)], "stats": (44, 48, 65, 50, 64, 43)},
    {"id": 9, "name": "blastoise", "height": 16, "weight": 855, "base_experience": 265, "types": ["water"], "abilities": [("torrent", False), ("rain-dish", True)], "stats": (79, 83, 100, 85, 105, 78)},
    {"id": 12, "name": "butterfree", "height": 11, "weight": 320, "base_experience": 198, "types": ["bug", "flying"], "abilities": [("compound-eyes", False), ("tinted-lens", True)], "stats": (60, 45, 50, 90, 80, 70)},
    {"id": 18, "name": "pidgeot", "height": 15, "weight": 395, "base_experience": 240, "types": ["normal", "flying"], "abilities": [("keen-eye", False), ("big-pecks", True)], "stats": (83, 80, 75, 70, 70, 101)},
    {"id": 25, "name": "pikachu", "height": 4, "weight": 60, "base_experience": 112, "types": ["electric"], "abilities": [("static", False), ("lightning-rod", True)], "stats": (35, 55, 40, 50, 50, 90)},
    {"id": 26, "name": "raichu", "height": 8, "weight": 300, "base_experience": 243, "types": ["electric"], "abilities": [("static", False), ("lightning-rod", True)], "stats": (60, 90, 55, 90, 80, 110)},
    {"id": 34, "name": "nidoking", "height": 14, "weight": 620, "base_experience": 253, "types": ["poison", "ground"], "abilities": [("poison-point", False), ("sheer-force", True)], "stats": (81, 102, 77, 85, 75, 85)},
    {"id": 38, "name": "ninetales", "height": 11, "weight": 199, "base_experience": 177, "types": ["fire"], "abilities": [("flash-fire", False), ("drought", True)], "stats": (73, 76, 75, 81, 100, 100)},
    {"id": 59, "name": "arcanine", "height": 19, "weight": 1550, "base_experience": 194, "types": ["fire"], "abilities": [("intimidate", False), ("justified", True)], "stats": (90, 110, 80, 100, 80, 95)},
    {"id": 65, "name": "alakazam", "height": 15, "weight": 480, "base_experience": 250, "types": ["psychic"], "abilities": [("synchronize", False), ("magic-guard", True)], "stats": (55, 50, 45, 135, 95, 120)},
    {"id": 68, "name": "machamp", "height": 16, "weight": 1300, "base_experience": 253, "types": ["fighting"], "abilities": [("guts", False), ("steadfast", True)], "stats": (90, 130, 80, 65, 85, 55)},
    {"id": 76, "name": "golem", "height": 14, "weight": 3000, "base_experience": 248, "types": ["rock", "ground"], "abilities": [("rock-head", False), ("sand-veil", True)], "stats": (80, 120, 130, 55, 65, 45)},
    {"id": 82, "name": "magneton", "height": 10, "weight": 600, "base_experience": 163, "types": ["electric", "steel"], "abilities": [("magnet-pull", False), ("analytic", True)], "stats": (50, 60, 95, 120, 70, 70)},
    {"id": 94, "name": "gengar", "height": 15, "weight": 405, "base_experience": 250, "types": ["ghost", "poison"], "abilities": [("cursed-body", False)], "stats": (60, 65, 60, 130, 75, 110)},
    {"id": 103, "name": "exeggutor", "height": 20, "weight": 1200, "base_experience": 186, "types": ["grass", "psychic"], "abilities": [("chlorophyll", False), ("harvest", True)], "stats": (95, 95, 85, 125, 75, 55)},
    {"id": 112, "name": "rhydon", "height": 19, "weight": 1200, "base_experience": 170, "types": ["ground", "rock"], "abilities": [("lightning-rod", False), ("reckless", True)], "stats": (105, 130, 120, 45, 45, 40)},
    {"id": 121, "name": "starmie", "height": 11, "weight": 800, "base_experience": 182, "types": ["water", "psychic"], "abilities": [("illuminate", False), ("analytic", True)], "stats": (60, 75, 85, 100, 85, 115)},
    {"id": 123, "name": "scyther", "height": 15, "weight": 560, "base_experience": 100, "types": ["bug", "flying"], "abilities": [("swarm", False), ("steadfast", True)], "stats": (70, 110, 80, 55, 80, 105)},
    {"id": 130, "name": "gyarados", "height": 65, "weight": 2350, "base_experience": 189, "types": ["water", "flying"], "abilities": [("intimidate", False), ("moxie", True)], "stats": (95, 125, 79, 60, 100, 81)},
    {"id": 131, "name": "lapras", "height": 25, "weight": 2200, "base_experience": 187, "types": ["water", "ice"], "abilities": [("water-absorb", False), ("hydration", True)], "stats": (130, 85, 80, 85, 95, 60)},
    {"id": 134, "name": "vaporeon", "height": 10, "weight": 290, "base_experience": 184, "types": ["water"], "abilities": [("water-absorb", False), ("hydration", True)], "stats": (130, 65, 60, 110, 95, 65)},
    {"id": 135, "name": "jolteon", "height": 8, "weight": 245, "base_experience": 184, "types": ["electric"], "abilities": [("volt-absorb", False), ("quick-feet", True)], "stats": (65, 65, 60, 110, 95, 130)},
    {"id": 136, "name": "flareon", "height": 9, "weight": 250, "base_experience": 184, "types": ["fire"], "abilities": [("flash-fire", False), ("guts", True)], "stats": (65, 130, 60, 95, 110, 65)},
    {"id": 142, "name": "aerodactyl", "height": 18, "weight": 590, "base_experience": 180, "types": ["rock", "flying"], "abilities": [("rock-head", False), ("unnerve", True)], "stats": (80, 105, 65, 60, 75, 130)},
    {"id": 143, "name": "snorlax", "height": 21, "weight": 4600, "base_experience": 189, "types": ["normal"], "abilities": [("immunity", False), ("gluttony", True)], "stats": (160, 110, 65, 65, 110, 30)},
    {"id": 144, "name": "articuno", "height": 17, "weight": 554, "base_experience": 290, "types": ["ice", "flying"], "abilities": [("pressure", False), ("snow-cloak", True)], "stats": (90, 85, 100, 95, 125, 85)},
    {"id": 145, "name": "zapdos", "height": 16, "weight": 526, "base_experience": 290, "types": ["electric", "flying"], "abilities": [("pressure", False), ("static", True)], "stats": (90, 90, 85, 125, 90, 100)},
    {"id": 146, "name": "moltres", "height": 20, "weight": 600, "base_experience": 290, "types": ["fire", "flying"], "abilities": [("pressure", False), ("flame-body", True)], "stats": (90, 100, 90, 125, 85, 90)},
    {"id": 149, "name": "dragonite", "height": 22, "weight": 2100, "base_experience": 300, "types": ["dragon", "flying"], "abilities": [("inner-focus", False), ("multiscale", True)], "stats": (91, 134, 95, 100, 100, 80)},
    {"id": 150, "name": "mewtwo", "height": 20, "weight": 1220, "base_experience": 340, "types": ["psychic"], "abilities": [("pressure", False), ("unnerve", True)], "stats": (106, 110, 90, 154, 90, 130)},
    {"id": 212, "name": "scizor", "height": 18, "weight": 1180, "base_experience": 175, "types": ["bug", "steel"], "abilities": [("swarm", False), ("technician", True)], "stats": (70, 130, 100, 55, 80, 65)},
    {"id": 448, "name": "lucario", "height": 12, "weight": 540, "base_experience": 184, "types": ["fighting", "steel"], "abilities": [("steadfast", False), ("justified", True)], "stats": (70, 110, 70, 115, 70, 90)},
]


def _entry_to_pokeapi_payload(entry: dict[str, Any]) -> dict[str, Any]:
    """Formats a roster entry in the exact nested JSON structure returned by PokéAPI v2."""
    stat_names = ("hp", "attack", "defense", "special-attack", "special-defense", "speed")
    return {
        "id": entry["id"],
        "name": entry["name"],
        "height": entry["height"],
        "weight": entry["weight"],
        "base_experience": entry["base_experience"],
        "types": [
            {"slot": idx + 1, "type": {"name": t_name}}
            for idx, t_name in enumerate(entry["types"])
        ],
        "abilities": [
            {"slot": idx + 1, "is_hidden": is_hid, "ability": {"name": a_name}}
            for idx, (a_name, is_hid) in enumerate(entry["abilities"])
        ],
        "stats": [
            {"base_stat": val, "effort": 0, "stat": {"name": s_name}}
            for s_name, val in zip(stat_names, entry["stats"])
        ],
    }


def build_or_fetch_raw_payloads(live_api: bool = False) -> tuple[list[dict[str, Any]], str]:
    """Fetches raw REST JSON payloads from PokéAPI v2 or loads deterministic cache."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    cache_path = DATA_DIR / "pokeapi_raw_cache.json"

    if live_api:
        session = requests.Session()
        fetched: list[dict[str, Any]] = []
        try:
            for item in CANONICAL_ROSTER:
                resp = session.get(f"{POKEAPI_BASE_URL}/{item['id']}", timeout=4)
                resp.raise_for_status()
                fetched.append(resp.json())
            cache_path.write_text(json.dumps(fetched, indent=2, ensure_ascii=False), encoding="utf-8")
            return fetched, "pokeapi_live_http"
        except requests.RequestException:
            pass

    if cache_path.exists():
        return json.loads(cache_path.read_text(encoding="utf-8")), "pokeapi_json_cache"

    payloads = [_entry_to_pokeapi_payload(e) for e in CANONICAL_ROSTER]
    cache_path.write_text(json.dumps(payloads, indent=2, ensure_ascii=False), encoding="utf-8")
    return payloads, "pokeapi_json_cache"


def transform_raw_to_document(payload: dict[str, Any]) -> dict[str, Any]:
    """
    Transforms a raw PokéAPI REST payload into a normalized MongoDB document.
    - Converts decimeters -> meters (`altura_m`) and hectograms -> kilograms (`peso_kg`).
    - Normalizes nested `types`, `abilities`, and `stats` arrays into clean BSON fields.
    """
    stat_map = {
        s["stat"]["name"].replace("-", "_"): int(s["base_stat"])
        for s in payload.get("stats", [])
    }
    bst = sum(stat_map.values())
    stat_map["base_stat_total"] = bst

    tipos = [
        t["type"]["name"]
        for t in sorted(payload.get("types", []), key=lambda x: int(x.get("slot", 1)))
    ]
    habilidades = [
        {"nombre": a["ability"]["name"], "es_oculta": bool(a.get("is_hidden", False))}
        for a in payload.get("abilities", [])
    ]

    return {
        "id_poke": int(payload["id"]),
        "nombre": str(payload["name"]).capitalize(),
        "altura_m": round(float(payload["height"]) / 10.0, 2),
        "peso_kg": round(float(payload["weight"]) / 10.0, 2),
        "base_experience": int(payload.get("base_experience") or 0),
        "tipos": tipos,
        "habilidades": habilidades,
        "base_stats": stat_map,
    }


def load_documents_mongodb(
    docs: list[dict[str, Any]],
    uri: str,
    force_offline: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """
    Loads documents via idempotent `update_one(..., upsert=True)` on `id_poke`
    and verifies point lookup `find_one({"nombre": "Pikachu"})`.
    """
    if not force_offline:
        try:
            from pymongo import ASCENDING, MongoClient

            client = MongoClient(uri, serverSelectionTimeoutMS=2000)
            client.server_info()
            db = client["api_testing"]
            col = db["pokemon"]
            col.drop()
            col.create_index([("id_poke", ASCENDING)], unique=True, name="ux_id_poke")
            col.create_index([("tipos", ASCENDING)], name="ix_multikey_tipos")

            upserted = 0
            # Run twice on Pikachu (#25) to prove idempotency (no duplicate _id records)
            for doc in docs + [d for d in docs if d["id_poke"] == 25]:
                res = col.update_one({"id_poke": doc["id_poke"]}, {"$set": copy.deepcopy(doc)}, upsert=True)
                if res.upserted_id is not None:
                    upserted += 1

            pikachu_doc = col.find_one({"nombre": "Pikachu"}, {"_id": 0})
            stored_docs = list(col.find({}, {"_id": 0}).sort("id_poke", ASCENDING))
            client.close()
            return stored_docs, {
                "storage_engine": "pymongo_live",
                "upserted_unique_documents": upserted,
                "collection_count_after_duplicate_replay": len(stored_docs),
                "pikachu_point_lookup": pikachu_doc,
            }
        except Exception:
            pass

    # Deterministic offline upsert collection keyed by unique `id_poke`
    index_by_id: dict[int, dict[str, Any]] = {}
    upserted = 0
    for doc in docs + [d for d in docs if d["id_poke"] == 25]:
        if doc["id_poke"] not in index_by_id:
            upserted += 1
        index_by_id[doc["id_poke"]] = copy.deepcopy(doc)

    stored_docs = [index_by_id[k] for k in sorted(index_by_id)]
    pikachu_doc = next((d for d in stored_docs if d["nombre"] == "Pikachu"), None)
    return stored_docs, {
        "storage_engine": "document_engine_offline",
        "upserted_unique_documents": upserted,
        "collection_count_after_duplicate_replay": len(stored_docs),
        "pikachu_point_lookup": pikachu_doc,
    }


def flatten_documents_to_pandas(docs: list[dict[str, Any]]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Flattens nested BSON/JSON documents (`base_stats.*`, `tipos[]`, `habilidades[]`)
    into a clean analytical DataFrame plus an unwound elemental-type benchmark table.
    """
    flat = pd.json_normalize(docs, sep="_")
    flat["primary_type"] = flat["tipos"].apply(lambda t: t[0] if t else "unknown")
    flat["secondary_type"] = flat["tipos"].apply(lambda t: t[1] if len(t) > 1 else "none")
    flat["is_dual_type"] = flat["tipos"].apply(lambda t: len(t) > 1)
    flat["abilities_count"] = flat["habilidades"].apply(len)
    flat["hidden_ability"] = flat["habilidades"].apply(
        lambda ab: next((a["nombre"] for a in ab if a.get("es_oculta")), "none")
    )
    flat["bst_per_kg"] = (flat["base_stats_base_stat_total"] / flat["peso_kg"].clip(lower=0.1)).round(2)

    ordered_cols = [
        "id_poke",
        "nombre",
        "primary_type",
        "secondary_type",
        "is_dual_type",
        "altura_m",
        "peso_kg",
        "base_experience",
        "abilities_count",
        "hidden_ability",
        "base_stats_hp",
        "base_stats_attack",
        "base_stats_defense",
        "base_stats_special_attack",
        "base_stats_special_defense",
        "base_stats_speed",
        "base_stats_base_stat_total",
        "bst_per_kg",
    ]
    catalog_df = flat[ordered_cols].sort_values("id_poke").reset_index(drop=True)

    # Unwind `tipos` array (equivalent to MongoDB `$unwind: "$tipos"`)
    exploded = flat[["id_poke", "nombre", "tipos", "is_dual_type", "peso_kg", "altura_m",
                     "base_stats_attack", "base_stats_speed", "base_stats_base_stat_total"]].explode("tipos")
    type_benchmarks = (
        exploded.groupby("tipos", as_index=False)
        .agg(
            species_count=("id_poke", "count"),
            dual_type_count=("is_dual_type", "sum"),
            avg_bst=("base_stats_base_stat_total", "mean"),
            avg_attack=("base_stats_attack", "mean"),
            avg_speed=("base_stats_speed", "mean"),
            avg_peso_kg=("peso_kg", "mean"),
            avg_altura_m=("altura_m", "mean"),
        )
        .rename(columns={"tipos": "tipo"})
    )
    type_benchmarks["dual_type_share_pct"] = (
        type_benchmarks["dual_type_count"] / type_benchmarks["species_count"] * 100.0
    ).round(1)
    for col in ("avg_bst", "avg_attack", "avg_speed"):
        type_benchmarks[col] = type_benchmarks[col].round(1)
    for col in ("avg_peso_kg", "avg_altura_m"):
        type_benchmarks[col] = type_benchmarks[col].round(2)
    type_benchmarks = (
        type_benchmarks.drop(columns=["dual_type_count"])
        .sort_values(["avg_bst", "species_count"], ascending=[False, False])
        .reset_index(drop=True)
    )

    return catalog_df, type_benchmarks


def render_diagnostic_plot(catalog_df: pd.DataFrame, type_benchmarks: pd.DataFrame, out_path: Path) -> None:
    """Renders 200 DPI 2-panel diagnostic figure for Module 03."""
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

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.8, 5.5), dpi=200)
    fig.suptitle(
        "Module 03 · REST API → PyMongo → Pandas Flattened ETL (36 Normalized Species Documents)",
        fontsize=12.8,
        fontweight="bold",
        color="#F0F6FC",
        y=0.97,
    )

    # Panel 1: Top 10 Elemental Types by Mean Base Stat Total (unwound tipos[])
    top_types = type_benchmarks[type_benchmarks["species_count"] >= 2].head(10).sort_values("avg_bst", ascending=True)
    bars1 = ax1.barh(top_types["tipo"].str.capitalize(), top_types["avg_bst"], color="#58A6FF", height=0.56)
    ax1.set_title("Mean Base Stat Total by Elemental Type (Unwound tipos[] >= 2)", fontsize=10.8, fontweight="bold", pad=10)
    ax1.set_xlabel("Mean Base Stat Total (BST)")
    ax1.set_xlim(320, float(top_types["avg_bst"].max()) + 95)
    ax1.grid(axis="x", linestyle="--", alpha=0.6)

    for bar, (_, row) in zip(bars1, top_types.iterrows()):
        w = bar.get_width()
        ax1.text(
            w + 5,
            bar.get_y() + bar.get_height() / 2,
            f"{w:.1f} BST (n={int(row['species_count'])} · {row['dual_type_share_pct']:.0f}% dual)",
            va="center",
            fontsize=8.6,
            color="#E6EDF3",
        )

    # Panel 2: Flattened DataFrame Scatter — Speed vs Special/Physical Peak Offense
    offense = catalog_df[["base_stats_attack", "base_stats_special_attack"]].max(axis=1)
    single_mask = ~catalog_df["is_dual_type"]
    dual_mask = catalog_df["is_dual_type"]

    ax2.scatter(
        catalog_df.loc[single_mask, "base_stats_speed"],
        offense.loc[single_mask],
        color="#3FB950",
        s=58,
        alpha=0.88,
        label=f"Single-Type ({int(single_mask.sum())})",
    )
    ax2.scatter(
        catalog_df.loc[dual_mask, "base_stats_speed"],
        offense.loc[dual_mask],
        color="#A371F7",
        s=62,
        alpha=0.88,
        label=f"Dual-Type ({int(dual_mask.sum())})",
    )

    for poke_name in ("Pikachu", "Mewtwo", "Dragonite", "Alakazam", "Snorlax", "Charizard"):
        match = catalog_df[catalog_df["nombre"] == poke_name]
        if not match.empty:
            r = match.iloc[0]
            peak_off = max(int(r["base_stats_attack"]), int(r["base_stats_special_attack"]))
            ax2.annotate(
                r["nombre"],
                (int(r["base_stats_speed"]), peak_off),
                xytext=(5, 4),
                textcoords="offset points",
                fontsize=8.3,
                color="#F0F6FC",
            )

    ax2.set_title("Flattened Pandas Profile: Speed vs Peak Offensive Stat", fontsize=10.8, fontweight="bold", pad=10)
    ax2.set_xlabel("Base Speed")
    ax2.set_ylabel("Max(Attack, Special Attack)")
    ax2.grid(True, linestyle="--", alpha=0.5)
    ax2.legend(frameon=True, facecolor="#0D1117", edgecolor="#30363D", fontsize=8.8, loc="lower right")

    fig.tight_layout(rect=[0, 0.02, 1, 0.92])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=200, facecolor=fig.get_facecolor())
    plt.close(fig)


def run_pipeline(uri: str | None = None, live_api: bool = False, force_offline: bool = False) -> dict[str, Any]:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    PLOTS_DIR.mkdir(parents=True, exist_ok=True)

    raw_payloads, extract_source = build_or_fetch_raw_payloads(live_api=live_api)
    normalized_docs = [transform_raw_to_document(p) for p in raw_payloads]

    mongo_uri = uri or os.environ.get("MONGODB_URI", "mongodb://localhost:27017/")
    stored_docs, load_audit = load_documents_mongodb(
        normalized_docs,
        uri=mongo_uri,
        force_offline=force_offline,
    )

    catalog_df, type_benchmarks = flatten_documents_to_pandas(stored_docs)
    catalog_df.to_csv(OUTPUT_DIR / "pokemon_flattened_catalog.csv", index=False, encoding="utf-8")
    type_benchmarks.to_csv(OUTPUT_DIR / "type_combat_benchmarks.csv", index=False, encoding="utf-8")

    render_diagnostic_plot(
        catalog_df,
        type_benchmarks,
        PLOTS_DIR / "03_api_etl_type_stat_distributions.png",
    )

    pikachu = load_audit["pikachu_point_lookup"] or {}
    audit = {
        "extract_source": extract_source,
        "storage_engine": load_audit["storage_engine"],
        "raw_payloads_extracted": len(raw_payloads),
        "upserted_unique_documents": load_audit["upserted_unique_documents"],
        "collection_count_after_duplicate_replay": load_audit["collection_count_after_duplicate_replay"],
        "flattened_dataframe_shape": [int(catalog_df.shape[0]), int(catalog_df.shape[1])],
        "dual_type_species_count": int(catalog_df["is_dual_type"].sum()),
        "dual_type_share_pct": round(float(catalog_df["is_dual_type"].mean() * 100.0), 2),
        "mean_base_stat_total": round(float(catalog_df["base_stats_base_stat_total"].mean()), 2),
        "pikachu_verification": {
            "id_poke": pikachu.get("id_poke"),
            "nombre": pikachu.get("nombre"),
            "altura_m": pikachu.get("altura_m"),
            "peso_kg": pikachu.get("peso_kg"),
            "tipos": pikachu.get("tipos"),
        },
    }
    (OUTPUT_DIR / "api_etl_audit.json").write_text(
        json.dumps(audit, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return audit


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Module 03 REST API -> PyMongo -> Pandas ETL")
    parser.add_argument("--uri", default=None, help="MongoDB connection URI (optional)")
    parser.add_argument("--live-api", action="store_true", help="Fetch live payloads from pokeapi.co")
    parser.add_argument("--offline", action="store_true", help="Force offline document engine")
    args = parser.parse_args()

    audit = run_pipeline(uri=args.uri, live_api=args.live_api, force_offline=args.offline)
    print(json.dumps(audit, indent=2))


if __name__ == "__main__":
    main()
