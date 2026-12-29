"""
Module 02: Relational-to-Document Orders Migration & Fulfillment Analytics (PyMongo).

Ingests 1,615 anonymized BikeStore order headers exported via SQL Server FOR JSON,
enriches each order with embedded line-item subdocuments, demonstrates BSON type
filtering pitfalls (int vs str), computes store SLA & category revenue rollups,
and audits scoped partition cleanup (`delete_many({"store_id": 1})`).
"""

from __future__ import annotations

import argparse
import copy
import json
import os
import random
from datetime import date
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

STATUS_LABELS: dict[int, str] = {
    1: "Pending",
    2: "Processing",
    3: "Rejected",
    4: "Completed",
}

STORE_LABELS: dict[int, str] = {
    1: "Store 01 · West Coast Bikes",
    2: "Store 02 · Metro Flagship",
    3: "Store 03 · Regional Hub",
}

CATALOG_CATEGORIES: list[tuple[str, float, float]] = [
    ("Mountain Bikes", 680.0, 2450.0),
    ("Road Bikes", 790.0, 3100.0),
    ("Electric Bikes", 1250.0, 3850.0),
    ("Cruisers Bicycles", 290.0, 840.0),
    ("Cyclocross Bicycles", 620.0, 1890.0),
    ("Children Bicycles", 140.0, 390.0),
]
DISCOUNT_TIERS = (0.0, 0.05, 0.07, 0.10, 0.15, 0.20)


def enrich_orders_with_items(raw_headers: list[dict[str, Any]], seed: int = 2026) -> list[dict[str, Any]]:
    """Attaches deterministic embedded `items` arrays to anonymized SQL order headers."""
    rng = random.Random(seed)
    enriched: list[dict[str, Any]] = []

    for row in sorted(raw_headers, key=lambda r: int(r["order_id"])):
        doc: dict[str, Any] = {
            "order_id": int(row["order_id"]),
            "customer_id": int(row["customer_id"]),
            "order_status": int(row["order_status"]),
            "order_date": str(row["order_date"]),
            "required_date": str(row["required_date"]),
            "store_id": int(row["store_id"]),
            "staff_id": int(row["staff_id"]),
        }
        if row.get("shipped_date"):
            doc["shipped_date"] = str(row["shipped_date"])

        n_items = rng.choices([1, 2, 3, 4], weights=[28, 38, 22, 12], k=1)[0]
        items: list[dict[str, Any]] = []
        order_net = 0.0
        for item_idx in range(1, n_items + 1):
            cat_name, low_p, high_p = rng.choice(CATALOG_CATEGORIES)
            qty = rng.choices([1, 2, 3], weights=[62, 28, 10], k=1)[0]
            unit_price = round(rng.uniform(low_p, high_p), 2)
            discount = rng.choice(DISCOUNT_TIERS)
            line_net = round(qty * unit_price * (1.0 - discount), 2)
            order_net += line_net
            items.append(
                {
                    "item_id": item_idx,
                    "category": cat_name,
                    "quantity": qty,
                    "unit_price": unit_price,
                    "discount": discount,
                }
            )

        doc["items"] = items
        doc["order_net_usd"] = round(order_net, 2)
        enriched.append(doc)

    return enriched


def load_or_build_dataset(source_json_path: Path | None = None) -> list[dict[str, Any]]:
    """Loads `data/bikestore_orders.json`, or builds it once from raw order headers."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    target_path = DATA_DIR / "bikestore_orders.json"

    if target_path.exists():
        docs = json.loads(target_path.read_text(encoding="utf-8"))
        if docs and "items" in docs[0]:
            return docs

    if source_json_path and source_json_path.exists():
        raw_headers = json.loads(source_json_path.read_text(encoding="utf-8"))
    else:
        raise FileNotFoundError(f"Dataset fixture not found at {target_path}")

    docs = enrich_orders_with_items(raw_headers, seed=2026)
    target_path.write_text(json.dumps(docs, indent=2, ensure_ascii=False), encoding="utf-8")
    return docs


def _execute_pymongo_queries(uri: str, docs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Runs migration & query checks against a live MongoDB instance if reachable."""
    try:
        from pymongo import ASCENDING, DESCENDING, MongoClient
    except ImportError:
        return None

    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=2000)
        client.server_info()
    except Exception:
        return None

    db = client["bikestore_nosql"]
    col = db["facturas_ordenes"]
    col.drop()
    col.create_index(
        [("order_status", ASCENDING), ("store_id", ASCENDING), ("order_date", DESCENDING)],
        name="ix_status_store_orderdate",
    )
    col.create_index([("order_id", ASCENDING)], unique=True, name="ux_order_id")
    col.insert_many(copy.deepcopy(docs))

    total_loaded = col.count_documents({})
    rejected_int_count = col.count_documents({"order_status": 3})
    rejected_str_count = col.count_documents({"order_status": "3"})

    # Audit scoped Store 1 archival delete in an isolated scratch collection
    scratch = db["facturas_ordenes_partition_test"]
    scratch.drop()
    scratch.insert_many(copy.deepcopy(docs))
    del_res = scratch.delete_many({"store_id": 1})
    remaining_after_store1_purge = scratch.count_documents({})
    scratch.drop()

    client.close()
    return {
        "execution_engine": "pymongo_live",
        "total_documents_ingested": total_loaded,
        "typed_query_order_status_int_3": rejected_int_count,
        "typed_query_order_status_str_3": rejected_str_count,
        "partition_delete_store_1_count": del_res.deleted_count,
        "remaining_after_store_1_delete": remaining_after_store1_purge,
    }


def _execute_offline_queries(docs: list[dict[str, Any]]) -> dict[str, Any]:
    """Deterministic offline mirror of PyMongo typed filters and partition delete."""
    total_loaded = len(docs)
    rejected_int_count = sum(1 for d in docs if d.get("order_status") == 3 and isinstance(d.get("order_status"), int))
    rejected_str_count = sum(1 for d in docs if d.get("order_status") == "3")

    scratch = [d for d in docs if d.get("store_id") != 1]
    deleted_store_1 = total_loaded - len(scratch)

    return {
        "execution_engine": "document_engine_offline",
        "total_documents_ingested": total_loaded,
        "typed_query_order_status_int_3": rejected_int_count,
        "typed_query_order_status_str_3": rejected_str_count,
        "partition_delete_store_1_count": deleted_store_1,
        "remaining_after_store_1_delete": len(scratch),
    }


def compute_analytical_rollups(docs: list[dict[str, Any]]) -> tuple[pd.DataFrame, pd.DataFrame, list[dict[str, Any]]]:
    """Computes Store SLA KPIs, Category Net Revenue, and Order Status Funnel."""
    order_rows = []
    item_rows = []

    for d in docs:
        shipped = d.get("shipped_date")
        req = d["required_date"]
        is_shipped = bool(shipped)
        is_late = False
        delay_days = 0
        if is_shipped and shipped:
            ship_dt = date.fromisoformat(shipped)
            req_dt = date.fromisoformat(req)
            delay_days = (ship_dt - req_dt).days
            is_late = delay_days > 0

        order_rows.append(
            {
                "order_id": d["order_id"],
                "store_id": d["store_id"],
                "store_name": STORE_LABELS.get(d["store_id"], f"Store {d['store_id']}"),
                "order_status": d["order_status"],
                "status_label": STATUS_LABELS.get(d["order_status"], "Other"),
                "is_completed": int(d["order_status"] == 4),
                "is_rejected": int(d["order_status"] == 3),
                "is_unshipped": int(not is_shipped),
                "is_shipped": int(is_shipped),
                "is_late_shipment": int(is_late),
                "delay_days": max(delay_days, 0),
                "order_net_usd": float(d["order_net_usd"]),
            }
        )

        for item in d.get("items", []):
            gross = item["quantity"] * item["unit_price"]
            net = gross * (1.0 - item["discount"])
            item_rows.append(
                {
                    "order_id": d["order_id"],
                    "store_id": d["store_id"],
                    "order_status": d["order_status"],
                    "category": item["category"],
                    "quantity": int(item["quantity"]),
                    "gross_usd": gross,
                    "net_usd": net,
                }
            )

    df_orders = pd.DataFrame(order_rows)
    df_items = pd.DataFrame(item_rows)

    store_kpis = (
        df_orders.groupby(["store_id", "store_name"], as_index=False)
        .agg(
            total_orders=("order_id", "count"),
            completed_orders=("is_completed", "sum"),
            rejected_orders=("is_rejected", "sum"),
            unshipped_orders=("is_unshipped", "sum"),
            shipped_orders=("is_shipped", "sum"),
            late_shipments=("is_late_shipment", "sum"),
            net_revenue_usd=("order_net_usd", "sum"),
            avg_order_value_usd=("order_net_usd", "mean"),
        )
        .sort_values("store_id")
        .reset_index(drop=True)
    )
    store_kpis["late_sla_breach_pct"] = (
        store_kpis["late_shipments"] / store_kpis["shipped_orders"] * 100.0
    ).round(2)
    store_kpis["rejection_rate_pct"] = (
        store_kpis["rejected_orders"] / store_kpis["total_orders"] * 100.0
    ).round(2)
    store_kpis["net_revenue_usd"] = store_kpis["net_revenue_usd"].round(2)
    store_kpis["avg_order_value_usd"] = store_kpis["avg_order_value_usd"].round(2)

    cat_summary = (
        df_items.groupby("category", as_index=False)
        .agg(
            line_items=("order_id", "count"),
            units_sold=("quantity", "sum"),
            gross_revenue_usd=("gross_usd", "sum"),
            net_revenue_usd=("net_usd", "sum"),
        )
        .sort_values("net_revenue_usd", ascending=False)
        .reset_index(drop=True)
    )
    cat_summary["discount_erosion_pct"] = (
        (cat_summary["gross_revenue_usd"] - cat_summary["net_revenue_usd"])
        / cat_summary["gross_revenue_usd"]
        * 100.0
    ).round(2)
    cat_summary["gross_revenue_usd"] = cat_summary["gross_revenue_usd"].round(2)
    cat_summary["net_revenue_usd"] = cat_summary["net_revenue_usd"].round(2)

    funnel_df = (
        df_orders.groupby(["order_status", "status_label"], as_index=False)
        .agg(orders_count=("order_id", "count"), net_revenue_usd=("order_net_usd", "sum"))
        .sort_values("order_status")
    )
    funnel_df["share_pct"] = (funnel_df["orders_count"] / len(df_orders) * 100.0).round(2)
    funnel_df["net_revenue_usd"] = funnel_df["net_revenue_usd"].round(2)
    funnel = funnel_df.to_dict(orient="records")

    return store_kpis, cat_summary, funnel


def render_diagnostic_plot(store_kpis: pd.DataFrame, cat_summary: pd.DataFrame, out_path: Path) -> None:
    """Renders 200 DPI 2-panel diagnostic figure for Module 02."""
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
        "Module 02 · Relational-to-Document Orders (1,615 BikeStore Docs) — SLA Breach & $unwind Revenue",
        fontsize=12.8,
        fontweight="bold",
        color="#F0F6FC",
        y=0.97,
    )

    # Panel 1: Store Order Volume vs Late Shipment SLA Breach Rate
    st = store_kpis.sort_values("total_orders", ascending=True)
    bars1 = ax1.barh(
        st["store_name"],
        st["late_sla_breach_pct"],
        color=["#58A6FF", "#D29922", "#3FB950"],
        height=0.52,
    )
    ax1.set_title("Late Shipment SLA Breach Rate (shipped_date > required_date)", fontsize=10.8, fontweight="bold", pad=10)
    ax1.set_xlabel("Late Shipments (% of Shipped Orders)")
    ax1.set_xlim(0, max(55.0, float(st["late_sla_breach_pct"].max()) + 16))
    ax1.grid(axis="x", linestyle="--", alpha=0.6)

    for bar, (_, row) in zip(bars1, st.iterrows()):
        w = bar.get_width()
        ax1.text(
            w + 0.9,
            bar.get_y() + bar.get_height() / 2,
            f"{w:.1f}% ({int(row['late_shipments'])}/{int(row['shipped_orders'])} · {int(row['total_orders'])} orders)",
            va="center",
            fontsize=8.8,
            color="#E6EDF3",
        )

    # Panel 2: Embedded Items ($unwind) Net Revenue by Cycling Category ($M)
    cat = cat_summary.sort_values("net_revenue_usd", ascending=True).copy()
    cat["net_m"] = cat["net_revenue_usd"] / 1_000_000.0
    bars2 = ax2.barh(cat["category"], cat["net_m"], color="#2EA043", edgecolor="#3FB950", height=0.55)
    ax2.set_title("Unwound Line-Item Net Revenue by Category ($unwind on items[])", fontsize=10.8, fontweight="bold", pad=10)
    ax2.set_xlabel("Net Order Value ($ Millions USD)")
    ax2.set_xlim(0, float(cat["net_m"].max()) * 1.30)
    ax2.grid(axis="x", linestyle="--", alpha=0.6)

    for bar, (_, row) in zip(bars2, cat.iterrows()):
        w = bar.get_width()
        ax2.text(
            w + 0.04,
            bar.get_y() + bar.get_height() / 2,
            f"${w:.2f}M ({int(row['units_sold']):,} units)",
            va="center",
            fontsize=8.8,
            color="#E6EDF3",
        )

    fig.tight_layout(rect=[0, 0.02, 1, 0.92])
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=200, facecolor=fig.get_facecolor())
    plt.close(fig)


def run_pipeline(
    uri: str | None = None,
    force_offline: bool = False,
    source_json_path: Path | None = None,
) -> dict[str, Any]:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    PLOTS_DIR.mkdir(parents=True, exist_ok=True)

    docs = load_or_build_dataset(source_json_path=source_json_path)
    mongo_uri = uri or os.environ.get("MONGODB_URI", "mongodb://localhost:27017/")

    query_audit = None if force_offline else _execute_pymongo_queries(mongo_uri, docs)
    if query_audit is None:
        query_audit = _execute_offline_queries(docs)

    store_kpis, cat_summary, funnel = compute_analytical_rollups(docs)
    store_kpis.to_csv(OUTPUT_DIR / "store_fulfillment_kpis.csv", index=False, encoding="utf-8")
    cat_summary.to_csv(OUTPUT_DIR / "category_revenue_summary.csv", index=False, encoding="utf-8")

    query_audit["total_net_order_value_usd"] = round(float(store_kpis["net_revenue_usd"].sum()), 2)
    query_audit["total_unshipped_null_date_docs"] = int(store_kpis["unshipped_orders"].sum())
    query_audit["overall_late_sla_breach_pct"] = round(
        float(store_kpis["late_shipments"].sum()) / float(store_kpis["shipped_orders"].sum()) * 100.0,
        2,
    )
    query_audit["status_funnel"] = funnel

    audit_path = OUTPUT_DIR / "orders_migration_audit.json"
    audit_path.write_text(json.dumps(query_audit, indent=2, ensure_ascii=False), encoding="utf-8")

    render_diagnostic_plot(
        store_kpis,
        cat_summary,
        PLOTS_DIR / "02_orders_fulfillment_sla_and_revenue.png",
    )
    return query_audit


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Module 02 Relational-to-Document Orders Pipeline")
    parser.add_argument("--uri", default=None, help="MongoDB connection URI (optional)")
    parser.add_argument("--offline", action="store_true", help="Force deterministic offline document engine")
    parser.add_argument("--seed-source", default=None, help="Optional raw FOR JSON source path for initial build")
    args = parser.parse_args()

    src = Path(args.seed_source) if args.seed_source else None
    audit = run_pipeline(uri=args.uri, force_offline=args.offline, source_json_path=src)
    print(json.dumps(audit, indent=2))


if __name__ == "__main__":
    main()
