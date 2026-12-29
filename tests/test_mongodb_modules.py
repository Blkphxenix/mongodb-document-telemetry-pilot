"""
Automated verification & privacy-hygiene test suite for mongodb-document-telemetry-pilot.

Run with:
    python -m unittest discover -s tests -v
"""

from __future__ import annotations

import importlib.util
import re
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_module(name: str, rel_path: str):
    mod_path = REPO_ROOT / rel_path
    spec = importlib.util.spec_from_file_location(name, mod_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestMongoDBPortfolioModules(unittest.TestCase):
    def test_module_01_schema_crud_and_aggregation(self) -> None:
        m1 = _load_module(
            "mod01_iot",
            "modules/01-iot-sensor-crud-and-aggregation/run_iot_telemetry_lab.py",
        )

        # Negative schema validation check
        with self.assertRaises(ValueError):
            m1.validate_sensor_document(
                {
                    "sensor_id": "INVALID_ID",
                    "tipo": "Temperatura",
                    "valor": 25.0,
                    "ubicacion": {"ciudad": "Madrid"},
                    "timestamp": "2026-03-01T00:00:00Z",
                    "tags": ["interno"],
                }
            )

        audit = m1.run_pipeline(force_offline=True)
        self.assertEqual(audit["initial_seed_documents"], 140)
        self.assertEqual(audit["final_collection_documents"], 137)
        self.assertEqual(audit["op03_update_pressure_to_hpa_modified"], 22)
        self.assertEqual(audit["op04_delete_decommissioned_count"], 5)
        self.assertEqual(audit["op08_unset_lisboa_coordinates_modified"], 27)
        self.assertAlmostEqual(
            audit["luminosidad_mean_after_inc"] - audit["luminosidad_mean_before_inc"],
            5.0,
            places=2,
        )

    def test_module_02_orders_migration_and_bson_typing(self) -> None:
        m2 = _load_module(
            "mod02_orders",
            "modules/02-relational-to-document-orders/pymongo_orders_pipeline.py",
        )
        audit = m2.run_pipeline(force_offline=True)
        self.assertEqual(audit["total_documents_ingested"], 1615)
        self.assertEqual(audit["typed_query_order_status_int_3"], 45)
        self.assertEqual(audit["typed_query_order_status_str_3"], 0)
        self.assertEqual(audit["partition_delete_store_1_count"], 348)
        self.assertEqual(audit["remaining_after_store_1_delete"], 1267)
        self.assertAlmostEqual(audit["overall_late_sla_breach_pct"], 31.7, places=1)

    def test_module_03_api_etl_idempotency_and_flattening(self) -> None:
        m3 = _load_module(
            "mod03_api",
            "modules/03-rest-api-pymongo-pandas-etl/api_to_mongodb_etl.py",
        )
        audit = m3.run_pipeline(live_api=False, force_offline=True)
        self.assertEqual(audit["raw_payloads_extracted"], 36)
        self.assertEqual(audit["upserted_unique_documents"], 36)
        self.assertEqual(audit["collection_count_after_duplicate_replay"], 36)
        self.assertEqual(audit["flattened_dataframe_shape"], [36, 18])

        pika = audit["pikachu_verification"]
        self.assertEqual(pika["id_poke"], 25)
        self.assertEqual(pika["altura_m"], 0.4)
        self.assertEqual(pika["peso_kg"], 6.0)
        self.assertEqual(pika["tipos"], ["electric"])

    def test_privacy_hygiene_no_personal_or_machine_identifiers(self) -> None:
        """Ensures no personal emails, student IDs, phone numbers, or local user paths exist."""
        forbidden_patterns = {
            "personal_email": re.compile(r"[a-zA-Z0-9_.+-]+@(?:gmail|hotmail|outlook|yahoo|itla\.edu)\.[a-z.]+", re.I),
            "academic_id": re.compile(r"\b202[0-6]\s*[-–]\s*\d{4}\b"),
            "local_user_path": re.compile(r"(?:[A-Za-z]:\\Users\\|/Users/|/home/)[A-Za-z0-9._-]+", re.I),
            "dr_phone_number": re.compile(r"\+?1?[\s.-]?\((?:809|829|849)\)[\s.-]?\d{3}[\s.-]?\d{4}"),
        }
        text_exts = {".py", ".js", ".sql", ".md", ".json", ".csv", ".txt", ".yml", ".yaml"}

        for path in REPO_ROOT.rglob("*"):
            if not path.is_file() or ".git" in path.parts or "__pycache__" in path.parts:
                continue
            if path.suffix.lower() not in text_exts:
                continue
            content = path.read_text(encoding="utf-8", errors="ignore")
            rel = path.relative_to(REPO_ROOT)
            for label, pat in forbidden_patterns.items():
                match = pat.search(content)
                self.assertIsNone(
                    match,
                    f"Privacy guard triggered ({label}) in {rel}: {match.group(0) if match else ''}",
                )


if __name__ == "__main__":
    unittest.main()
