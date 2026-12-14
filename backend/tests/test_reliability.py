"""Offline race reliability fixtures and published snapshot route checks."""

import json
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app import season_data
from app.analytics.reliability import build_season_reliability, classify_race_result, summarize
from app.core import cache
from app.main import app
from app.providers import jolpica, openf1
from app.services import season_comparisons, seasons


def result(status, driver="A", team="McLaren", **evidence):
    return {"status": status, "driver": driver, "team": team, **evidence}


def event(round_no, *rows):
    return {
        "round": round_no, "race": f"GP {round_no}", "track": {"name": "Example Circuit"},
        "results": rows, "sprint": [result("Engine", "Sprint Only")],
    }


class ReliabilityAnalyticsTests(unittest.TestCase):
    def test_explicit_outcomes_and_causes(self):
        cases = [
            ("Finished", "finished", True, None),
            ("+6 Laps", "finished", True, None),
            ("Lapped", "finished", True, None),
            ("Gearbox", "mechanical", True, "gearbox"),
            ("Accident", "incident", True, "accident"),
            ("Retired", "unknown_retirement", True, None),
            ("DNF", "unknown_retirement", True, None),
            ("Puncture", "other_retirement", True, "puncture"),
            ("Illness", "other_non_finish", None, None),
            ("DNS", "dns", False, None),
            ("Withdrew", "withdrawal", False, None),
            ("DSQ", "disqualified", None, None),
            ("Ambiguous", "unknown", None, None),
            (None, "unknown", None, None),
        ]
        for status, outcome, started, cause in cases:
            with self.subTest(status=status):
                row = classify_race_result(result(status, grid=3, position=12, time="+-"))
                self.assertEqual((row["outcome"], row["started"], row["retirement_cause"]),
                                 (outcome, started, cause))
        self.assertTrue(classify_race_result(result("DSQ", laps=35))["started"])
        self.assertTrue(classify_race_result(result("Disqualified", time="+2.225"))["started"])
        self.assertIsNone(classify_race_result(result("DNS", laps=2))["started"])
        self.assertEqual(classify_race_result(result(None, time="+2 Laps"))["outcome"], "finished")
        self.assertEqual(classify_race_result(result(None, time="+2.000"))["outcome"], "unknown")

    def test_rate_denominators_and_cause_coverage(self):
        results = [
            result("Finished"), result("+1 Lap"), result("Engine"), result("Collision"), result("Damage"),
            result("Retired"), result("DNS"), result("Withdrew"), result("DSQ", laps=33), result("DSQ"),
            result(None, time="+2.000"), result(None),
        ]
        metrics = summarize([classify_race_result(row) for row in results])
        self.assertEqual((metrics["entries"], metrics["starts"], metrics["finishes"]), (12, 8, 2))
        self.assertEqual(metrics["retirements"], 4)
        self.assertEqual(metrics["mechanical_retirements"], 1)
        self.assertEqual(sum(metrics["outcomes"].values()), 12)
        self.assertEqual(metrics["coverage"], {
            "unknown_starts": 2, "known_outcomes": 10, "finish_rate_starts": 7,
            "known_retirement_causes": 3, "cause_coverage": .75,
        })
        self.assertEqual(metrics["finish_rate"], 2 / 7)
        self.assertEqual(metrics["observed_mechanical_rate"], 1 / 8)

    def test_zero_rates_differ_from_unavailable_rates(self):
        def rates(*statuses):
            return summarize([classify_race_result(result(status)) for status in statuses])

        self.assertIsNone(rates("DNS", None)["finish_rate"])
        self.assertEqual(rates("Accident")["finish_rate"], 0)
        self.assertEqual(rates("Finished")["observed_mechanical_rate"], 0)
        self.assertIsNone(rates("Finished")["coverage"]["cause_coverage"])
        self.assertIsNone(rates("Finished", "Retired")["observed_mechanical_rate"])
        self.assertEqual(rates("Finished", "Retired")["coverage"]["cause_coverage"], 0)

    def test_round_membership_and_power_unit_specific_failures(self):
        snapshot = {"season": 2025, "rounds": [
            event(3, result("Gearbox", "A", "Ferrari"), result("Retired", "B", "Unknown Works")),
            event(1, result("Engine"), result("Electrical", "C", "Williams")),
            event(2, result("Turbo", "B"), result("Hydraulics", "A", "Ferrari")),
        ]}
        data = build_season_reliability(snapshot)
        self.assertEqual([entry["round"] for entry in data["rounds"]], [1, 2, 3])
        self.assertEqual(data["rounds"][1]["track"]["name"], "Example Circuit")
        self.assertEqual([(row["driver"], row["constructor"], row["status"])
                          for row in data["rounds"][1]["entries"]],
                         [("B", "McLaren", "Turbo"), ("A", "Ferrari", "Hydraulics")])
        self.assertEqual({row["name"]: row["entries"] for row in data["drivers"]}, {"A": 3, "B": 2, "C": 1})
        self.assertEqual({row["name"]: row["entries"] for row in data["constructors"]},
                         {"McLaren": 2, "Ferrari": 2, "Williams": 1, "Unknown Works": 1})
        units = {row["name"]: row for row in data["power_units"]}
        self.assertEqual(units["Mercedes"]["starts"], 3)
        self.assertEqual(units["Mercedes"]["power_unit_failures"], 2)
        self.assertEqual(units["Mercedes"]["electrical_retirements"], 1)
        self.assertEqual(units["Ferrari"]["mechanical_retirements"], 2)
        self.assertEqual(units["Ferrari"]["power_unit_failures"], 0)
        self.assertEqual(units[None]["outcomes"]["unknown_retirement"], 1)


class ReliabilityRouteTests(unittest.TestCase):
    def setUp(self):
        self.client = TestClient(app)
        self.enterContext(patch.object(cache, "RELIABILITY_CACHE", cache.TTLCache(8, 900)))
        for module, name in (
            (jolpica, "fetch"), (openf1, "fetch_openf1"), (season_data, "urlopen"),
            (seasons, "apply_live_round_overlay"),
        ):
            self.enterContext(patch.object(module, name, side_effect=AssertionError("Published snapshots only")))

    def test_revision_invalidation_and_season_validation(self):
        directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.object(season_data, "DATA_DIR", Path(directory)))
        reader = self.enterContext(patch.object(season_comparisons, "read_season_snapshot",
                                                wraps=season_data.read_season_snapshot))
        path = season_data.season_file(2025)
        fixture = {"season": 2025, "rounds": [event(1, result("Retired"))], "generated_from": "offline fixture"}
        path.write_text(json.dumps(fixture), encoding="utf-8")
        url = "/api/casual/reliability?season=2025"
        initial = self.client.get(url)
        self.assertEqual(initial.status_code, 200)
        self.assertEqual(initial.json()["generated_from"], "offline fixture")
        self.assertEqual(self.client.get(url).json(), initial.json())
        self.assertEqual(reader.call_count, 1)
        fixture["rounds"].append(event(2, result("Finished", "B")))
        path.write_text(json.dumps(fixture), encoding="utf-8")
        refreshed = self.client.get(url).json()
        self.assertNotEqual(initial.json()["snapshot_revision"], refreshed["snapshot_revision"])
        self.assertEqual(refreshed["overall"]["finish_rate"], .5)
        self.assertEqual(reader.call_count, 2)
        self.assertEqual(self.client.get("/api/casual/reliability?season=1900").status_code, 400)
        self.assertEqual(self.client.get("/api/casual/reliability?season=abc").status_code, 422)

    def test_published_data_reconciles_with_no_provider_calls(self):
        for season in season_data.SUPPORTED_SEASONS:
            with self.subTest(season=season):
                response = self.client.get("/api/casual/reliability", params={"season": season})
                self.assertEqual(response.status_code, 200)
                data = response.json()
                overall = data["overall"]
                self.assertEqual(data["scope"], "race")
                self.assertEqual(data["source"], "published_season_snapshot")
                self.assertEqual(data["generated_from"], season_data.BASE)
                self.assertTrue(data["snapshot_revision"])
                self.assertGreater(overall["starts"], 0)
                self.assertEqual(overall["entries"], sum(len(r["entries"]) for r in data["rounds"]))
                self.assertEqual(overall["entries"], sum(overall["outcomes"].values()))
                for group in ("drivers", "constructors", "power_units"):
                    self.assertEqual(overall["entries"], sum(row["entries"] for row in data[group]))
                if season in {2025, 2026}:
                    self.assertGreater(overall["outcomes"]["unknown_retirement"], 0)
                    self.assertIsNone(overall["observed_mechanical_rate"])
