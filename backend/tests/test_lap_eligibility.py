"""Illustrative offline lap fixtures only. No provider or published race data."""

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.analytics.eligibility import evaluate_laps


def lap(**changes):
    return {
        "driver_id": "fixture", "session_id": "example", "session_kind": "race",
        "lap": 4, "lap_us": 90_000_000, "track_status": ["green"], "conditions": "dry",
        "pit_in": False, "pit_out": False, "accurate": True, "generated": False,
        "deleted": False, "reconstructed": False, "source": "fixture",
        **changes,
    }


class LapEligibilityTests(unittest.TestCase):
    def test_recorded_durations_and_strict_json(self):
        values = [90_000_000, 800_000_000, None, 0, -1, float("nan"), float("inf"), False]
        result = evaluate_laps([{"lap_us": v} for v in values], "recorded")
        self.assertEqual((result["available"], result["included"], result["excluded"]), (8, 2, 6))
        self.assertEqual([d["reasons"][0] for d in result["decisions"]],
                         ["eligible"] * 2 + ["missing_duration"] + ["invalid_duration"] * 5)
        json.dumps(result, allow_nan=False)

    def test_provenance_and_invalidity(self):
        rows = [lap(deleted=True), lap(accurate=False), lap(generated=True),
                lap(reconstructed=True), lap(valid=False), lap(position_source="reconstructed")]
        result = evaluate_laps(rows, "recorded")
        self.assertEqual([d["reasons"] for d in result["decisions"]], [
            ["deleted_lap"], ["inaccurate_lap"], ["generated_lap"],
            ["reconstructed_timing"], ["invalid_lap"], ["eligible"],
        ])

    def test_policy_boundaries_and_opening_laps(self):
        rows = [lap(lap=1), lap(lap=1, session_kind="sprint"), lap(pit_in_us=0),
                lap(pit_out=True), lap(track_status=None), lap(pit_in=None), lap()]
        for policy, count in (("recorded", 7), ("timing_only", 3), ("representative", 1)):
            result = evaluate_laps(rows, policy)
            self.assertEqual(result["included"], count)
            self.assertEqual(result["coverage"], {"green": 6, "dry": 7, "pit_known": 6})
            self.assertIn("unknown_pit_coverage", result["quality_warnings"])
            self.assertIn("unknown_track_status", result["quality_warnings"])
        self.assertEqual([d["reasons"][0] for d in result["decisions"]], [
            "opening_lap", "opening_lap", "pit_in_lap", "pit_out_lap",
            "unknown_track_status", "unknown_pit_coverage", "eligible",
        ])

    def test_interruptions_and_overlapping_exclusions(self):
        rows = [lap(track_status=["green", status]) for status in
                ("safety_car", "virtual_safety_car", "red_flag", "yellow_flag")]
        rows.append(lap(lap=1, pit_out=True, track_status=["red_flag", "red_flag"]))
        self.assertEqual(evaluate_laps(rows, "recorded")["included"], 5)
        for policy in ("timing_only", "representative"):
            result = evaluate_laps(rows, policy)
            self.assertEqual(result["status"], "no_eligible_laps")
            self.assertEqual(result["excluded"], 5)
            self.assertEqual(result["coverage"]["red_flag"], 2)
            self.assertEqual(result["decisions"][-1]["reasons"], ["opening_lap", "pit_out_lap", "red_flag"])

    def test_missing_evidence_never_downgrades(self):
        rows = [lap(track_status=[], quality_warnings=["limited_source"]), lap(pit_out=None),
                lap(conditions=None), lap(accurate=None), lap(track_status=["unmapped"])]
        result = evaluate_laps(rows, "representative")
        self.assertEqual(result["policy"], "representative")
        self.assertEqual(result["status"], "insufficient_coverage")
        self.assertEqual(result["uncertainty_counts"]["unknown_track_status"], 2)
        self.assertIn("limited_source", result["quality_warnings"])
        self.assertEqual(evaluate_laps(rows, "timing_only")["included"], 5)
        with self.assertRaises(ValueError):
            evaluate_laps(rows, "other")

    def test_conditions_and_stint_evidence(self):
        dry = lap(stint=1, compound="MEDIUM", tyre_age_laps=0)
        wet = lap(stint=2, compound="INTERMEDIATE", tyre_age_laps=3, conditions="wet")
        rows = [dry, wet, dict(dry, stint=None), dict(dry, compound="UNKNOWN"),
                dict(dry, tyre_age_laps=None), dict(dry, compound="WET")]
        result = evaluate_laps(rows, "clean_stint", conditions="dry")
        self.assertEqual([d["reasons"][0] for d in result["decisions"]], [
            "eligible", "incompatible_conditions", "missing_stint", "unknown_compound",
            "unknown_tyre_age", "incompatible_tyres",
        ])
        self.assertEqual(evaluate_laps(rows, "clean_stint", conditions="wet")["included"], 1)
        self.assertEqual(evaluate_laps(rows, "representative", conditions="dry")["included"], 5)
        self.assertIsNone(rows[4]["tyre_age_laps"])

    def test_qualifying_requires_supported_attempt(self):
        attempt = lap(session_kind="qualifying", timed_attempt=True, lap=1)
        rows = [attempt, dict(attempt, session_kind="fp1"), dict(attempt, timed_attempt=False),
                dict(attempt, timed_attempt=None), dict(attempt, deleted=None)]
        result = evaluate_laps(rows, "qualifying")
        self.assertEqual([d["reasons"][0] for d in result["decisions"]], [
            "eligible", "unsupported_session", "not_timed_attempt", "unknown_timed_attempt", "unknown_deleted",
        ])

    def test_empty_collection(self):
        result = evaluate_laps([], "recorded")
        self.assertEqual(result["status"], "insufficient_coverage")
        self.assertEqual(result["decisions"], [])
        self.assertEqual((result["available"], result["included"], result["excluded"]), (0, 0, 0))
