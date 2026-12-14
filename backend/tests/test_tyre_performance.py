"""Offline tyre performance contracts using the existing sprint fixture."""

import os
from unittest.mock import patch

from test_api_contracts import OfflineApiCase, PROVIDERS
from app.core import cache
from app.providers import openf1
from app.services import historical

PATH = "/api/engineering/tyre-strategy/2"
SPRINT = PROVIDERS["openf1_sprint"]


def lap(car, n, seconds=90, **fields):
    return dict(driver_number=car, lap_number=n, lap_duration=seconds, **fields)


def timed(car, n, minute):
    return lap(car, n, date_start=f"2025-03-22T03:{minute:02d}:00Z")


def event(minute, message, **fields):
    return dict(date=f"2025-03-22T03:{minute:02d}:00Z", message=message, lap_number=8, **fields)


class TyrePerformanceTests(OfflineApiCase):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.dict(SPRINT, pit=[], race_control=[]))
        self.enterContext(patch.dict(os.environ, HISTORICAL_DATASET_ROOT="unused"))
        os.environ.pop("HISTORICAL_DATASETS_ENABLED", None)

    def analysis(self, **params):
        return self.get_json(PATH, session="sprint", performance=True, **params)["performance"]

    def test_opt_in_reuse_and_session_isolation(self):
        self.assertIsNone(historical.open_session(2025, 2, "sprint"))
        legacy = self.get_json(PATH, session="sprint")
        self.assertNotIn("performance", legacy)
        self.assertFalse(any(c.args[0] == "race_control" for c in openf1.fetch_openf1.call_args_list))
        self.get_json("/api/engineering/race-pace/2", session="sprint")
        self.get_json("/api/engineering/race-control/2", session="sprint")
        openf1.fetch_openf1.reset_mock()
        extended = self.get_json(PATH, session="sprint", performance=True)
        data = extended.pop("performance")
        self.assertEqual(legacy, extended)
        self.assertEqual(data["policy"], "timing_only")
        self.assertEqual(data["race_control"]["availability"], "empty")
        self.assertEqual(self.analysis(), data)
        self.assertGreater(self.analysis(policy="recorded")["included"], data["included"])
        self.assertEqual(len(cache.TYRE_PERFORMANCE_CACHE.items()), 2)
        openf1.fetch_openf1.assert_not_called()
        race = self.get_json(PATH, policy="timing_only")
        self.assertEqual(race["performance"]["compounds"], [])
        self.get_json(PATH, status=400, conditions="wet")
        self.get_json(PATH, status=422, policy="representative")

    def test_age_spacing_slopes_and_compound(self):
        a, b = SPRINT["stints"][:2]
        SPRINT["stints"] = [dict(a, tyre_age_at_start=0), dict(b, tyre_age_at_start=4)]
        SPRINT["laps"] = [lap(car, n, 90 + sign * n) for car, sign in [(44, 1), (81, -1)]
                          for n in [1, 2, 3, 5, 6, 9]]
        data = self.analysis()
        a, b = [d["stints"][0] for d in data["drivers"][:2]]
        self.assertEqual((a["fresh"], a["start_age_laps"], a["boundary_source"]), (True, 0, "recorded"))
        self.assertEqual((b["fresh"], b["start_age_laps"]), (False, 4))
        self.assertEqual([p["tyre_age_laps"] for p in b["laps"]], [4, 5, 6, 8, 9, 12])
        self.assertEqual((a["available"], a["included"], a["excluded"]), (6, 5, 1))
        self.assertEqual((a["trend"]["range"], a["trend"]["samples"]), ([1, 8], 5))
        self.assertTrue(a["trend"]["sparse"])
        self.assertEqual((a["trend"]["slope_s_per_lap"], b["trend"]["slope_s_per_lap"]), (1, -1))
        self.assertEqual(a["summary"]["median_pace_s"], 95)
        self.assertEqual(a["summary"]["consistency_iqr_s"], 3)
        compound = next(c for c in data["compounds"] if c["compound"] == "MEDIUM")
        self.assertEqual((compound["stints"], compound["drivers"], compound["included"]), (2, 2, 10))
        self.assertEqual((compound["median_pace_s"], compound["age_range"]), (90, [1, 12]))
        self.assertEqual(compound["trends"]["tyre_age_laps"]["median_s_per_lap"], 0)

    def test_relative_axis_gap_unknown_and_minimum(self):
        SPRINT["stints"] = [dict(SPRINT["stints"][0], lap_start=3, lap_end=7, compound=None)]
        SPRINT["laps"] = [lap(44, n) for n in range(2, 12)]
        gap, stint, tail = self.analysis()["drivers"][0]["stints"]
        self.assertEqual((gap["boundary_source"], stint["boundary_source"]), ("derived", "recorded"))
        self.assertEqual(stint["compound"], "UNKNOWN")
        self.assertIsNone(stint["fresh"])
        self.assertIsNone(stint["laps"][0]["tyre_age_laps"])
        self.assertEqual((stint["trend"]["axis"], stint["trend"]["range"]), ("stint_lap", [1, 5]))
        self.assertEqual(stint["trend"]["slope_s_per_lap"], 0)
        self.assertEqual(stint["summary"]["std_dev_s"], 0)
        self.assertIsNone(tail["trend"]["slope_s_per_lap"])
        self.assertIsNone(gap["summary"]["consistency_iqr_s"])

    def test_pits_invalid_and_strict_coverage(self):
        SPRINT["pit"] = [dict(driver_number=44, lap_number=2)]
        SPRINT["laps"] = [lap(44, 2), lap(44, 3, is_pit_out_lap=True), lap(44, 4, deleted=True),
                          lap(44, 5, generated=True), lap(44, 6), lap(44, 7, valid=False)]
        stint = self.analysis()["drivers"][0]["stints"][0]
        self.assertEqual(stint["included"], 1)
        self.assertEqual([r["reasons"] for r in stint["laps"]], [
            ["pit_in_lap"], ["pit_out_lap"], ["deleted_lap"], ["generated_lap"], [], ["invalid_lap"]])
        strict = self.analysis(policy="clean_stint")["drivers"][0]["stints"][0]
        self.assertEqual((strict["status"], strict["included"]), ("insufficient_coverage", 0))
        self.assertIsNone(strict["summary"]["median_pace_s"])
        self.assertIn("unknown_track_status", strict["laps"][4]["reasons"])
        self.assertFalse(any(c.args[0] == "race_control" for c in openf1.fetch_openf1.call_args_list))

    def test_timestamp_overlap_lapped_car_local_flag_and_open_end(self):
        SPRINT["laps"] = [timed(44, 8, 4), timed(44, 9, 6), timed(81, 7, 4), timed(81, 8, 6),
                          timed(81, 9, 8), timed(81, 10, 10), lap(81, 11)]
        SPRINT["race_control"] = [
            event(5, "SAFETY CAR DEPLOYED"), event(6, "SAFETY CAR ENDED"),
            event(6, "YELLOW", scope="Sector", sector=2, flag="YELLOW"),
            event(7, "RED FLAG", flag="RED", session_key=-1), event(8, "VSC DEPLOYED")]
        data = self.analysis()
        a, b = [d["stints"][0] for d in data["drivers"][:2]]
        self.assertEqual([p["included"] for p in a["laps"]], [False, True])
        self.assertEqual([p["included"] for p in b["laps"]], [False, True, False, True, True])
        self.assertEqual(b["laps"][0]["reasons"], ["safety_car"])
        sc, vsc = data["race_control"]["interruptions"]
        self.assertEqual(b["laps"][0]["interruption_ids"], [sc["start_event_id"]])
        self.assertIsNone(vsc["end_timestamp"])
        self.assertNotIn("start_utc", b["laps"][-1])
        self.assertEqual(self.analysis(policy="recorded")["included"], 7)

    def test_stint_only_overlap_and_short_sample(self):
        SPRINT["laps"] = [timed(44, n, t) for n, t in [(2, 2), (3, 4), (7, 12), (8, 14)]]
        SPRINT["race_control"] = [event(6, "RED FLAG", flag="RED"), event(10, "SESSION RESUMED")]
        data = self.analysis()
        stint = data["drivers"][0]["stints"][0]
        self.assertEqual(stint["included"], 4)
        self.assertEqual(stint["trend"]["samples"], 4)
        self.assertIsNone(stint["trend"]["slope_s_per_lap"])
        self.assertEqual(len(stint["interruption_ids"]), 1)
        self.assertFalse(any("interruption_ids" in p for p in stint["laps"]))

    def test_condition_and_compound_matching_inputs(self):
        SPRINT["stints"] = [dict(s, tyre_age_at_start=0) for s in SPRINT["stints"]]
        flags = dict(accurate=True, deleted=False, generated=False, reconstructed=False,
                     track_status=["green"], pit_in=False, pit_out=False)
        SPRINT["laps"] = [lap(44, 2, 89, conditions="dry", **flags), lap(44, 3, conditions="dry", **flags),
                          lap(81, 2, 90, conditions="dry", **flags), lap(81, 3, conditions="wet", **flags)]
        self.assertEqual(self.analysis(policy="clean_stint")["included"], 0)
        data = self.analysis(policy="clean_stint", conditions="dry")
        a, b = [d["stints"][0] for d in data["drivers"][:2]]
        self.assertIn("incompatible_tyres", b["laps"][1]["reasons"])

        def by_age(stint):
            return {p["tyre_age_laps"]: p["lap_time_s"] for p in stint["laps"] if p["included"]}

        left, right = by_age(a), by_age(b)
        self.assertEqual([left[k] - right[k] for k in left.keys() & right.keys()], [-1])
        self.assertFalse(data["availability"]["trends"])
