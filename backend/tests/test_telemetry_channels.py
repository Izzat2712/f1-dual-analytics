"""Offline native channel analytics and selected-trace integration."""

from datetime import datetime, timedelta
from unittest.mock import patch

from app.analytics.telemetry import analytical_trace, normalize_car_samples
from app.analytics.telemetry_channels import channel_analysis
from app.providers import openf1
from app.services.telemetry import _lap_window
from test_telemetry import OfflineApiCase, PATH, SPRINT, START, car


def analyze(cars, season=2025, duration=1):
    window = dict(start=START, end=START + timedelta(seconds=duration), window_source="lap_duration",
                  timing_conflict=False, pit=False, session_key=8001, driver_number=44, selected_lap=2)
    rows = normalize_car_samples(cars, season)
    native = [(datetime.fromisoformat(c["date"]), r) for c, r in zip(cars, rows)]
    return channel_analysis({**window, **analytical_trace(native, window, include_context=True)})["channels"]


def exposure(channel):
    return {e["state"]: e["seconds"] for e in channel["exposure"]}


class NativeChannels(OfflineApiCase):
    def test_irregular_boundary_brackets_and_braking(self):
        brake = analyze([car(-.1), car(.1, 108, brake=100), car(.3, 90, brake=100),
                         car(.7, 72), car(1.1, brake=100)])["brake"]
        self.assertTrue(brake["complete"])
        self.assertEqual(brake["valid_samples"], 3)
        self.assertEqual(exposure(brake), {"on": .6, "off": .4})
        self.assertEqual(brake["exposure"][0]["pct"], 60)
        event, = brake["events"]
        self.assertTrue(event["complete"])
        self.assertEqual(event["start"]["utc"], car(.1)["date"])
        self.assertAlmostEqual(event["start"]["estimated_distance_m"], 2.5)
        self.assertEqual(event["supported_s"], .6)
        self.assertEqual(event["speed_reduction_kmh"], 36)

    def test_interrupted_braking_and_elapsed_fallback(self):
        brake = analyze([car(0), car(.1, brake=100), car(.2, brake=100), car(.3, brake=None),
                         car(.4, None, brake=100), car(.6), car(.8, brake=100), car(1)])["brake"]
        self.assertFalse(brake["complete"])
        self.assertEqual(brake["valid_s"], .8)
        self.assertEqual(brake["counts"], {"application": 2, "release": 1})
        first, resumed, tail = brake["events"]
        self.assertEqual((first["end_reason"], resumed["start_reason"]), ("missing", "missing"))
        self.assertIsNone(resumed["speed_reduction_kmh"])
        self.assertEqual(tail["end_reason"], "lap_end")
        self.assertEqual(tail["start"]["elapsed_s"], .8)
        self.assertIsNone(tail["start"]["estimated_distance_m"])
        self.assertFalse(any(e["complete"] for e in brake["events"]))

    def test_throttle_bands_hysteresis_and_missing_gear(self):
        channels = analyze([car(t, throttle=v, n_gear=None) for t, v in
                            [(0, 2), (.1, 5), (.2, 3), (.4, 5), (.5, 98), (.9, 2), (1, 0)]])
        throttle = channels["throttle"]
        self.assertEqual(exposure(throttle), {"off": .2, "partial": .4, "full": .4})
        self.assertEqual([e["elapsed_s"] for e in throttle["events"]], [.1, .9])
        self.assertIsNone(channels["gear"]["exposure"])
        self.assertEqual(exposure(channels["brake"])["off"], 1)

    def test_gear_jumps_and_time_gap(self):
        channels = analyze([car(t, n_gear=g, brake=100) for t, g in
                            [(0, 0), (.1, 1), (.2, 4), (.81, 2), (.91, 1), (1, 1)]])
        gear = channels["gear"]
        self.assertEqual(exposure(gear), {0: .1, 1: .19, 2: .1})
        self.assertEqual(gear["counts"], {"upshift": 2, "downshift": 1, "multi_gear": 1})
        self.assertEqual(gear["events"][1]["to"], 4)
        self.assertAlmostEqual(gear["exposure"][0]["pct"], 100 * .1 / .39)
        first, last = channels["brake"]["events"]
        self.assertEqual((first["start_reason"], first["end_reason"], last["start_reason"]),
                         ("lap_start", "gap", "gap"))
        self.assertEqual(channels["brake"]["counts"]["application"], 0)

    def test_drs_classification_and_season(self):
        cars = [car(t, drs=v) for t, v in [(0, 8), (.1, 10), (.3, 12), (.4, 1),
                                           (.5, 9), (.6, 14), (.9, 8), (1, 8)]]
        drs = analyze(cars)["drs"]
        self.assertEqual(drs["codes"][0]["state"], "eligible")
        self.assertEqual(drs["valid_samples"], 6)
        self.assertEqual(drs["valid_s"], .8)
        self.assertEqual(drs["exposure"][0]["pct"], 75)
        self.assertEqual(drs["counts"], {"activation": 1, "deactivation": 2})
        self.assertEqual([e["complete"] for e in drs["events"]], [True, False])
        self.assertEqual(analyze(cars, 2026)["drs"]["reason"], "unsupported")

    def test_singleton_has_no_duration(self):
        brake = analyze([car(.1, brake=100)])["brake"]
        self.assertFalse(brake["available"])
        self.assertIsNone(brake["counts"])
        self.assertIsNone(brake["events"][0]["supported_s"])

    def test_profile_evidence(self):
        def decision(**fields):
            row = dict(session_key=8, driver_number=44, lap_number=2, lap_duration=90)
            row.update(fields)
            return _lap_window([row], 8, 44, row["lap_number"], "sprint")["eligibility"]

        self.assertEqual(decision(), dict(timing_only=True, representative=False, conditions=None))
        for fields in (dict(lap_number=1), dict(lap_duration=None), dict(is_pit_in_lap=True),
                       dict(pit_out=True), dict(track_status=["yellow_flag"]), dict(deleted=True)):
            self.assertFalse(decision(**fields)["timing_only"])
        self.assertTrue(decision(accurate=True, generated=False, deleted=False, reconstructed=False,
                                 pit_in=False, pit_out=False, track_status=["green"],
                                 conditions="dry")["representative"])

    def test_next_pit_exit_excludes_profile(self):
        lap = dict(session_key=8, driver_number=44, lap_number=2, lap_duration=90)
        following = dict(lap, lap_number=3, is_pit_out_lap=True)
        window = _lap_window([lap, following], 8, 44, 2, "race")
        self.assertFalse(window["eligibility"]["timing_only"])

    def test_channels_reuse_unaligned_selection(self):
        driver = "Lewis Hamilton"
        lap = dict(SPRINT["laps"][1], lap_duration=1)
        with patch.dict(SPRINT, laps=[lap], car_data=[car(.1), car(.5, brake=100), car(.8)]):
            pair = self.get_json(PATH.replace("/trace", "/compare"), session="sprint",
                                 driver_a=driver, driver_b=driver)
            self.assertFalse(pair["available"])
            result = self.get_json(PATH, session="sprint", driver=driver, lap=2, representation="channels")
            trace = self.get_json(PATH, session="sprint", driver=driver, representation="analytical")
        self.assertEqual(result["lap"]["selected_lap"], 2)
        self.assertEqual(result["lap"]["pit_status"], "unverified")
        self.assertTrue(result["channels"]["brake"]["available"])
        self.assertTrue(result["lap"]["eligibility"]["timing_only"])
        self.assertEqual(result["lap"]["speed_kmh"], trace["stats"]["speed"])
        self.assertNotIn("samples", result)
        self.assertNotIn("_context", trace)
        self.assertEqual(sum(c.args[0] == "car_data" for c in openf1.fetch_openf1.call_args_list), 1)
