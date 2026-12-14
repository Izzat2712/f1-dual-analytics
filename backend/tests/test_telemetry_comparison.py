"""Offline selected-lap comparisons through the engineering router."""

from datetime import timedelta
from unittest.mock import patch

from app.analytics.telemetry import analytical_trace, normalize_car_samples
from app.analytics.telemetry_comparison import compare_traces
from app.core import cache
from app.providers import openf1
from test_telemetry import OfflineApiCase, PATH, SPRINT, START, car

COMPARE = PATH.replace("/trace", "/compare")
A, B = "Lewis Hamilton", "Oscar Piastri"


class TelemetryComparison(OfflineApiCase):
    def pair(self, a, b, *, first=None, second=None, **params):
        laps = [dict(SPRINT["laps"][1], lap_duration=1),
                dict(SPRINT["laps"][1], driver_number=81, lap_number=4, lap_duration=1)]
        laps[0].update(first or {})
        laps[1].update(second or {})
        cars = a + [dict(row, driver_number=81) for row in b]
        self.enterContext(patch.dict(SPRINT, laps=laps, car_data=cars))
        return self.get_json(COMPARE, **{"session": "sprint", "driver_a": A, "driver_b": B,
                                        "lap_a": "fast", "lap_b": 4, **params})

    def test_independent_resolution_identical_laps_and_cache(self):
        rows = [car(0), car(.3), car(.8), car(1)]
        result = self.pair(rows, rows)
        self.assertEqual(result["session_key"], 8001)
        self.assertEqual([(result[k]["driver_number"], result[k]["selected_lap"]) for k in "ab"],
                         [(44, 2), (81, 4)])
        self.assertEqual(result["aligned"]["delta_s"], [0, 0, 0])
        self.assertNotIn("samples", result["a"])
        trace = self.get_json(PATH, session="sprint", driver=A, lap=2, representation="analytical")
        self.assertEqual(result["aligned"]["a"]["utc"], [r["utc"] for r in trace["samples"]])
        legacy = self.get_json(PATH, session="sprint", driver=B)
        self.assertNotIn("recorded_lap_s", legacy["lap"])
        self.assertEqual(sum(c.args[0] == "car_data" for c in openf1.fetch_openf1.call_args_list), 2)
        self.assertEqual(len(cache.TELEMETRY_TRACE_CACHE.items()), 2)
        race = self.get_json(COMPARE, driver_a=A, driver_b=B)
        self.assertFalse(race["available"])
        self.assertIsNone(race["session_key"])

    def test_signed_nonzero_start_unequal_totals_and_recorded_difference(self):
        result = self.pair([car(t) for t in (0, .3, .8, 1)],
                           [car(t, 72) for t in (-.1, .1, .4, .9)], second={"lap_duration": .9})
        self.assertEqual(result["aligned"]["estimated_distance_m"], [2, 3, 8])
        self.assertEqual(result["aligned"]["delta_s"], [-.1, -.15, -.4])
        self.assertEqual(result["recorded_delta_s"], -.1)
        self.assertEqual([result[k]["coverage"]["estimated_lap_distance_m"] for k in "ab"], [10, 18])
        reverse = self.get_json(COMPARE, session="sprint", driver_a=B, driver_b=A, lap_b=2)
        self.assertEqual(reverse["aligned"]["delta_s"], [.1, .15, .4])

    def test_linear_step_and_missing_channels(self):
        result = self.pair([car(0, 18, rpm=1000), car(.4, 54, throttle=80, rpm=3000,
                            n_gear=3, brake=100, drs=12), car(.8, 18, throttle=None, n_gear=None, drs=None)],
                           [car(t) for t in (0, .2, .6, .8)])
        a = result["aligned"]["a"]
        self.assertEqual(a["speed"], [18, 36, 54, 36, 18])
        self.assertEqual(a["throttle"], [0, 40, 80, None, None])
        self.assertEqual(a["rpm"][1], 2000)
        self.assertEqual(a["gear"], [0, 0, 3, None, None])
        self.assertEqual(a["brake"], [0, 0, 100, 100, 0])
        self.assertEqual(a["drs_raw"], [8, 8, 12, None, None])
        self.assertEqual(a["drs_state"], ["closed", "closed", "open", "unknown", "unknown"])
        self.assertIsNone(a["utc"][1])
        self.assertEqual(result["aligned"]["delta_s"], [0]*5)

    def test_time_and_speed_gaps_never_restart(self):
        result = self.pair([car(t) for t in (0, .25, .9, 1.2)],
                           [car(0), car(.2), car(.4), car(.5, None), car(.7), car(.9)],
                           first={"lap_duration": 1.5})
        self.assertEqual(result["aligned"]["estimated_distance_m"], [0, 2, 2.5])
        self.assertFalse(result["a"]["coverage"]["complete"])
        self.assertFalse(result["b"]["coverage"]["complete"])
        self.assertEqual(result["b"]["pit_status"], "unverified")

    def test_stationary_distance_has_no_unique_time(self):
        result = self.pair([car(0), car(.2, 0), car(.4, 0), car(.6), car(.8)],
                           [car(0), car(.1), car(.2), car(.4)])
        self.assertEqual(result["aligned"]["a"]["elapsed_s"], [0, None, .6, .8])
        self.assertEqual(result["aligned"]["delta_s"], [0, None, -.4, -.4])
        self.assertEqual(result["overlap"]["delta_points"], 3)

    def test_no_origin_and_known_pit_keep_individual_data(self):
        result = self.pair([car(.1), car(.3)], [car(0), car(.5)], second={"is_pit_in_lap": True})
        self.assertEqual(result["diagnostics"], {"a": "unsupported_origin", "b": "pit_excursion"})
        self.assertIsNone(result["aligned"])
        self.assertEqual(result["recorded_delta_s"], 0)
        self.assertEqual(len(self.get_json(PATH, session="sprint", driver=B,
                                          representation="analytical")["samples"]), 2)

    def test_missing_car_data_keeps_resolved_timing(self):
        result = self.pair([], [car(0), car(.5)], first={"lap_duration": 1.5})
        self.assertEqual(result["reason"], "trace_unavailable")
        self.assertEqual(result["recorded_delta_s"], -.5)
        self.assertIsNone(result["overlap"])

    def test_session_and_provenance_guards_and_2026_exclusion(self):
        window = dict(start=START, end=START + timedelta(seconds=1), session_key=1, pit=False,
                      recorded_lap_s=1, window_source="lap_duration", timing_conflict=False)
        rows = normalize_car_samples([car(0), car(.5)], 2026)
        native = [(START, rows[0]), (START + timedelta(seconds=.5), rows[1])]
        trace = {**window, **analytical_trace(native, window)}
        columns = compare_traces(trace, trace, 2026)["aligned"]["a"]
        self.assertNotIn("drs_raw", columns)
        self.assertNotIn("drs_state", columns)
        other = compare_traces(trace, dict(trace, session_key=2), 2026)
        self.assertEqual(other["reason"], "session_mismatch")
        self.assertIsNone(other["recorded_delta_s"])
        incompatible = dict(trace, provenance=dict(trace["provenance"], distance="sample_progress_pct"))
        self.assertEqual(compare_traces(trace, incompatible, 2026)["reason"], "incompatible_trace")
