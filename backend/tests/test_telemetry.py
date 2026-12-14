"""Selected-lap tests use only the Stage 1 offline provider harness."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from io import BytesIO
from threading import Event
from unittest.mock import Mock, patch
import time

from fastapi import HTTPException

from test_api_contracts import OfflineApiCase, PROVIDERS
from app.analytics.telemetry import analytical_trace, normalize_car_samples
from app.analytics.telemetry_comparison import compare_traces
from app.analytics.telemetry_spatial import normalize_locations, spatial_analysis
from app.analytics.telemetry_windows import window_analysis
from app.core import cache
from app.providers import openf1
from app.providers.transport import ProviderError, read_json, request_scope
from app.services import telemetry

START = datetime(2025, 3, 22, 3, 1, 39, tzinfo=timezone.utc)
SPRINT = PROVIDERS["openf1_sprint"]
PATH = "/api/engineering/telemetry/2/trace"


def car(t, speed=36, **extra):
    return dict({"driver_number": 44, "date": (START + timedelta(seconds=t)).isoformat(),
                 "speed": speed, "throttle": 0, "n_gear": 0, "brake": 0, "drs": 8}, **extra)


class SelectedTelemetry(OfflineApiCase):
    def trace(self, cars, *, duration=1, laps=None, **params):
        lap = dict(SPRINT["laps"][1], lap_duration=duration)
        with patch.dict(SPRINT, car_data=cars, laps=laps or [lap]):
            return self.get_json(PATH, **{"driver": "Lewis Hamilton", "session": "sprint",
                                          "representation": "analytical", **params})

    def test_irregular_constant_and_boundary_context(self):
        response = self.trace([car(.8), car(.2), car(-.1), car(.35), car(1.1)])
        self.assertEqual(response["session_key"], 8001)
        self.assertEqual(response["driver_number"], 44)
        self.assertEqual(response["lap"]["selected"], 2)
        rows = response["samples"]
        self.assertEqual([row["elapsed_s"] for row in rows], [.2, .35, .8])
        self.assertEqual(rows[0]["utc"], car(.2)["date"])
        for row in rows:
            self.assertAlmostEqual(row["estimated_distance_m"], 10*row["elapsed_s"])
        self.assertTrue(response["boundaries"]["approximate"])
        self.assertTrue(response["coverage"]["complete"])
        self.assertAlmostEqual(response["coverage"]["estimated_lap_distance_m"], 10)
        self.assertEqual(rows[0]["drs_state"], "closed")
        self.assertEqual(rows[0]["drs_raw"], 8)

    def test_variable_speed_duplicate_and_stationary_plateau(self):
        response = self.trace([car(0, 0), car(.2, 0), car(.2, 0), car(.5, 72), car(1, 36)])
        self.assertEqual([r["estimated_distance_m"] for r in response["samples"]], [0, 0, 3])
        self.assertEqual(response["coverage"]["duplicates"], 1)
        self.assertEqual(response["coverage"]["estimated_lap_distance_m"], 10.5)
        self.assertEqual(response["stats"]["gear"]["avg"], 0)

    def test_conflicts_and_invalid_speed_leave_other_channels(self):
        response = self.trace([car(0), car(.1), car(.1, 72), car(.2, -1), car(.3, None),
                               car(.4, 500), car(.5, brake=60), car(.7), car(1)])
        rows = response["samples"]
        self.assertEqual(response["coverage"]["conflicts"], 1)
        self.assertEqual([row["speed"] for row in rows[1:5]], [None]*4)
        self.assertIsNone(rows[5]["brake"])
        self.assertEqual(rows[1]["throttle"], 0)
        self.assertFalse(response["coordinates"]["estimated_distance_m"])
        self.assertTrue(response["coordinates"]["elapsed_s"])
        self.assertIsNone(rows[-1]["estimated_distance_m"])
        self.assertAlmostEqual(rows[-1]["segment_distance_m"], 2)

    def test_gap_stops_absolute_distance(self):
        result = self.trace([car(0), car(.25), car(.9), car(1.2), car(1.5)], duration=1.5)
        coverage = result["coverage"]
        self.assertEqual(len(coverage["segments"]), 2)
        self.assertEqual(coverage["distance_gaps"][0]["reason"], "time_gap")
        self.assertTrue(result["samples"][2]["break_before"])
        self.assertIsNone(result["samples"][-1]["estimated_distance_m"])
        self.assertIsNone(coverage["estimated_lap_distance_m"])

    def test_no_boundary_extrapolation(self):
        result = self.trace([car(.01), car(.5), car(.99)])
        self.assertFalse(result["coverage"]["start_supported"])
        self.assertFalse(result["coverage"]["end_supported"])
        self.assertTrue(all(r["estimated_distance_m"] is None for r in result["samples"]))

    def test_next_start_without_duration_and_interpolated_speeds(self):
        laps = [dict(SPRINT["laps"][1], lap_duration=None),
                dict(SPRINT["laps"][1], date_start=car(1)["date"], lap_number=3)]
        result = self.trace([car(-.2, 0), car(.2, 36), car(.8, 36), car(1.2, 0)], laps=laps, lap=2)
        self.assertEqual(result["boundaries"]["end_source"], "next_lap_start")
        self.assertAlmostEqual(result["samples"][0]["estimated_distance_m"], 1.5)
        self.assertAlmostEqual(result["coverage"]["estimated_lap_distance_m"], 9)

    def test_pit_and_next_start_cap(self):
        laps = [dict(SPRINT["laps"][1], lap_duration=2),
                dict(SPRINT["laps"][1], date_start=car(1)["date"], lap_number=3,
                     is_pit_out_lap=True, lap_duration=None)]
        result = self.trace([car(0), car(.5), car(1), car(1.1)], laps=laps, lap=2)
        self.assertTrue(result["coverage"]["pit"])
        self.assertTrue(result["coverage"]["timing_conflict"])
        self.assertEqual(len(result["samples"]), 2)
        self.assertFalse(result["coordinates"]["estimated_distance_m"])

    def test_normalized_pit_evidence_preserves_elapsed_inspection(self):
        lap = dict(session_key=8001, driver_number=44, lap_number=2, date_start=car(0)["date"],
                   lap_duration=1, duration_sector_1=.3, duration_sector_2=.4, duration_sector_3=.3)
        times = (0, .4, .8, 1)
        native = list(zip((START + timedelta(seconds=t) for t in times),
                          normalize_car_samples([car(t) for t in times], 2025)))
        locations = normalize_locations([(t, dict(x=i, y=i)) for i, t in enumerate(times[:-1])])
        for flag in ("pit_in", "is_pit_in_lap", "pit_out", "is_pit_out_lap", None):
            for on_following in ((False, True) if flag in ("pit_out", "is_pit_out_lap") else (False,)):
                with self.subTest(flag=flag, on_following=on_following):
                    selected = dict(lap)
                    following = dict(lap, lap_number=3, date_start=car(1)["date"])
                    if flag:
                        (following if on_following else selected)[flag] = True
                    window = telemetry._lap_window([selected, following], 8001, 44, "2", "sprint")
                    excursion = flag is not None
                    trace = dict(window, driver="Lewis Hamilton", requested="2", locations=locations,
                                 **analytical_trace(native, window, include_context=True))
                    self.assertEqual(trace["coverage"]["pit"], excursion)
                    self.assertEqual(trace["coordinates"]["estimated_distance_m"], not excursion)
                    self.assertTrue(trace["coordinates"]["elapsed_s"])
                    self.assertEqual(trace["samples"][0]["speed"], 36)
                    comparison = compare_traces(trace, trace, 2025)
                    self.assertEqual(comparison["available"], not excursion)
                    if excursion:
                        self.assertEqual(comparison["reason"], "pit_excursion")
                    channels = window_analysis(trace)
                    self.assertEqual(channels["lap"]["pit_status"], "excursion" if excursion else "unverified")
                    self.assertEqual(channels["lap"]["eligibility"]["timing_only"], not excursion)
                    self.assertFalse(channels["lap"]["eligibility"]["representative"])
                    sector = channels["sector_timing"]["sectors"][0]
                    self.assertEqual(sector["duration_s"], .3)
                    self.assertEqual(sector["metrics"]["speed"]["valid_s"], .3)
                    replay = spatial_analysis(trace)
                    self.assertTrue(replay["available"])
                    self.assertEqual(replay["sectors"][0]["position"]["status"], "interpolated")
                    if excursion:
                        self.assertIsNone(sector["end"]["estimated_distance_m"])
                        self.assertTrue(all(row["estimated_distance_m"] is None for row in replay["samples"]))

    def test_catalog_follower_timeout_preserves_shared_result(self):
        started, release = Event(), Event()
        payload = {"drivers": [{"laps": [2]}]}

        def load(*args):
            started.set()
            if not release.wait(3):
                raise AssertionError("Catalog loader was never released")
            return payload

        with (patch.object(telemetry, "_fetch_telemetry_catalog", side_effect=load) as fetch,
              ThreadPoolExecutor(max_workers=1) as executor):
            leader = executor.submit(telemetry.build_round_telemetry_catalog, 2025, 2, "sprint")
            try:
                self.assertTrue(started.wait(3))
                with request_scope(2025, seconds=.05), self.assertRaises(HTTPException) as error:
                    telemetry.build_round_telemetry_catalog(2025, 2, "sprint")
                self.assertEqual(error.exception.status_code, 504)
                self.assertFalse(leader.done())
            finally:
                release.set()
            self.assertIs(leader.result(timeout=3), payload)
            self.assertIs(telemetry.build_round_telemetry_catalog(2025, 2, "sprint"), payload)
            fetch.assert_called_once()

    def test_resolved_cache_and_isolation(self):
        cars = [car(0), car(.25, session_key=77), car(.3, driver_number=81),
                car(.4, lap_number=3), car(.5), car(1)]
        response = self.trace(cars)
        legacy = self.trace(cars, lap=2, representation="legacy")
        self.assertEqual(len(response["samples"]), 2)
        self.assertEqual(legacy["axis"], "sample_progress_pct")
        self.assertNotIn("elapsed_s", legacy["samples"][0])
        self.assertEqual(legacy["stats"], response["stats"])
        self.assertEqual(sum(c.args[0] == "car_data" for c in openf1.fetch_openf1.call_args_list), 1)
        self.assertEqual(len(cache.TELEMETRY_TRACE_CACHE.items()), 1)
        self.assertEqual(cache.TELEMETRY_TRACE_CACHE.maxsize, 32)
        self.assertEqual(self.trace(cars, session="race")["samples"], [])
        self.assertEqual(self.trace(cars, lap=9)["samples"], [])

    def test_ambiguous_driver_rejected(self):
        with patch.dict(SPRINT, drivers=SPRINT["drivers"] + [dict(SPRINT["drivers"][0], driver_number=7)]):
            self.assertEqual(self.trace([car(0)])["samples"], [])

    def test_oversize_rejected_and_recovers(self):
        clock = Mock(return_value=0)
        cache.TELEMETRY_TRACE_CACHE.clock = clock
        self.assertEqual(self.trace([car(0)]*2001)["source"], "unavailable")
        self.assertEqual(self.trace([car(0)])["samples"], [])
        clock.return_value = 16
        self.assertEqual(len(self.trace([car(0)])["samples"]), 1)

    def test_bounded_read_rejects_before_decoding(self):
        opener = Mock(return_value=BytesIO(b"123456"))
        with self.assertRaisesRegex(ProviderError, "too large"):
            read_json(opener, None, limiter=Mock(), deadline=time.monotonic()+2,
                      timeout=1, attempts=2, max_bytes=4)
        opener.assert_called_once()
