"""Offline selected-lap locations. All geometry here is fictional."""

from datetime import timedelta
from io import BytesIO
from unittest.mock import Mock, patch

from test_api_contracts import mock_openf1
from test_telemetry import OfflineApiCase, PATH, SPRINT, START, car
from app.analytics.telemetry import analytical_trace, normalize_car_samples
from app.analytics.telemetry_spatial import normalize_locations, spatial_analysis
from app.core import cache, config
from app.providers import jolpica, openf1
from app.providers.transport import ProviderError

fetch = openf1.fetch_openf1


def fix(t, x=0, y=0, z=None, **extra):
    return dict({"session_key": 8001, "driver_number": 44, "date": car(t)["date"],
                 "x": x, "y": y, "z": z}, **extra)


class SpatialTrace(OfflineApiCase):
    def trace(self, locations, cars=(), *, laps=None, enabled=True, **params):
        lap = dict(SPRINT["laps"][1], lap_duration=1, duration_sector_1=.3,
                   duration_sector_2=.4, duration_sector_3=.3)
        # Pass even wrong-driver rows to the service to verify local isolation.
        openf1.fetch_openf1.side_effect = lambda path, **kw: locations if path == "location" else mock_openf1(path, **kw)
        with patch.dict(SPRINT, car_data=cars, laps=laps or [lap]), patch.object(config, "OPENF1_SPATIAL_ENABLED", enabled):
            return self.get_json(PATH, **{"driver": "Lewis Hamilton", "session": "sprint",
                                          "representation": "spatial", **params})

    def test_equal_throttle_endpoints_and_invalid_provider_value(self):
        result = self.trace([fix(.0295), fix(.6)], [car(0, throttle=100), car(.5, throttle=100),
                                                  car(.7, throttle=101)])
        values = {row["elapsed_s"]: row["throttle"] for row in result["samples"]}
        self.assertEqual(values[.0295], 100)
        self.assertIsNone(values[.6])
        self.assertIsNone(values[.7])

    def test_disabled_before_catalog(self):
        result = self.trace([], enabled=False)
        self.assertEqual(result["reason"], "spatial_disabled")
        self.assertFalse(result["available"])
        openf1.fetch_openf1.assert_not_called()
        jolpica.fetch.assert_not_called()

    def test_identity_window_order_and_zero_without_cars(self):
        result = self.trace([fix(.8, -2, 9), fix(.1, session_key=77), fix(.3, driver_number=4),
                             fix(.15, session_key=None), fix(.4, lap_number=3), fix(-.1), fix(1),
                             fix(.22, date="2025-03-22T03:01:39"), fix(.2, z=0)])
        self.assertEqual([r["elapsed_s"] for r in result["samples"]], [.2, .8])
        self.assertEqual(result["samples"][0]["position"], dict(x=0, y=0, z=0, status="native"))
        self.assertEqual(result["samples"][0]["utc"], car(.2)["date"])
        self.assertEqual(result["samples"][0]["car_status"], "unavailable")
        self.assertEqual(result["bounds"], dict(min_x=-2, max_x=0, min_y=0, max_y=9))
        self.assertEqual(result["coverage"]["supported_s"], .6)
        self.assertEqual(result["lap"]["session_key"], 8001)
        self.assertEqual(result["lap"]["selected_lap"], 2)
        call, = [c for c in openf1.fetch_openf1.call_args_list if c.args[0] == "location"]
        self.assertEqual(call.kwargs, {"session_key": 8001, "driver_number": 44, "timeout_s": 6,
                                       "max_attempts": 2, "date>": car(0)["date"], "date<": car(1)["date"]})

    def test_unresolved_does_not_request_location(self):
        with patch.dict(SPRINT, drivers=SPRINT["drivers"] * 2):
            self.assertEqual(self.trace([fix(0)])["reason"], "selection_unavailable")
        self.assertFalse(any(c.args[0] == "location" for c in openf1.fetch_openf1.call_args_list))

    def test_duplicates_missing_and_conflicts_break_support(self):
        result = self.trace([fix(0), fix(0), fix(.1, None), fix(.2), fix(.2, 2), fix(.3, True),
                             fix(.4, float("inf")), fix(.5, z=2), fix(.5, z=3), fix(.6)], [car(.15)])
        self.assertEqual(result["diagnostics"]["location"], dict(duplicates=3, conflicts=2, invalid=4))
        self.assertEqual(result["coverage"]["supported_s"], .1)
        self.assertTrue(all(row["break_before"] for row in result["samples"][:-1]))
        self.assertIsNone(result["samples"][-2]["position"]["z"])
        self.assertIsNone(result["samples"][2]["position"]["x"])

    def test_offset_sampling_and_unsupported_distance_origin(self):
        result = self.trace([fix(.1, 0, 2, 0), fix(.4, 6, 5, 3), fix(.7, 9, 8)],
                            [car(-.39), car(.25, 0, rpm=100), car(.55, 72, throttle=100, brake=100,
                                                                    n_gear=2, drs=10, rpm=300)])
        a, b, mid, d, e = result["samples"]
        self.assertEqual(b["position"]["status"], "interpolated")
        for axis, value in zip("xyz", (3, 3.5, 1.5)):
            self.assertAlmostEqual(b["position"][axis], value)
        self.assertEqual(mid["car_status"], "interpolated")
        for key, expected in dict(speed=36, rpm=200, throttle=50, gear=0, brake=0, drs=0).items():
            self.assertAlmostEqual(mid[key], expected)
        self.assertEqual((d["car_status"], d["gear"], d["brake"], d["drs"]), ("native", 2, 100, 1))
        self.assertIsNone(d["position"]["z"])
        self.assertIsNone(a["speed"])
        self.assertIsNone(e["speed"])
        self.assertTrue(all(r["estimated_distance_m"] is None for r in result["samples"]))
        self.assertEqual(result["coverage"]["joint_time_s"], .3)

    def test_exact_interpolation_limit_and_independent_missing_channels(self):
        result = self.trace([fix(0), fix(.3), fix(.6)], [car(0, 0), car(.6, 72, throttle=None, brake=None)])
        first, mid, last = result["samples"]
        self.assertEqual((first["car_status"], first["position"]["status"]), ("native", "native"))
        self.assertEqual(first["estimated_distance_m"], 0)
        self.assertAlmostEqual(mid["estimated_distance_m"], 1.5)
        self.assertIsNone(mid["throttle"])
        self.assertIsNone(mid["brake"])
        self.assertEqual(mid["gear"], 0)
        self.assertEqual(last["position"]["status"], "native")

    def test_events_and_timing_markers(self):
        result = self.trace([fix(.1), fix(.7, 6)], [car(0), car(.2, brake=100, n_gear=2, throttle=80, drs=12),
                                                       car(.7), car(.9, brake=100)])
        events = result["events"]
        self.assertEqual(events["brake"][0]["start"]["position"]["status"], "interpolated")
        self.assertEqual(events["brake"][0]["end"]["position"]["status"], "native")
        self.assertEqual(events["brake"][1]["start"]["position"]["status"], "unavailable")
        self.assertEqual(events["gear"][0]["kind"], "upshift")
        self.assertEqual(events["throttle"][1]["kind"], "release")
        self.assertTrue(events["drs"][0]["complete"])
        self.assertEqual([s["elapsed_s"] for s in result["sectors"]], [.3, .7])
        self.assertAlmostEqual(result["sectors"][0]["position"]["x"], 2)
        self.assertEqual(result["sectors"][1]["source"], "timing_derived")

    def test_gaps_edges_and_inconsistent_sector_timing(self):
        lap = dict(SPRINT["laps"][1], lap_duration=1)
        result = self.trace([fix(.1), fix(.700001)], [car(0), car(.4), car(.9)], laps=[lap])
        self.assertEqual([row["position"]["x"] for row in result["samples"]], [None, 0, None, 0, None])
        self.assertTrue(all(row["break_before"] for row in result["samples"]))
        self.assertEqual(result["coverage"]["supported_s"], 0)
        self.assertEqual(result["sectors"], [])

    def test_2026_drs_exclusion(self):
        window = dict(start=START, end=START + timedelta(seconds=1), window_source="lap_duration",
                      timing_conflict=False, pit=False, session_key=8001, driver_number=44, selected_lap=2)
        rows = normalize_car_samples([car(0, drs=10), car(.4)], 2026)
        native = [(START, rows[0]), (START + timedelta(seconds=.4), rows[1])]
        result = spatial_analysis({**window, **analytical_trace(native, window, include_context=True),
                                   "locations": normalize_locations([(.2, fix(.2))])})
        self.assertTrue(all(r["drs"] is None for r in result["samples"]))
        self.assertFalse(result["events"]["drs"])

    def test_car_gap_does_not_break_location_support(self):
        result = self.trace([fix(0), fix(.4), fix(.8)], [car(0), car(.8, brake=100)])
        self.assertEqual(result["coverage"]["supported_s"], .8)
        self.assertEqual(result["coverage"]["joint_time_s"], 0)
        self.assertIsNone(result["samples"][1]["brake"])
        self.assertFalse(result["samples"][1]["break_before"])
        self.assertIsNone(result["samples"][1]["speed"])

    def test_conflicting_end_suppresses_otherwise_consistent_sectors(self):
        lap = dict(SPRINT["laps"][1], lap_duration=1, duration_sector_1=.3,
                   duration_sector_2=.4, duration_sector_3=.3)
        following = dict(lap, lap_number=3, date_start=car(1.7)["date"])
        result = self.trace([fix(0), fix(.5)], laps=[lap, following], lap=2)
        self.assertTrue(result["lap"]["boundaries"]["timing_conflict"])
        self.assertTrue(result["available"])
        self.assertEqual(result["sectors"], [])

    def test_oversized_count_recovery_and_shared_cache(self):
        store = cache.TELEMETRY_SPATIAL_CACHE
        self.assertEqual((store.maxsize, store.ttl), (16, 300))
        store.clock = Mock(return_value=0)
        cars = [car(0), car(.2, brake=100)]
        self.trace([], cars, representation="analytical")
        miss = self.trace([fix(0)] * 2001, cars)
        self.assertEqual(miss["reason"], "location_unavailable")
        self.assertEqual(miss["events"]["brake"][0]["start"]["position"]["status"], "unavailable")
        store.clock.return_value = 14
        self.assertFalse(self.trace([fix(0)], lap=2)["available"])
        store.clock.return_value = 15
        self.assertTrue(self.trace([fix(0)])["available"])
        store.clock.return_value = 314
        self.assertTrue(self.trace([], lap=2)["available"])
        store.clock.return_value = 315
        self.assertFalse(self.trace([])["available"])
        paths = [c.args[0] for c in openf1.fetch_openf1.call_args_list]
        self.assertEqual((paths.count("car_data"), paths.count("location")), (1, 3))

    def test_transport_cap_and_no_raw_retention(self):
        query = {"session_key": 8001, "driver_number": 44, "date>": car(0)["date"], "date<": car(1)["date"]}
        with patch.object(config, "OPENF1_SPATIAL_ENABLED", True), patch.object(openf1, "_RATE_LIMIT"), \
                patch.object(openf1, "get_openf1_access_token", return_value=""), \
                patch.object(openf1, "urlopen", side_effect=[BytesIO(b" " * 1048576 + b"[]"), BytesIO(b"[]")]):
            with self.assertRaises(ProviderError):
                fetch("location", session_key=8001)
            with self.assertRaisesRegex(ProviderError, "too large"):
                fetch("location", **query)
            self.assertEqual(fetch("location", **query), [])
            self.assertFalse(cache.OPENF1_CACHE.items())
