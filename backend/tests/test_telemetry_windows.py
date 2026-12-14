"""Offline selected-lap timing and native interval summaries."""

from unittest.mock import patch

from test_telemetry import OfflineApiCase, PATH, SPRINT, car
from app.analytics import telemetry_channels, telemetry_windows
from app.analytics.telemetry_windows import sector_timing
from app.providers import openf1


class TelemetryWindows(OfflineApiCase):
    def channels(self, cars, extra=(), **fields):
        lap = dict(SPRINT["laps"][1], lap_duration=1, duration_sector_1=.2,
                   duration_sector_2=.5, duration_sector_3=.3)
        lap.update(fields)
        with patch.dict(SPRINT, laps=[lap, *extra], car_data=cars):
            return self.get_json(PATH, session="sprint", driver="Lewis Hamilton", lap=2,
                                 representation="channels")

    def test_native_clipping_and_independent_denominators(self):
        data = self.channels([car(0, 0), car(.4, 40, brake=100, throttle=99, n_gear=3, drs=12),
                              car(.8, 80, throttle=None), car(1, 100)])
        self.assertNotIn("samples", data)
        self.assertEqual(data["lap"]["recorded_lap_s"], 1)
        self.assertEqual(data["sector_timing"]["sum_s"], 1)
        self.assertTrue(data["sector_timing"]["consistent"])
        sector = data["sector_timing"]["sectors"][1]
        self.assertEqual(sector["end"]["utc"], car(.7)["date"])
        self.assertAlmostEqual(sector["start"]["estimated_distance_m"], 2/3.6)
        metrics = sector["metrics"]
        self.assertEqual(metrics["speed"], dict(valid_s=.5, min=40, max=40, mean=45))
        self.assertEqual(metrics["gear"], {"0": .2, "3": .3})
        self.assertEqual(metrics["brake"], {"on": .3, "off": .2})
        self.assertEqual(metrics["throttle"], {"off": .2})
        self.assertEqual(metrics["drs"], {"active": .3, "inactive": .2})
        self.assertFalse(any(c.args[0] == "location" for c in openf1.fetch_openf1.call_args_list))

    def test_channel_and_window_metrics_share_native_run_scans(self):
        runs = telemetry_channels._runs
        with (patch.object(telemetry_channels, "_runs", wraps=runs) as channel_runs,
              patch.object(telemetry_windows, "_runs", wraps=runs) as window_runs):
            data = self.channels([car(0), car(.4, n_gear=2), car(.8), car(1)])
        self.assertEqual([call.args[1] for call in channel_runs.call_args_list],
                         ["brake", "throttle", "gear", "drs"])
        self.assertEqual([call.args[1] for call in window_runs.call_args_list], ["speed"])
        self.assertEqual(data["channels"]["gear"]["counts"]["upshift"], 1)
        event = data["channels"]["gear"]["events"][0]
        self.assertEqual(event["window"]["metrics"]["gear"], {"0": .6, "2": .4})

    def test_missing_predecessor_and_no_distance_origin(self):
        data = self.channels([car(.1), car(.5)], duration_sector_2=None)
        timing = data["sector_timing"]
        self.assertIsNone(timing["sum_s"])
        self.assertIsNone(timing["consistent"])
        a, b, c = timing["sectors"]
        self.assertEqual(a["end"]["elapsed_s"], .2)
        self.assertIsNone(a["end"]["estimated_distance_m"])
        self.assertEqual(a["metrics"]["speed"]["valid_s"], .1)
        self.assertIsNone(b["duration_s"])
        self.assertEqual(c["duration_s"], .3)
        self.assertIsNone(c["start"])

    def test_missing_origin_keeps_recorded_observations_only(self):
        data = self.channels([], date_start=None, extra=[dict(SPRINT["laps"][1], session_key=42)])
        self.assertFalse(data["available"])
        self.assertEqual(data["lap"]["selected_lap"], 2)
        splits = data["sector_timing"]["sectors"]
        self.assertEqual([s["duration_s"] for s in splits], [.2, .5, .3])
        self.assertFalse(any(s["end"] for s in splits))
        self.assertFalse(any(c.args[0] == "car_data" for c in openf1.fetch_openf1.call_args_list))

    def test_invalid_splits_and_rounding(self):
        for invalid in (0, -1, float("nan"), float("inf"), True, None):
            timing = sector_timing(dict(sectors=(invalid, 1, 2)))
            self.assertIsNone(timing["sectors"][0]["duration_s"])
        for lap, expected in ((3.003, True), (3.004, False)):
            self.assertIs(sector_timing(dict(sectors=(1, 1, 1), recorded_lap_s=lap))["consistent"], expected)

    def test_conflicting_sum_withholds_windows(self):
        timing = self.channels([car(0), car(.4)], duration_sector_3=.4)["sector_timing"]
        self.assertFalse(timing["consistent"])
        self.assertEqual(timing["sum_s"], 1.1)
        self.assertTrue(all(s["end"] is None for s in timing["sectors"]))

    def test_conflicting_next_start_preserves_sum(self):
        following = dict(SPRINT["laps"][1], lap_number=3, date_start=car(2)["date"])
        timing = self.channels([car(.2)], extra=[following])["sector_timing"]
        self.assertTrue(timing["consistent"])
        self.assertIsNone(timing["sectors"][0]["end"])

    def test_event_context_clips_and_preserves_gaps_and_partial_events(self):
        cars = [car(0), car(1), car(1.4, brake=100, throttle=100, n_gear=1),
                car(1.6, brake=100), car(1.7, brake=None), car(2.5), car(3)]
        data = self.channels(cars, lap_duration=3, duration_sector_3=2.3)
        for key in ("brake", "gear", "throttle"):
            event = data["channels"][key]["events"][0]
            self.assertEqual(event["window"]["start_s"], .4)
            self.assertEqual(event["window"]["end_s"], 2.6 if key == "brake" else 2.4)
            self.assertEqual(event["window"]["metrics"]["brake"], {"off": .5 if key == "brake" else .4, "on": .2})
        self.assertFalse(data["channels"]["brake"]["events"][0]["complete"])
        speed = data["sector_timing"]["sectors"][0]["metrics"]["speed"]
        self.assertEqual(speed, dict(min=36, max=36, mean=None, valid_s=0))
