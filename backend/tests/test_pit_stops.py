"""Offline pit-stop measurements, selection and session cache contracts."""

from unittest import TestCase
from unittest.mock import patch
from urllib.parse import urlencode

from test_api_contracts import OfflineApiCase, mock_jolpica
from app.analytics.pit_stops import analyze_pit_stops, normalize_openf1_pits
from app.core import cache
from app.providers import jolpica, openf1
from app.providers.transport import request_scope, revision_key

PATH = "/api/engineering/pit-stops/"
fetch_openf1 = openf1.fetch_openf1


def visit(driver, lap, minute, **timing):
    return dict(driver_number=driver, lap_number=lap, date=f"2025-03-16T04:{minute:02}:00Z", **timing)


class Measurements(TestCase):
    def test_openf1_independent_timing_and_references(self):
        a = visit(4, 12, 1, stop_duration=2.2, lane_duration=24.123, pit_duration=24.123)
        rows = normalize_openf1_pits([
            a, a, visit(4, 12, 2, pit_duration=145.123),
            visit(4, 13, 3, stop_duration="NaN", lane_duration=float("inf")),
            visit(4, 14, 4, stop_duration=-1, lane_duration=0),
            visit(4, 15, 5, stop_duration=True, lane_duration="Infinity"),
            visit(4, None, 6, stop_duration=3.2),
            visit(4, 12, 7, session_key=99, stop_duration=1),
        ], 100)
        self.assertEqual([row["lap"] for row in rows], [12, 12, 13, 14, 15, None])
        self.assertEqual(rows[0]["stationary"], {"seconds": 2.2, "digits": 1, "field": "stop_duration"})
        self.assertEqual(rows[0]["lane"]["seconds"], 24.123)
        self.assertEqual(rows[1]["lane"], {"seconds": 145.123, "digits": 3, "field": "pit_duration"})
        self.assertTrue(all(row["stationary"] is None for row in rows[1:5]))
        self.assertTrue(all(row["lane"] is None for row in rows[2:]))
        lap_only = {"driver_number": 4, "lap_number": 17}
        self.assertEqual(len(normalize_openf1_pits([lap_only, lap_only], 100)), 2)

    def test_aggregation_ranks_denominators_and_breakdown(self):
        raw = normalize_openf1_pits([
            visit(4, 1, 1, stop_duration=2.2, lane_duration=22.215),
            visit(4, 8, 2, stop_duration=2.4, lane_duration=24.0),
            visit(4, 12, 3, stop_duration=8.4, lane_duration=6.0),
            visit(81, 9, 4, stop_duration=2.2, lane_duration=22.215),
            visit(44, 10, 5, stop_duration=3.0, lane_duration=3.0),
            visit(44, 15, 6, lane_duration=30),
        ], 100)
        data = analyze_pit_stops([
            {**row, "id": str(i), "driver": str(row["provider_driver"]), "team": "McLaren" if i < 4 else "Ferrari"}
            for i, row in enumerate(raw)
        ], "openf1")
        stops = data["stops"]
        self.assertEqual([r["stationary"]["rank"] for r in (stops[0], stops[3], stops[1])], [1, 1, 3])
        self.assertEqual(stops[3]["stationary"]["delta_to_fastest_s"], 0)
        self.assertEqual([stops[i]["remaining_lane_s"] for i in (0, 2, 4, 5)], [20.015, None, 0, None])
        team = data["constructors"][0]["stationary"]
        self.assertEqual([team[k] for k in ("fastest_s", "median_s", "slowest_s", "iqr_s")], [2.2, 2.3, 8.4, 1.7])
        self.assertAlmostEqual(team["mean_s"], 3.8)
        self.assertGreater(team["std_dev_s"], 0)
        driver = data["drivers"][2]["stationary"]
        self.assertEqual([driver[k] for k in ("valid_count", "recorded_count", "coverage")], [1, 2, .5])
        self.assertIsNone(driver["iqr_rank"])
        self.assertIsNone(driver["std_dev_s"])
        self.assertEqual(data["drivers"][1]["stationary"]["fastest_rank"], 1)
        self.assertEqual(data["constructors"][0]["lane"]["valid_count"], 4)


class PitStopsAPI(OfflineApiCase):
    def setUp(self):
        super().setUp()
        self.pits = {
            100: [visit(4, 7, 3, lane_duration=25), visit(4, 12, 7, stop_duration=2.3)],
            200: [visit(44, 10, 2, stop_duration=2.4)],
        }
        openf1.fetch_openf1.side_effect = self.provider

    def provider(self, endpoint, **query):
        if endpoint == "sessions":
            if query["session_name"] == "Race":
                return [dict(session_key=100, date_start="2025-03-16T04:00:00Z",
                             session_name="Race", country_name="Australia")]
            return [dict(session_key=200, date_start="2025-03-22T04:00:00Z",
                         session_name="Sprint", country_name="China")]
        key = query.get("session_key")
        if endpoint == "drivers":
            return [dict(driver_number=4, full_name="Lando Norris", team_name="McLaren", session_key=100)] if key == 100 else [
                dict(driver_number=44, full_name="Lewis Hamilton", team_name="Ferrari", session_key=200)]
        if endpoint == "pit":
            return self.pits[key]
        if endpoint == "laps":
            return [dict(driver_number=4, lap_number=7, lap_duration=98, session_key=key)]
        if endpoint == "stints":
            return [dict(driver_number=4, lap_start=1, lap_end=7, compound="SOFT", stint_number=1, session_key=key)]
        return []

    def test_race_sprint_independence_and_validation(self):
        race = self.get_json(PATH + "1")
        sprint = self.get_json(PATH + "2", session="sprint")
        self.assertEqual((race["source"], sprint["source"], sprint["session"]), ("openf1", "openf1", "sprint"))
        self.assertEqual(sprint["availability"], {"stationary": True, "lane": False})
        self.assertEqual([(s["lap"], s["team"]) for s in sprint["stops"]], [(10, "Ferrari")])
        self.assertIsNone(race["stops"][0]["stationary"])
        self.assertIsNone(race["stops"][1]["lane"])
        self.assertEqual(self.get_json(PATH + "1", session="sprint")["source"], "unavailable")
        self.get_json(PATH + "1", status=422, session="qualifying")
        self.get_json(PATH + "1", status=400, season=1990)
        self.get_json(PATH + "99", status=404)

    def test_strategy_reuse_and_cached_context(self):
        self.get_json("/api/engineering/tyre-strategy/1", performance="true")
        response = self.get_json(PATH + "1")
        self.assertEqual(response["stops"][0]["interruptions"], [])
        self.assertIsNone(response["stops"][0]["tyres"])
        with request_scope(2025) as revision:
            stints = [dict(driver_number=4, lap_start=1, lap_end=7, compound="SOFT"),
                      dict(driver_number=4, lap_start=8, lap_end=14, compound="HARD")]
            cache.OPENF1_CACHE.load((revision_key(), ("stints", urlencode({"session_key": 100}))), lambda: stints)
            cache.RACE_CONTROL_CACHE.load((2025, 1, "race", revision, "openf1"), lambda: {"interruptions": [
                dict(kind="safety_car", start_timestamp="2025-03-16T04:02:00Z", end_timestamp="2025-03-16T04:04:00Z",
                     start_event_id="sc", start_lap=25),
                dict(kind="red_flag", start_timestamp="2025-03-16T04:06:00Z", end_timestamp=None, start_event_id="red"),
            ]})
        first, second = self.get_json(PATH + "1")["stops"]
        self.assertEqual((first["tyres"]["before"], first["tyres"]["after"]), ("SOFT", "HARD"))
        self.assertEqual(first["interruptions"], [{"kind": "safety_car", "event_id": "sc", "source": "openf1"}])
        self.assertEqual(second["interruptions"], [])
        calls = [c for c in openf1.fetch_openf1.call_args_list if c.args[0] == "pit"]
        self.assertEqual(len(calls), 1)
        self.assertFalse(any(c.args[0] == "race_control" for c in openf1.fetch_openf1.call_args_list))

    def test_jolpica_lane_fallback_sequence_and_dedupe(self):
        self.pits[100] = []
        row = dict(driverId="norris", lap="12", stop="1", time="04:12:04", duration="3:21.250")

        def provider(path, **query):
            if path.endswith("pitstops.json") and path.startswith("2025/1/"):
                return {"MRData": {"limit": "100", "total": "4", "RaceTable": {"Races": [
                    {"season": "2025", "round": "1", "PitStops": [
                        row, row, dict(row, stop="2", duration="21.230"), dict(row, lap=None, stop="3", duration=None),
                    ]}]}}}
            return mock_jolpica(path, **query)

        jolpica.fetch_positions_fast.side_effect = provider
        self.get_json(PATH + "1", session="sprint")
        self.assertFalse(any(c.args[0].endswith("pitstops.json") for c in jolpica.fetch_positions_fast.call_args_list))
        data = self.get_json(PATH + "1")
        self.assertEqual((data["source"], data["availability"]), ("jolpica", {"stationary": False, "lane": True}))
        first, second, third = data["stops"]
        self.assertEqual((first["sequence"], first["timestamp_kind"], first["timestamp"]), (1, "clock", "04:12:04"))
        self.assertEqual((first["lane"]["seconds"], second["lane"]["seconds"]), (201.25, 21.23))
        self.assertEqual(first["driver"], "Lando Norris")
        self.assertIsNone(third["lap"])
        self.assertIsNone(first["remaining_lane_s"])
        self.assertIn("red flag", data["limitations"][0])
        with request_scope(2025):
            self.assertEqual(jolpica.load_pit_laps_by_driver(2025, 1, {"norris": "Lando Norris"}), {"Lando Norris": [12]})
        self.assertEqual(sum(c.args[0].endswith("pitstops.json") for c in jolpica.fetch_positions_fast.call_args_list), 1)

    def test_unavailable_result_recovers_after_15_seconds(self):
        clock = [0]
        cache.PIT_STOPS_CACHE.clock = cache.PIT_OBSERVATIONS_CACHE.clock = lambda: clock[0]
        self.pits[200] = []
        self.assertEqual(self.get_json(PATH + "2", session="sprint")["source"], "unavailable")
        self.pits[200] = [visit(44, 8, 3, lane_duration=24)]
        clock[0] = 14
        self.assertEqual(self.get_json(PATH + "2", session="sprint")["source"], "unavailable")
        clock[0] = 15
        self.assertEqual(self.get_json(PATH + "2", session="sprint")["availability"], {"stationary": False, "lane": True})
        self.assertEqual(sum(c.args[0] == "pit" for c in openf1.fetch_openf1.call_args_list), 2)

    def test_unidentified_car_keeps_stop_rank_and_upstream_lookup_recovers(self):
        now = [0]
        cache.OPENF1_CACHE.clock = cache.PIT_STOPS_CACHE.clock = lambda: now[0]
        self.pits[100] = [visit(30, 16, 7, stop_duration=2.2, lane_duration=28.244),
                          visit(4, 7, 3, stop_duration=2.3)]
        norris = dict(driver_number=4, full_name="Lando Norris", team_name="McLaren", session_key=100)
        lawson = dict(driver_number=30, full_name="Liam Lawson", team_name="Racing Bulls", session_key=100)
        openf1.fetch_openf1.side_effect = lambda path, **query: (
            fetch_openf1(path, **query) if path == "drivers" else self.provider(path, **query)
        )
        with patch.object(openf1, "get_openf1_access_token", return_value=""), patch.object(
            openf1, "read_json", side_effect=[[norris], [norris, lawson]]
        ) as read:
            data = self.get_json(PATH + "1")
            stop = next(stop for stop in data["stops"] if stop["driver_number"] == 30)
            self.assertEqual((stop["driver"], stop["team"], stop["source"]), ("Car 30", None, "openf1"))
            self.assertFalse(stop["driver_identified"])
            self.assertFalse(data["diagnostics"]["complete"])
            self.assertEqual((stop["stationary"]["seconds"], stop["lane"]["seconds"]), (2.2, 28.244))
            self.assertEqual(stop["stationary"]["rank"], 1)
            self.assertEqual([(d["driver"], d["stationary"]["fastest_rank"]) for d in data["drivers"]],
                             [("Lando Norris", 1)])
            self.assertEqual([c["team"] for c in data["constructors"]], ["McLaren"])
            now[0] = 14
            self.assertFalse(self.get_json(PATH + "1")["diagnostics"]["complete"])
            self.assertEqual(read.call_count, 1)
            now[0] = 15
            recovered = self.get_json(PATH + "1")
            self.assertTrue(recovered["diagnostics"]["complete"], (read.call_count, recovered["limitations"]))
            self.assertEqual(recovered["stops"][1]["id"], stop["id"])
            self.assertEqual(recovered["stops"][1]["driver"], "Liam Lawson")
            self.assertEqual(read.call_count, 2)
            self.assertEqual(sum(c.args[0] == "pit" for c in openf1.fetch_openf1.call_args_list), 1)
