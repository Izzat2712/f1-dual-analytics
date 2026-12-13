import json
import os
import shutil
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))
from app import main as api, season_data
from app.analytics.telemetry import normalize_drs_value
from app.core import cache
from app.providers import jolpica, openf1

PROVIDERS = json.loads(Path(__file__).with_name("fixtures").joinpath("stage1_providers.json").read_text(encoding="utf-8"))


def mock_jolpica(path, **_query):
    calendar = PROVIDERS["calendar"]
    if path == "2025.json":
        races = calendar
    elif path in {"2025/1.json", "2025/2.json"}:
        races = [race for race in calendar if path == f"2025/{race['round']}.json"]
    else:
        race = PROVIDERS["jolpica"].get(path)
        races = [race] if race else []
    total = sum(len(lap["Timings"]) for race in races for lap in race.get("Laps", []))
    return {"MRData": {"RaceTable": {"Races": races}, "total": str(total), "limit": "100"}}


def mock_openf1(endpoint, **query):
    sprint = PROVIDERS["openf1_sprint"]
    if endpoint == "sessions":
        return sprint["sessions"] if (query["year"], query["session_name"]) == (2025, "Sprint") else []
    if query.get("session_key") != sprint["sessions"][0]["session_key"]:
        return []
    rows = sprint[endpoint]
    driver_number = query.get("driver_number")
    return rows if driver_number is None else [row for row in rows if row["driver_number"] == driver_number]


class OfflineApiCase(unittest.TestCase):
    def setUp(self):
        context = self.enterContext(ExitStack())
        data_dir = Path(context.enter_context(tempfile.TemporaryDirectory()))
        shutil.copyfile(BACKEND / "data" / "season_2025.json", data_dir / "season_2025.json")
        context.enter_context(patch.object(season_data, "DATA_DIR", data_dir))
        context.enter_context(patch.object(cache, "POSITIONS_CACHE_DIR", data_dir / "positions_cache"))
        for name, store in vars(cache).copy().items():
            if isinstance(store, cache.TTLCache):
                context.enter_context(patch.object(cache, name, cache.TTLCache(store.maxsize, store.ttl)))
        context.enter_context(patch.dict(os.environ, {"UPDATE_GP_STRICT_TIMING": "0"}))
        context.enter_context(patch.object(jolpica, "fetch", side_effect=mock_jolpica))
        context.enter_context(patch.object(jolpica, "fetch_positions_fast", side_effect=mock_jolpica))
        context.enter_context(patch.object(openf1, "fetch_openf1", side_effect=mock_openf1))
        for module in (jolpica, openf1, season_data):
            network = context.enter_context(patch.object(module, "urlopen", side_effect=AssertionError("Network disabled")))
            self.addCleanup(network.assert_not_called)

        # TestClient only runs startup warming when entered as a context manager.
        self.client = TestClient(api.app)
        self.addCleanup(self.client.close)

    def get_json(self, path, status=200, **params):
        response = self.client.get(path, params={"season": 2025, **params})
        self.assertEqual(response.status_code, status, response.text)
        return response.json()


class CompatibilityImports(unittest.TestCase):
    def test_application_and_updater_exports(self):
        from app import app
        from app.services.positions import build_round_positions

        self.assertIs(app, api.app)
        self.assertIs(api.fetch_openf1, openf1.fetch_openf1)
        self.assertIs(api.get_openf1_sessions, openf1.get_openf1_sessions)
        self.assertIs(api.build_round_positions, build_round_positions)


class ApiContracts(OfflineApiCase):
    def test_updater_and_api_share_positions(self):
        path = cache.positions_cache_file(2025, 2, "sprint")
        response = self.get_json("/api/engineering/positions/2", session="sprint")
        self.assertFalse(path.exists())
        openf1.fetch_openf1.reset_mock()
        with patch.object(cache, "load_positions_from_disk") as disk:
            payload = api.build_round_positions(2025, 2, "sprint")
            disk.assert_not_called()
        self.assertEqual(response, payload)
        self.assertTrue(path.exists())
        openf1.fetch_openf1.assert_not_called()

    def test_inactive_engineering_routes_remain_unavailable(self):
        features = {
            "tyre_compound": "SOFT", "sector1": 25.0, "sector2": 30.0, "sector3": 28.0,
            "tyre_age_laps": 3, "track_temp_c": 35.0,
        }
        for path, data, field in (
            ("lap/predict", features, "predicted_lap_time_s"),
            ("strategy/simulate", {}, "best_pit_lap"),
            ("network/simulate", {}, "received"),
        ):
            with self.subTest(path=path):
                response = self.client.post(f"/api/engineering/{path}", json=data)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["source"], "unavailable")
                self.assertIsNone(response.json()[field])

    def test_casual_overview_and_race_results(self):
        self.assertEqual(self.get_json("/api/health"), {"status": "ok"})
        self.assertEqual(self.get_json("/api/casual/seasons"), {"seasons": list(range(2021, 2027))})
        overview = self.get_json("/api/casual/overview")
        self.assertEqual((overview["season"], overview["rounds_count"], overview["latest_round"]), (2025, 24, 24))
        self.assertEqual(overview["driver_standings"][0]["driver"], "Lando Norris")
        for group in ("driver_standings", "constructor_standings", "power_unit_standings", "constructor_power_units",
                      "points_progression", "constructor_points_progression", "power_unit_points_progression",
                      "progression_drivers", "progression_constructors", "progression_power_units"):
            with self.subTest(group=group):
                self.assertIsInstance(overview[group], list)
                self.assertTrue(overview[group])

        race = self.get_json("/api/casual/results/1")
        self.assertEqual((race["round"], race["race"], race["track"]["country"]), (1, "Australian Grand Prix", "Australia"))
        winner = race["results"][0]
        self.assertEqual((winner["position"], winner["driver"], winner["points"]), (1, "Lando Norris", 25))
        self.assertEqual(race["qualifying"][0]["q3"], "1:15.096")
        self.assertEqual(race["sprint"], [])
        self.assertEqual([row["code"] for row in race["session_schedule"]], ["qualifying", "race"])

    def test_casual_sprint_results_and_schedule(self):
        result = self.get_json("/api/casual/results/2")
        self.assertEqual(result["results"][0]["driver"], "Oscar Piastri")
        self.assertEqual(result["sprint"][0]["driver"], "Lewis Hamilton")
        self.assertTrue(result["summary"]["had_sprint"])
        self.assertIsInstance(result["sprint_qualifying"], list)
        self.assertEqual(result["sprint_starting_grid"], result["sprint_qualifying"])
        self.assertTrue(result["sprint_starting_grid"])

        rounds = self.get_json("/api/casual/rounds")
        self.assertEqual(rounds["count"], len(rounds["rounds"]))
        self.assertIsNone(rounds["rounds"][0]["sprint_winner"])
        self.assertEqual(rounds["rounds"][1]["sprint_winner"], "Lewis Hamilton")
        schedule = self.get_json("/api/casual/session-schedule")
        self.assertEqual((schedule["count"], schedule["rounds"][1]["round"]), (2, 2))
        sessions = schedule["rounds"][1]["session_schedule"]
        self.assertEqual(sessions, result["session_schedule"])
        self.assertEqual([row["code"] for row in sessions], ["sprint_qualifying", "sprint", "qualifying", "race"])
        self.assertEqual(sessions[1], {"code": "sprint", "label": "Sprint", "start_utc": "2025-03-22T03:00:00Z"})

    def test_positions_race_and_sprint(self):
        race = self.get_json("/api/engineering/positions/1")
        self.assertEqual((race["session"], race["source"]), ("race", "jolpica"))
        self.assertEqual([row["lap"] for row in race["laps"][:3]], [0, 1, 2])
        self.assertEqual(race["laps"][2]["Max Verstappen"], 2)
        self.assertIn({"driver": "Lando Norris", "team": "McLaren"}, race["drivers"])
        self.assertEqual(race["completed_laps_by_driver"]["Lando Norris"], 2)
        self.assertIsInstance(race["dnf_drivers"], list)

        sprint = self.get_json("/api/engineering/positions/2", session="sprint")
        self.assertEqual((sprint["round"], sprint["session"], sprint["source"]), (2, "sprint", "openf1"))
        self.assertEqual(sprint["quality"]["positions_method"], "reconstructed_from_lap_times")
        lap_two = next(row for row in sprint["laps"] if row["lap"] == 2)
        self.assertEqual((lap_two["Lewis Hamilton"], lap_two["Oscar Piastri"]), (1, 2))

    def test_sprint_tyre_strategy(self):
        tyres = self.get_json("/api/engineering/tyre-strategy/2", session="sprint")
        self.assertEqual((tyres["session"], tyres["source"], tyres["total_laps"]), ("sprint", "openf1", 19))
        driver = next(row for row in tyres["drivers"] if row["driver"] == "Lewis Hamilton")
        stint = driver["stints"][0]
        self.assertEqual((stint["compound"], stint["start_lap"], stint["end_lap"]), ("MEDIUM", 1, 19))
        self.assertEqual(stint["compound_source"], "openf1")
        self.assertEqual((stint["laps_timed"], stint["fastest_lap_s"]), (2, 95.0))

    def test_h2h_sources_and_timing(self):
        race = self.get_json("/api/engineering/h2h/1", driver_a="Lando Norris", driver_b="Max Verstappen")
        self.assertEqual((race["source"], race["track_dominance"]["sectors_available"]), ("jolpica", False))
        self.assertEqual(race["lap_times"]["common_laps"][1]["delta_s"], -1.0)
        self.assertIsNone(race["lap_times"]["driver_a_laps"][0]["sectors"][0]["time_s"])

        sprint = self.get_json("/api/engineering/h2h/2", session="sprint", driver_a="Lewis Hamilton", driver_b="Oscar Piastri")
        self.assertEqual((sprint["session"], sprint["source"]), ("sprint", "openf1"))
        self.assertEqual(sprint["drivers"]["driver_a"], {"name": "Lewis Hamilton", "team": "Ferrari"})
        self.assertEqual([row["lap"] for row in sprint["lap_times"]["common_laps"]], [1, 2])
        self.assertTrue(sprint["track_dominance"]["sectors_available"])
        self.assertEqual(sprint["lap_times"]["driver_a_laps"][1]["sectors"][0]["time_s"], 30.0)

    def test_sprint_telemetry_catalog_and_trace(self):
        catalog = self.get_json("/api/engineering/telemetry/2", session="sprint")
        self.assertEqual((catalog["session"], catalog["source"]), ("sprint", "openf1"))
        driver = catalog["drivers"][0]
        self.assertEqual((driver["driver"], driver["laps"], driver["fastest_lap"]["lap"]), ("Lewis Hamilton", [1, 2], 2))
        trace = self.get_json("/api/engineering/telemetry/2/trace", session="sprint", driver="Lewis Hamilton", lap="fastest")
        self.assertEqual((trace["source"], trace["lap"]["requested"], trace["lap"]["selected"]), ("openf1", "fastest", 2))
        self.assertEqual(trace["lap"]["fastest_lap"], driver["fastest_lap"])
        self.assertEqual(trace["stats"]["speed"], {"min": 240.0, "max": 250.0, "avg": 245.0})
        self.assertEqual([row["distance_pct"] for row in trace["samples"]], [0.0, 100.0])
        self.assertEqual(set(trace["samples"][0]), {"sample", "distance_pct", "speed", "gear", "throttle", "brake", "rpm", "drs",
                                                   "drs_raw", "drs_state", "sample_progress_pct"})
        error = self.get_json("/api/engineering/telemetry/2/trace", status=400, session="sprint", driver="Lewis Hamilton", lap="invalid")
        self.assertEqual(error["detail"], "Lap must be a number or 'fastest'.")

    def test_qualifying_simulation_contract(self):
        simulation = self.get_json("/api/engineering/quali-simulator/1", simulations=400, chaos=0.2, form_bias=0.1)
        self.assertEqual((simulation["simulations"], simulation["field_size"]), (400, 20))
        self.assertEqual(simulation["cutoffs"], {"q2": 15, "q3": 10})
        self.assertEqual(simulation["inputs"], {"chaos": 0.2, "form_bias": 0.1})
        self.assertEqual(simulation["simulation_type"], "retrospective")
        self.assertIn("later rounds", " ".join(simulation["assumptions"]["notes"]))
        self.assertIn("Monte Carlo", simulation["assumptions"]["model"])
        reference = simulation["reference_grid"]
        self.assertEqual((reference[0]["driver"], reference[0]["q3"]), ("Lando Norris", "1:15.096"))
        expected = simulation["expected_grid"]
        self.assertCountEqual([row["driver"] for row in expected], [row["driver"] for row in reference])
        self.assertAlmostEqual(sum(row["pole_probability"] for row in expected), 1.0, places=3)
        self.assertEqual(len(simulation["heatmap"]), len(reference))
        error = self.get_json("/api/engineering/quali-simulator/1", status=422, simulations=399)
        self.assertEqual(error["detail"][0]["loc"], ["query", "simulations"])

    def test_unavailable_timing_and_trace(self):
        self.enterContext(patch.object(openf1, "fetch_openf1", return_value=[]))
        # The Australian weekend has a race classification and no sprint classification.
        for route, fields in {
            "positions": {"drivers": [], "laps": [], "completed_laps_by_driver": {}},
            "tyre-strategy": {"drivers": [], "total_laps": 0},
            "telemetry": {"drivers": [], "total_laps": 0},
        }.items():
            with self.subTest(route=route):
                payload = self.get_json(f"/api/engineering/{route}/1", session="sprint")
                self.assertEqual((payload["session"], payload["source"]), ("sprint", "unavailable"))
                self.assertEqual({key: payload[key] for key in fields}, fields)
        error = self.get_json("/api/engineering/h2h/1", status=404, session="sprint")
        self.assertEqual(error["detail"], "Not enough drivers available for H2H comparison.")
        trace = self.get_json("/api/engineering/telemetry/1/trace", driver="Lando Norris")
        self.assertEqual((trace["source"], trace["samples"], trace["lap"]["selected"]), ("unavailable", [], None))
        self.assertEqual(trace["stats"]["speed"], {"min": None, "max": None, "avg": None})
        error = self.get_json("/api/casual/results/99", status=404)
        self.assertEqual(error["detail"], "Round 99 not found for season 2025")


class SessionRegressions(OfflineApiCase):
    def test_sprint_h2h_does_not_use_race_lap_times(self):
        with patch.object(openf1, "fetch_openf1", return_value=[]):
            response = self.client.get("/api/engineering/h2h/2", params={
                "season": 2025, "session": "sprint", "driver_a": "Lewis Hamilton", "driver_b": "Oscar Piastri",
            })
        self.assertEqual(response.status_code, 404)
        self.assertIn("Sprint", response.json()["detail"])
        self.assertFalse(any(call.args[0].endswith("/laps.json") for call in jolpica.fetch_positions_fast.call_args_list))

    def test_sprint_positions_do_not_use_a_different_weekend(self):
        # The only session in the mock OpenF1 sprint calendar is in China.
        positions = self.get_json("/api/engineering/positions/1", session="sprint")
        self.assertEqual((positions["source"], positions["laps"]), ("unavailable", []))

    def test_event_and_session_identity(self):
        weekend = {"date": "2025-03-23", "track": {"country": "China"}}
        sprint = PROVIDERS["openf1_sprint"]["sessions"][0]
        race = dict(sprint, date_start="2025-03-23T07:00:00Z", session_name="Race")
        with patch.object(openf1, "get_openf1_sessions", return_value=[sprint, race]):
            self.assertEqual(openf1.pick_openf1_session(2025, weekend, "Race"), race)
            self.assertEqual(openf1.pick_openf1_session(2025, weekend, "Sprint"), sprint)
            self.assertIsNone(openf1.pick_openf1_session(2025, {}, "Sprint"))
        for changes in ({"country_name": "Japan"}, {"date_start": "2025-03-15"}, {"year": 2024},
                        {"session_name": "Sprint Qualifying"}, {"session_name": None}, {"session_type": "Practice"}):
            with self.subTest(changes=changes), patch.object(openf1, "get_openf1_sessions", return_value=[dict(sprint, **changes)]):
                self.assertIsNone(openf1.pick_openf1_session(2025, weekend, "Sprint"))

    def test_unsupported_requests_do_not_fall_back(self):
        for path in ("positions/1", "tyre-strategy/1", "h2h/1", "telemetry/1", "telemetry/1/trace", "quali-simulator/1"):
            with self.subTest(path=path):
                error = self.get_json("/api/engineering/" + path, status=400, season=2027, driver="Lando Norris")
                self.assertIn("2027", error["detail"])
        self.get_json("/api/engineering/positions/1", session="practice", status=422)
        openf1.fetch_openf1.assert_not_called()


class ObservationRegressions(OfflineApiCase):
    def trace(self, rows):
        with patch.dict(PROVIDERS["openf1_sprint"], car_data=rows):
            return self.get_json("/api/engineering/telemetry/2/trace", session="sprint", driver="Lewis Hamilton")

    def test_missing_channels_and_sample_axis(self):
        first, second = PROVIDERS["openf1_sprint"]["car_data"]
        empty = {"driver_number": 44, "date": first["date"]}
        trace = self.trace([empty, first, dict(second, speed=None, throttle=120, rpm=None, n_gear=0, drs=9)])
        self.assertEqual(trace["axis"], "sample_progress_pct")
        rows = trace["samples"]
        self.assertEqual([row["sample_progress_pct"] for row in rows], [0, 50, 100])
        for row in rows:
            self.assertEqual(row["sample_progress_pct"], row["distance_pct"])
        for key in trace["stats"]:
            self.assertIsNone(rows[0][key])
        self.assertIsNone(rows[-1]["speed"])
        self.assertIsNone(rows[-1]["throttle"])
        self.assertEqual(rows[-1]["gear"], 0)
        self.assertEqual(rows[-1]["drs_raw"], 9)
        self.assertEqual(rows[-1]["drs_state"], "unknown")
        self.assertIsNone(rows[-1]["drs"])
        self.assertEqual(trace["stats"]["speed"]["avg"], 240)
        self.assertEqual(trace["stats"]["brake"]["avg"], 0)
        self.assertEqual(trace["quality"]["channel_fill"], "none")

    def test_original_samples_used_before_downsampling(self):
        first = PROVIDERS["openf1_sprint"]["car_data"][0]
        rows = [dict(first, speed=300 if index == 219 else 200) for index in range(221)]
        trace = self.trace(rows)
        self.assertEqual(len(trace["samples"]), 220)
        self.assertEqual(trace["quality"]["original_samples"], 221)
        self.assertEqual(trace["stats"]["speed"]["max"], 300)
        self.assertEqual(trace["stats"]["speed"]["avg"], round(200 + 100 / 221, 3))

    def test_unbounded_lap_does_not_expose_session_samples(self):
        fixture = PROVIDERS["openf1_sprint"]
        with patch.dict(fixture, laps=[dict(row, date_start=None) for row in fixture["laps"]]):
            trace = self.trace(fixture["car_data"])
        self.assertEqual(trace["samples"], [])
        self.assertEqual(trace["source"], "unavailable")

    def test_drs_codes(self):
        for state, codes in (("open", [10, 12, 14, "12"]), ("closed", [0, 1, 8]),
                             ("unknown", [None, 2, 3, 9, 11, "on", True])):
            for code in codes:
                self.assertEqual(normalize_drs_value(code, 2025), state)
                self.assertEqual(normalize_drs_value(code, 2026), "unsupported")

    def test_stint_gaps_and_observed_trend(self):
        fixture = PROVIDERS["openf1_sprint"]
        laps = [dict(row, lap_number=5 if row["lap_number"] == 2 else 1) for row in fixture["laps"]]
        stints = [dict(fixture["stints"][0], lap_end=5)]
        with patch.dict(fixture, laps=laps, stints=stints):
            result = self.get_json("/api/engineering/tyre-strategy/2", session="sprint")
        recorded, gap = result["drivers"][0]["stints"]
        self.assertEqual(recorded["compound"], "MEDIUM")
        self.assertEqual(recorded["pace_trend_s_per_lap"], -1)
        self.assertEqual(recorded["degradation_s_per_lap"], -1)
        self.assertEqual((gap["start_lap"], gap["compound"], gap["compound_source"]), (6, "UNKNOWN", "unknown"))
        self.assertIsNone(gap["pace_trend_s_per_lap"])

    def test_all_compounds_unknown(self):
        fixture = PROVIDERS["openf1_sprint"]
        with patch.dict(fixture, stints=[dict(row, compound=None) for row in fixture["stints"]]):
            result = self.get_json("/api/engineering/tyre-strategy/2", session="sprint")
        self.assertTrue(result["drivers"])
        for driver in result["drivers"]:
            self.assertEqual(driver["stints"][0]["compound"], "UNKNOWN")
