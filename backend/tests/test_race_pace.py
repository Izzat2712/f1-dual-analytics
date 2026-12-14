"""Offline API contracts and illustrative race/sprint timing fixtures."""

from unittest.mock import Mock, patch

from test_api_contracts import OfflineApiCase, mock_openf1
from app.analytics.race_pace import analyze_session, compare_drivers
from app.core import cache
from app.providers import jolpica, openf1
from app.services import historical

PATH = "/api/engineering/race-pace/"


def entry(driver, seconds):
    return {"driver": driver, "laps": [
        {"lap": i, "lap_us": None if t is None else round(t * 1_000_000), "session_kind": "race"}
        for i, t in enumerate(seconds, 1)
    ]}


class RacePaceTests(OfflineApiCase):
    def test_distribution_ranks_and_precision(self):
        entries = [entry("A", [90, 91, 92, 93, 94]), entry("B", [92] * 5),
                   entry("C", [92.0001] * 6), entry("D", [80])]
        result = analyze_session(entries, "recorded")
        a, b, c, d = [r["summary"] for r in result["drivers"]]
        self.assertEqual(result["quality"]["ranked_drivers"], 3)
        self.assertEqual((a["median_pace_s"], a["mean_pace_s"], a["fastest_lap_s"], a["slowest_lap_s"]),
                         (92, 92, 90, 94))
        self.assertEqual(a["consistency_iqr_s"], 2)
        self.assertAlmostEqual(a["std_dev_s"], 2 ** 0.5, places=6)
        self.assertEqual((a["pace_rank"], b["pace_rank"], c["pace_rank"]), (1, 1, 3))
        self.assertEqual((a["consistency_rank"], b["consistency_rank"], c["consistency_rank"]), (3, 1, 1))
        self.assertEqual((b["std_dev_s"], b["relative_pace_s"], c["relative_pace_s"]), (0, 0, 0.0001))
        self.assertTrue(d["insufficient_sample"])
        self.assertEqual(d["median_pace_s"], 80)
        for key in ("std_dev_s", "consistency_iqr_s", "pace_rank", "relative_pace_s"):
            self.assertIsNone(d[key])

    def test_pair_matches_only_mutually_eligible_laps(self):
        a = entry("A", [95, 89, None, 92, 90, 94, 91])
        b = entry("B", [96, 91, 91, 90, 90, 95])
        a["laps"][3]["pit_out"] = True
        first, second = analyze_session([a, b], "timing_only")["drivers"]
        self.assertEqual(first["available"], 7)
        self.assertEqual(first["recorded"], 6)
        self.assertIsNone(first["laps"][2]["lap_time_s"])
        self.assertEqual(first["laps"][3]["reasons"], ["pit_out_lap"])
        pair = compare_drivers(first, second)
        self.assertEqual([(p["lap"], p["delta_s"]) for p in pair["laps"]], [(2, -2), (5, 0), (6, -1)])
        self.assertEqual((pair["median_delta_s"], pair["mean_delta_s"], pair["matched"]), (-1, -1, 3))
        self.assertTrue(pair["insufficient_sample"])
        self.assertIsNone(compare_drivers(first, {"driver": "B", "laps": []})["median_delta_s"])

    def test_openf1_sprint_policies_and_session_cache(self):
        def provider(endpoint, **params):
            if endpoint == "pit":
                return [{"driver_number": 44, "lap_number": 2}]
            return mock_openf1(endpoint, **params)

        openf1.fetch_openf1.side_effect = provider
        path = PATH + "2"
        result = self.get_json(path, session="sprint", driver_a="Lewis Hamilton", driver_b="Oscar Piastri")
        self.assertEqual((result["source"], result["policy"], result["session"]), ("openf1", "timing_only", "sprint"))
        self.assertEqual(result["comparison"]["matched"], 0)
        driver = next(d for d in result["drivers"] if d["driver"] == "Lewis Hamilton")
        self.assertEqual((driver["team"], driver["laps"][0]["compound"]), ("Ferrari", "MEDIUM"))
        self.assertIn("pit_in_lap", driver["laps"][1]["reasons"])
        recorded = self.get_json(path, session="sprint", policy="recorded")
        self.assertEqual(recorded["quality"]["included"], 4)
        strict = self.get_json(path, session="sprint", policy="representative", conditions="dry")
        self.assertEqual((strict["policy"], strict["conditions"], strict["status"]),
                         ("representative", "dry", "insufficient_coverage"))
        self.assertEqual(strict["quality"]["uncertainty_counts"]["unknown_track_status"], 4)
        calls = [call.args[0] for call in openf1.fetch_openf1.call_args_list]
        self.assertEqual(calls.count("laps"), 1)
        self.assertEqual(calls.count("drivers"), 1)
        self.assertNotIn("car_data", calls)

    def test_race_exact_identity_partial_laps_and_strict_evidence(self):
        def provider(endpoint, **params):
            if endpoint == "sessions":
                return [dict(session_key=55, session_name="Race", date_start="2025-03-16T04:00:00Z",
                             country_name="Australia")]
            if endpoint == "drivers":
                return [dict(driver_number=4, full_name="Lando NORRIS"),
                        dict(driver_number=99, full_name="Different Norris", name_acronym="NOR")]
            if endpoint == "laps":
                good = dict(driver_number=4, lap_number=2, lap_duration=90.25, track_status=["green"],
                            conditions="wet", pit_in=False, pit_out=False, accurate=True, generated=False,
                            deleted=False, reconstructed=False)
                return [good, dict(good, lap_number=4, lap_duration=None),
                        dict(good, lap_number=5, track_status=["safety_car"], conditions="dry"),
                        dict(good, lap_number=6, session_key=66), dict(good, lap_number=7, driver_number=99)]
            return []

        openf1.fetch_openf1.side_effect = provider
        with patch.object(jolpica, "load_lap_times_by_driver") as fallback:
            result = self.get_json(PATH + "1", policy="representative", conditions="wet")
            dry = self.get_json(PATH + "1", policy="representative", conditions="dry")
            mixed = self.get_json(PATH + "1", policy="representative")
            fallback.assert_not_called()
        self.assertEqual((result["source"], result["status"]), ("openf1", "insufficient_sample"))
        driver = next(d for d in result["drivers"] if d["driver"] == "Lando Norris")
        self.assertEqual([p["lap"] for p in driver["laps"]], [2, 4, 5])
        self.assertEqual(driver["summary"]["median_pace_s"], 90.25)
        self.assertIsNone(driver["laps"][1]["lap_time_s"])
        self.assertEqual(driver["laps"][2]["reasons"], ["safety_car", "incompatible_conditions"])
        self.assertEqual(dry["quality"]["included"], 0)
        self.assertEqual(mixed["status"], "insufficient_coverage")
        self.assertIn("condition_selection_required", mixed["quality"]["warnings"])
        self.assertEqual(result["quality"]["available"], 3)

    def test_jolpica_race_and_disabled_historical(self):
        with patch.object(historical.session_store, "read_manifest") as manifest:
            result = self.get_json(PATH + "1", policy="recorded", driver_a="Lando Norris", driver_b="Max Verstappen")
            manifest.assert_not_called()
        self.assertEqual(result["source"], "jolpica")
        self.assertEqual(result["comparison"]["laps"][0], {"lap": 1, "a_s": 91, "b_s": 92, "delta_s": -1})
        self.assertEqual(result["quality"]["uncertainty_counts"]["unknown_pit_coverage"], 4)
        self.assertIsNone(result["historical_revision"])

    def test_validated_local_revision_and_generated_rows(self):
        local = Mock(source="fastf1", revision="v1")
        local.observations.return_value = {"Lando Norris": {"laps": [
            {"lap": 1, "lap_us": 91_000_000, "pit_in_us": 0, "generated": False},
            {"lap": 2, "lap_us": None, "generated": True},
        ]}}
        with patch.object(historical, "open_session", return_value=local), patch.object(openf1, "pick_openf1_session") as pick:
            result = self.get_json(PATH + "1", policy="recorded")
            local.revision = "v2"
            local.observations.return_value["Lando Norris"]["laps"][0]["lap_us"] = 92_000_000
            updated = self.get_json(PATH + "1", policy="recorded")
            pick.assert_not_called()
        self.assertEqual((result["source"], result["historical_revision"]), ("fastf1", "v1"))
        driver = next(d for d in result["drivers"] if d["driver"] == "Lando Norris")
        self.assertTrue(driver["laps"][0]["pit_in"])
        self.assertIn("generated_lap", driver["laps"][1]["reasons"])
        self.assertEqual(driver["summary"]["median_pace_s"], 91)
        self.assertEqual(updated["historical_revision"], "v2")
        self.assertEqual(next(d for d in updated["drivers"] if d["recorded"])["summary"]["median_pace_s"], 92)

    def test_unavailable_sprint_and_recovery(self):
        clock = [0]
        cache.RACE_LAPS_CACHE.clock = cache.RACE_PACE_CACHE.clock = lambda: clock[0]
        with patch.object(jolpica, "load_lap_times_by_driver") as race:
            with patch.object(openf1, "pick_openf1_session", return_value=None) as pick:
                for _ in range(2):
                    result = self.get_json(PATH + "2", session="sprint")
                    self.assertEqual((result["source"], result["status"]), ("unavailable", "unavailable"))
                self.assertEqual(pick.call_count, 1)
            clock[0] = 15
            openf1.fetch_openf1.side_effect = lambda endpoint, **kw: [] if endpoint == "pit" else mock_openf1(endpoint, **kw)
            self.assertEqual(self.get_json(PATH + "2", session="sprint")["source"], "openf1")
            race.assert_not_called()

    def test_validation(self):
        for params in ({"policy": "clean_stint"}, {"session": "qualifying"}, {"conditions": "mixed"}):
            self.get_json(PATH + "1", status=422, **params)
        self.get_json(PATH + "1", status=400, season=1990)
        self.get_json(PATH + "1", status=400, conditions="dry")
        self.get_json(PATH + "1", status=400, driver_a="Lando Norris")
        self.get_json(PATH + "1", status=404, driver_a="Norris", driver_b="Max Verstappen")
        self.get_json(PATH + "99", status=404)
