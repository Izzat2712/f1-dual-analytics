"""Offline sector, ideal-lap and recorded measurement contracts."""

from unittest.mock import Mock, patch

from test_api_contracts import OfflineApiCase
from app.analytics.session_insights import analyze_insights
from app.core import cache
from app.providers import jolpica, openf1
from app.services import historical

PATH = "/api/engineering/session-insights/"


def lap(number, sectors, duration=90, **fields):
    return {"lap": number, "session_kind": "race", "lap_us": round(duration * 1_000_000),
            "sectors_us": [None if x is None else x * 1_000_000 for x in sectors], **fields}


def entry(name, *rows, team="Red"):
    return {"driver": name, "team": team, "laps": list(rows)}


class SessionInsightsTests(OfflineApiCase):
    def test_independent_ranks_samples_and_missing_sectors(self):
        a, b, c = analyze_insights([
            entry("A", lap(2, [30, 32, None]), lap(3, [29, 33, None])),
            entry("B", lap(2, [29, 30, 31])),
            entry("C", lap(2, [30, 29, 31])),
        ], "timing_only")["drivers"]
        self.assertEqual(a["sectors"][0], dict(best_s=29, median_s=29.5, lap=3, count=2, rank=1, gap_s=0))
        self.assertEqual([d["sectors"][0]["rank"] for d in (a, b, c)], [1, 1, 3])
        self.assertEqual([d["sectors"][1]["rank"] for d in (a, b, c)], [3, 2, 1])
        self.assertEqual(a["sectors"][1]["gap_s"], 3)
        self.assertIsNone(a["sectors"][2]["rank"])
        self.assertIsNone(a["ideal"]["ideal_s"])
        self.assertIsNone(a["laps"][0]["sectors_s"][2])

    def test_comparable_ideal_uses_only_complete_laps(self):
        a = entry("A", lap(2, [28, 32, 30]), lap(3, [29, 30, 32], 91), lap(4, [25, None, 32], 88))
        driver = analyze_insights([a], "timing_only")["drivers"][0]
        self.assertEqual(driver["fastest_recorded_s"], 88)
        self.assertEqual(driver["ideal"], dict(ideal_s=85, sector_laps=[4, 3, 2], complete_count=2,
                         actual_s=90, actual_lap=2, comparable_ideal_s=88, comparable_sector_laps=[2, 3, 2],
                         difference_s=2, limitation=None))

    def test_disjoint_sectors_and_contradictory_totals(self):
        entries = [entry("A", lap(2, [30, None, 30]), lap(3, [None, 30, None]))]
        entries.extend(entry(str(t), lap(2, [30] * 3, t)) for t in (89.999, 91, 90))
        a, b, c, d = [x["ideal"] for x in analyze_insights(entries, "recorded")["drivers"]]
        self.assertEqual(a["ideal_s"], 90)
        for result in (a, b, c):
            self.assertIsNone(result["difference_s"])
            self.assertTrue(result["limitation"])
        self.assertEqual(d["difference_s"], 0)

    def test_invalid_rows_and_independent_measurement_points(self):
        readings = {"st": 400, "i1": 320}
        a = entry("A", lap(2, [0, -1, float("inf")], speeds_kmh={"st": 310, "i1": float("nan")}),
                  lap(3, [20] * 3, generated=True, speeds_kmh=readings),
                  lap(4, [20] * 3, valid=False, speeds_kmh=readings),
                  lap(5, [None] * 3, speeds_kmh={"st": 320, "i2": 0}))
        b = entry("B", lap(1, [30] * 3, speeds_kmh={"st": 321, "i2": 210}))
        c = entry("C", lap(2, [None] * 3, speeds_kmh={"st": 320}), team="Blue")
        result = analyze_insights([a, b, c], "timing_only")
        self.assertEqual(result["availability"], dict(sectors=False, ideal=False, speeds=dict(st=True, i1=False, i2=True)))
        self.assertEqual(result["drivers"][0]["speeds"]["st"],
                         dict(max_kmh=320, median_kmh=315, lap=5, driver="A", rank=2, gap_kmh=1, count=2))
        self.assertEqual(result["constructors"][0]["speeds"]["st"]["driver"], "B")
        self.assertEqual(result["constructors"][1]["speeds"]["st"]["rank"], 2)
        self.assertIsNone(result["drivers"][0]["speeds"]["i2"]["max_kmh"])

    def test_representative_selection_and_insufficient_evidence(self):
        flags = dict(pit_in=False, pit_out=False, accurate=True, generated=False, reconstructed=False,
                     deleted=False, track_status=["green"])
        a = entry("A", lap(2, [30] * 3, conditions="dry", **flags),
                  lap(3, [31] * 3, 93, conditions="wet", **flags), lap(4, [20] * 3, 60))
        mixed = analyze_insights([a], "representative")
        self.assertIn("condition_selection_required", mixed["diagnostics"]["warnings"])
        self.assertFalse(mixed["availability"]["ideal"])
        wet = analyze_insights([a], "representative", "wet")
        self.assertEqual(wet["drivers"][0]["ideal"]["ideal_s"], 93)
        self.assertFalse(wet["availability"]["speeds"]["st"])

    def test_shared_openf1_sprint_and_speed_without_duration(self):
        def provider(endpoint, **query):
            if endpoint == "drivers":
                return [dict(driver_number=44, full_name="Lewis Hamilton")]
            if endpoint == "laps":
                return [dict(driver_number=44, lap_number=2, lap_duration=90, duration_sector_1="29.125",
                             duration_sector_2=31, duration_sector_3=29.875, st_speed=310, i1_speed=222),
                        dict(driver_number=44, lap_number=3, st_speed="322", i2_speed=218),
                        dict(driver_number=44, lap_number=4, session_key=999, st_speed=400)]
            self.assertIn(endpoint, ("pit", "stints"))
            return []

        openf1.fetch_openf1.side_effect = provider
        with patch.object(openf1, "pick_openf1_session", return_value={"session_key": 55}), \
                patch.object(historical.session_store, "read_manifest") as manifest:
            self.get_json("/api/engineering/race-pace/2", session="sprint")
            result = self.get_json(PATH + "2", session="sprint")
            strict = self.get_json(PATH + "2", session="sprint", policy="representative", conditions="dry")
            manifest.assert_not_called()
        self.assertEqual((result["source"], result["session"], result["policy"]), ("openf1", "sprint", "timing_only"))
        driver = next(d for d in result["drivers"] if d["driver"] == "Lewis Hamilton")
        self.assertEqual(driver["team"], "Ferrari")
        self.assertEqual(driver["laps"][0]["sectors_s"], [29.125, 31, 29.875])
        self.assertEqual([driver["speeds"][k]["max_kmh"] for k in ("st", "i1", "i2")], [322, 222, 218])
        self.assertEqual(strict["coverage"]["included"], 0)
        self.assertEqual(strict["coverage"]["sector_status"], "insufficient_coverage")
        self.assertTrue(strict["availability"]["speeds"]["st"])
        self.assertEqual([c.args[0] for c in openf1.fetch_openf1.call_args_list].count("laps"), 1)

    def test_exact_session_and_recovery_with_speed_only_race(self):
        clock = [0]
        cache.RACE_LAPS_CACHE.clock = lambda: clock[0]
        rows = {"sessions": [dict(session_key=55, session_name="Race", country_name="Australia",
                                  date_start="2025-03-16T04:00:00Z")],
                "drivers": [dict(driver_number=4, full_name="Lando Norris")],
                "laps": [], "pit": [], "stints": []}
        openf1.fetch_openf1.side_effect = lambda endpoint, **kwargs: rows[endpoint]
        with patch.object(jolpica, "load_lap_times_by_driver") as race:
            self.assertEqual(self.get_json(PATH + "1")["source"], "unavailable")
            rows["laps"].append(dict(driver_number=4, lap_number=1, st_speed=311))
            clock[0] = 15
            result = self.get_json(PATH + "1")
            self.assertTrue(result["availability"]["speeds"]["st"])
            self.assertFalse(result["availability"]["sectors"])
            self.assertEqual(self.get_json(PATH + "1", session="sprint")["source"], "unavailable")
            clock[0] = 31
            self.get_json(PATH + "1")
            race.assert_not_called()
        self.assertEqual([c.args[0] for c in openf1.fetch_openf1.call_args_list].count("laps"), 2)

    def test_opt_in_historical_sector_only_and_validation(self):
        local = Mock(source="fastf1", revision="local-v1")
        local.observations.return_value = {"Lando Norris": {"laps": [lap(2, [30] * 3)]}}
        with patch.object(historical, "open_session", return_value=local):
            result = self.get_json(PATH + "1")
        self.assertEqual((result["source"], result["historical_revision"]), ("fastf1", "local-v1"))
        self.assertTrue(result["availability"]["ideal"])
        self.assertFalse(any(result["availability"]["speeds"].values()))
        openf1.fetch_openf1.assert_not_called()
        self.get_json(PATH + "1", status=422, session="qualifying")
        self.get_json(PATH + "1", status=400, conditions="dry")
        self.get_json(PATH + "99", status=404)
