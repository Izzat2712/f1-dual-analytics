"""Offline teammate checks. Example constructors and drivers are fictional."""

import json
import sys
import unittest
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app import season_data
from app.analytics.teammates import build_teammate_comparisons
from app.core import cache
from app.main import app
from app.providers import jolpica, openf1
from app.services import season_comparisons, seasons


def result(driver, position, points=0, team="Example Racing", status="Finished", time=None):
    return dict(driver=driver, team=team, position=position, points=points, status=status, time=time)


def quali(driver, position, q1=None, q2=None, q3=None, **extra):
    return dict(driver=driver, position=position, q1=q1, q2=q2, q3=q3, **extra)


def event(round_no, race=(), qualifying=(), sprint=(), **extra):
    return dict(round=round_no, track={"name": "Example Circuit"}, results=list(race),
                qualifying=list(qualifying), sprint=list(sprint), **extra)


def snapshot(*events, season=2025):
    return {"season": season, "rounds": events, "generated_from": "offline fixture"}


class TeammateAnalyticsTests(unittest.TestCase):
    def test_constructor_membership_is_per_round_and_session(self):
        rounds = (
            event(1, [result("B Example", 3), result("Á Example", 1)], [
                quali("A Example", 1), quali("B Example", 2),
            ]),
            event(2, [result("A Example", 2), result("C Example", 3)],
                  [quali("A Example", 1)]),
            event(3, [result("A Example", 2, team="Example Works"),
                      result("B Example", 4, team="Example Works")],
                  [quali("Á Example", 1, team="Example Racing"), quali("C Example", 3, team="Example Racing")]),
        )
        payload = build_teammate_comparisons(snapshot(*reversed(rounds)))
        self.assertEqual(payload, build_teammate_comparisons(snapshot(*rounds)))
        self.assertEqual(payload["constructors"], ["Example Racing", "Example Works"])
        former, substitute, switched = payload["pairings"]
        self.assertEqual(former["shared_rounds"], [1])
        self.assertEqual(former["race"]["wins"], [1, 0])
        self.assertEqual(former["qualifying"]["wins"], [1, 0])
        self.assertEqual(substitute["shared_rounds"], [2, 3])
        self.assertEqual(substitute["events"][0]["qualifying"]["rows"][1], None)
        self.assertEqual(substitute["events"][1]["race"]["rows"][0]["reason"], "different_constructor")
        self.assertEqual(substitute["points"]["race"]["eligible"], 1)
        self.assertEqual(switched["drivers"], former["drivers"])
        self.assertEqual(switched["shared_rounds"], [3])

    def test_conflicting_or_absent_same_round_evidence_stays_unresolved(self):
        data = snapshot(
            event(1, [result("A", 1), result("B", 2)], [quali("A", 1), quali("B", 2), quali("C", 3)],
                  [result("A", 1, team="Example Works")]),
            event(2, [result("A", 1), result("B", 2)], [quali("A", 1), quali("B", 2)],
                  [result("A", 1, team="Example Works")],
                  sprint_qualifying=[{"driver": "A", "team": "Example Racing"}]),
        )
        data["driver_standings"] = [{"driver": "C", "team": "Example Racing"}]
        payload = build_teammate_comparisons(data)
        self.assertEqual(payload["coverage"]["unresolved_qualifying"], [{"round": 1, "count": 2}, {"round": 2, "count": 1}])
        self.assertEqual(len(payload["pairings"]), 1)
        pair = payload["pairings"][0]
        self.assertEqual(pair["qualifying"]["comparable"], 0)
        self.assertEqual(pair["qualifying"]["exclusion_reasons"], {"unresolved_identity": 2})

    def test_latest_common_times_and_independent_qualifying_denominators(self):
        a = result("A", 1)
        b = result("B", 2)
        classifications = [
            [quali("A", 1, "1:21.000", "1:20.000", "1:19.000"), quali("B", 2, "1:22.000", "1:21.000", "1:19.200")],
            [quali("A", 2, "1:21.000", "1:20.500", "1:18.000"), quali("B", 1, "1:20.000", "1:20.000", "NaN")],
            [quali("A", 1, "1:20.000", "1:19.000"), quali("B", 1, "1:20.000", "+1.25")],
            [quali("A", 0, "1:21.000"), quali("B", 2, "1:21.100")],
            [quali("A", 3, q3="1:20.000"), quali("B", 4, q1="1:23.000")],
        ]
        data = snapshot(*(event(index, [a, b], rows) for index, rows in enumerate(classifications, 1)))
        pair, = build_teammate_comparisons(data)["pairings"]
        timed = [item["qualifying"] for item in pair["events"]]
        self.assertEqual([(q["segment"], q["delta_seconds"]) for q in timed],
                         [("Q3", -0.2), ("Q2", 0.5), ("Q1", 0), ("Q1", -0.1), (None, None)])
        self.assertEqual(timed[-1]["timing_exclusion"], "no_common_valid_segment")
        self.assertEqual(pair["qualifying"]["median_delta_seconds"], -0.05)
        self.assertEqual(pair["qualifying"]["wins"], [2, 1])
        self.assertEqual(pair["qualifying"]["ties"], 1)
        self.assertEqual(pair["qualifying"]["average_position"], [1.75, 2])
        self.assertEqual(pair["qualifying"]["poles"], [2, 2])
        self.assertEqual(pair["qualifying"]["comparable"], 4)
        self.assertEqual(pair["qualifying"]["timed"], 4)
        self.assertNotEqual([q["outcome"] is not None for q in timed], [q["segment"] is not None for q in timed])

    def test_race_finish_evidence_exclusions_and_retirements(self):
        excluded = ["DNS", "DNF", "Disqualified", "Withdrew", "unrecognized", "Collision damage"]
        events = [
            event(1, [result("A", 1, 25), result("B", 2, 18, status="+1 Lap")]),
            event(2, [result("A", 3), result("B", 3, status="Lapped")]),
            *(event(index, [result("A", 2), result("B", 3, status=status, time="+1.500")])
              for index, status in enumerate(excluded, 3)),
        ]
        pair, = build_teammate_comparisons(snapshot(*events))["pairings"]
        race = pair["race"]
        self.assertEqual(race["wins"], [1, 0])
        self.assertEqual(race["ties"], 1)
        self.assertEqual(race["comparable"], sum(race["wins"]) + race["ties"])
        self.assertEqual(race["average_position"], [2, 2.5])
        self.assertEqual(race["race_wins"], [1, 0])
        self.assertEqual(race["podiums"], [8, 2])
        self.assertEqual(race["excluded"], 6)
        self.assertEqual(race["retirements"], [0, 2])
        self.assertEqual(race["exclusion_reasons"], {
            "did_not_start": 1, "retired": 2, "disqualified": 1, "withdrawn": 1, "missing_finish_evidence": 1,
        })

    def test_sprint_coverage_and_awarded_points_progression(self):
        data = snapshot(
            event(1, [result("A", 1, 25), result("B", 12, 0)]),
            event(2, [result("A", 3, 15), result("B", 2, 18)], sprint=[
                result("A", 7, 2, status=None, time="+1.500"),
                result("B", 8, 1, status=None),
            ]),
            event(3, [result("A", 4, None), result("B", 3, 15)], sprint=[
                result("A", 10, 0, status=None, time="+4.000"),
                result("B", 9, 0, status=None, time="+3.000"),
            ]),
            event(4, [result("A", 10, 1), result("B", 12, 0)]),
        )
        pair, = build_teammate_comparisons(data)["pairings"]
        self.assertEqual(pair["sprint"]["wins"], [0, 1])
        self.assertEqual(pair["sprint"]["comparable"], 1)
        self.assertEqual(pair["sprint"]["exclusion_reasons"], {"missing_finish_evidence": 1})
        self.assertEqual(pair["events"][1]["sprint"]["rows"][1]["points"], 1)
        self.assertEqual(pair["events"][0]["race"]["rows"][1]["points"], 0)
        self.assertIsNone(pair["events"][2]["race"]["rows"][0]["points"])
        self.assertEqual(pair["points"]["race"], {"eligible": 4, "recorded": [3, 4], "totals": [None, 33]})
        self.assertEqual(pair["points"]["sprint"], {"eligible": 2, "recorded": [2, 2], "totals": [2, 1]})
        self.assertEqual(pair["points"]["combined"], {"eligible": 6, "recorded": [5, 6], "totals": [None, 34]})
        self.assertEqual(pair["points_progression"], [
            {"round": 1, "points": [25, 0]}, {"round": 2, "points": [42, 19]},
            {"round": 3, "points": [None, 34]}, {"round": 4, "points": [None, 34]},
        ])


class TeammateRouteTests(unittest.TestCase):
    def setUp(self):
        stack = self.enterContext(ExitStack())
        self.client = TestClient(app)  # Avoid startup warming and its unrelated requests.
        stack.enter_context(patch.object(cache, "TEAMMATES_CACHE", cache.TTLCache(8, 900)))
        forbidden = AssertionError("Teammates must use the published snapshot only")
        for module, name in (
            (jolpica, "fetch"), (openf1, "fetch_openf1"), (season_data, "urlopen"),
            (seasons, "apply_live_round_overlay"),
        ):
            stack.enter_context(patch.object(module, name, side_effect=forbidden))

    def test_cache_reuses_snapshot_and_invalidates_when_file_changes(self):
        directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.object(season_data, "DATA_DIR", Path(directory)))
        reader = self.enterContext(patch.object(season_comparisons, "read_season_snapshot", wraps=season_data.read_season_snapshot))
        path = season_data.season_file(2026)
        data = snapshot(event(1, [result("A", 1), result("B", 2)]), season=2026)
        data["points_progression"] = [{"round": 1}]
        path.write_text(json.dumps(data), encoding="utf-8")
        url = "/api/casual/teammates?season=2026"
        first = self.client.get(url)
        self.assertEqual(first.status_code, 200)
        self.assertEqual(first.json()["source"], "published_season_snapshot")
        self.assertEqual(self.client.get(url).json(), first.json())
        self.assertEqual(reader.call_count, 1)
        data["rounds"] += (event(2, [result("B", 1), result("A", 2)]),)
        path.write_text(json.dumps(data), encoding="utf-8")
        refreshed = self.client.get(url)
        self.assertEqual(refreshed.json()["pairings"][0]["race"]["wins"], [1, 1])
        self.assertEqual(reader.call_count, 2)
        self.assertEqual(self.client.get("/api/casual/teammates?season=1900").status_code, 400)
        self.assertEqual(self.client.get("/api/casual/teammates?season=abc").status_code, 422)

    def test_published_seasons_reconcile_without_providers(self):
        for season in range(2021, 2027):
            with self.subTest(season=season):
                response = self.client.get("/api/casual/teammates", params={"season": season})
                self.assertEqual(response.status_code, 200)
                payload = response.json()
                self.assertEqual(payload["season"], season)
                self.assertTrue(payload["pairings"])
                for pair in payload["pairings"]:
                    for key in ("race", "qualifying", "sprint"):
                        item = pair[key]
                        self.assertEqual(item["comparable"], sum(item["wins"]) + item["ties"])
                    self.assertEqual(pair["shared_rounds"], sorted(set(pair["shared_rounds"])))
                    self.assertEqual(pair["points"]["combined"]["totals"], pair["points_progression"][-1]["points"])
