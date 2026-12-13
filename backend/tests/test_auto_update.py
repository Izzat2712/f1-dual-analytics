import json
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import auto_update as auto
from app.season_data import retry_delay


def utc(day, hour):
    return datetime(2032, 6, day, hour, tzinfo=timezone.utc)


def event(sprint=False):
    race = {
        "season": "2032", "round": "1", "raceName": "Test Grand Prix",
        "date": "2032-06-13", "time": "14:00:00Z",
        "Circuit": {"circuitId": "test"},
        "FirstPractice": {"date": "2032-06-11", "time": "11:00:00Z"},
        "Qualifying": {"date": "2032-06-12", "time": "16:00:00Z"},
    }
    if sprint:
        race["Sprint"] = {"date": "2032-06-12", "time": "12:00:00Z"}
        race["SprintQualifying"] = {"date": "2032-06-11", "time": "15:00:00Z"}
    return race


def classification(kind, count=22):
    return [{
        "position": str(index), "Driver": {
            "driverId": f"driver{index}", "givenName": "Test", "familyName": str(index),
        },
        "Constructor": {"name": "Test Team"}, "Q1": "1:23.456",
        "laps": "10", "status": "Finished", "points": "0", "grid": str(index),
    } for index in range(1, count + 1)]


def api_results(race, kind, count=22, total=None):
    field = auto.RESULTS[kind][1]
    return {"MRData": {
        "total": count if total is None else total,
        "RaceTable": {"Races": [{**race, field: classification(kind, count)}] if count else []},
    }}


def season_data(race, **fields):
    summary = {"round": 1}
    return {
        "season": 2032, "driver_standings": [], "constructor_standings": [],
        "points_progression": [{"round": 1}], "constructor_points_progression": [{"round": 1}],
        "rounds_summary": [summary], "rounds": [{
            "round": 1, "race": race["raceName"], "date": race["date"], "track": {"name": "Test"},
            "summary": summary, "results": [], "qualifying": [], "sprint": [], **fields,
        }],
    }


def cache_payload(rows, *, laps=10):
    drivers = {row["driver"]: i for i, row in enumerate(rows, start=1)}
    return {
        "season": 2032, "round": 1, "session": "race", "cache_version": auto.POSITIONS_CACHE_VERSION,
        "source": "jolpica", "laps": [{"lap": i, **drivers} for i in range(laps + 1)],
        "drivers": [{"driver": name} for name in drivers],
        "completed_laps_by_driver": dict.fromkeys(drivers, laps),
    }


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data), encoding="utf-8")


class CalendarTests(unittest.TestCase):
    def test_planner_import_does_not_load_fastapi_or_require_site_packages(self):
        subprocess.run(
            [sys.executable, "-I", "-S", "-c",
             "import sys; sys.path.insert(0, sys.argv[1]); import auto_update; "
             "assert 'app.main' not in sys.modules",
             str(Path(auto.__file__).resolve().parent)],
            check=True,
        )

    def test_year_rollover_and_override(self):
        self.assertEqual(auto.season_years(utc(12, 17), None), [2032])
        january = datetime(2033, 1, 2, tzinfo=timezone.utc)
        self.assertEqual(auto.season_years(january, None), [2033, 2032])
        self.assertEqual(auto.season_years(january, 2025), [2025])

    def test_incomplete_calendar_is_rejected(self):
        with patch.object(auto, "fetch", return_value=api_results(event(), "race", total=2)):
            with self.assertRaisesRegex(ValueError, "Incomplete calendar"):
                auto.get_calendar(2032)

    def test_normal_weekend_checks_only_qualifying_after_its_start(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(auto, "get_calendar", return_value=[event()]),
            patch.object(auto, "get_classification", return_value=([{"driver": "Test"}], {})) as probe,
        ):
            plans = auto.plan_updates(Path(directory), utc(12, 17), None, None, "fast")
        self.assertEqual(plans[0]["refresh"], ["qualifying"])
        self.assertEqual([call.args[1] for call in probe.call_args_list], ["qualifying"])

    def test_sprint_can_arrive_before_qualifying_and_race(self):
        race = event(sprint=True)
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(auto, "get_calendar", return_value=[race]),
            patch.object(auto, "get_classification", return_value=([{"driver": "Test"}], {})) as probe,
        ):
            plans = auto.plan_updates(Path(directory), utc(12, 14), None, None, "fast")
        self.assertEqual(plans[0]["refresh"], ["sprint"])
        self.assertEqual([call.args[1] for call in probe.call_args_list], ["sprint"])

    def test_postponed_session_waits_for_results_and_slow_checks_continue(self):
        race = event()
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(auto, "get_calendar", return_value=[race]),
            patch.object(auto, "get_classification", return_value=([], {})) as probe,
        ):
            root = Path(directory)
            self.assertEqual(auto.plan_updates(root, utc(16, 17), None, None, "fast"), [])
            probe.assert_not_called()
            self.assertEqual(auto.plan_updates(root, utc(16, 17), None, None, "slow"), [])
            self.assertIn("race", [call.args[1] for call in probe.call_args_list])
            race["date"] = "2032-06-17"
            probe.reset_mock()
            auto.plan_updates(root, utc(16, 17), None, None, "slow")
            self.assertNotIn("race", [call.args[1] for call in probe.call_args_list])


class ValidationTests(unittest.TestCase):
    def test_availability_requires_complete_classification_and_identity(self):
        race = event()
        cases = [
            (api_results(race, "race", count=0), False),
            (api_results(race, "race", count=20, total=22), False),
            (api_results(race, "race", count=21), False),
            (api_results({**race, "raceName": "Another race"}, "race"), False),
            (api_results(race, "race"), True),
        ]
        for payload, ready in cases:
            with (
                self.subTest(ready=ready),
                patch.object(auto, "fetch", return_value=payload),
                patch.object(auto, "get_roster", return_value=(22, {f"driver{i}" for i in range(1, 23)})),
            ):
                rows, timing = auto.get_classification(race, "race")
                self.assertEqual(bool(rows), ready)
                self.assertEqual(bool(timing), ready)

    def test_existing_race_cannot_be_erased_by_season_rebuild(self):
        race = event()
        results = auto.classification_rows(2032, "race", {"Results": classification("race")})
        old = season_data(race, results=results)
        with patch.object(auto, "get_calendar", return_value=[race]):
            with self.assertRaisesRegex(ValueError, "lost published race"):
                auto.check_season(old, season_data(race), 2032, [])

    def test_published_qualifying_times_are_protected(self):
        race = event()
        original = [{"driver": "Test Driver", "position": 1, "team": "Team", "q1": "1:20", "q3": "1:19"}]
        partial = [{**original[0], "q3": None}]
        with (
            patch.object(auto, "get_calendar", return_value=[race]),
            patch.object(auto, "get_classification", return_value=(partial, {})),
        ):
            with self.assertRaisesRegex(ValueError, "lost published qualifying"):
                auto.check_season(season_data(race, qualifying=original), season_data(race, qualifying=partial), 2032, [])

    def test_duplicate_update_is_skipped(self):
        race = event()
        raw = {"Results": classification("race"), "QualifyingResults": classification("qualifying")}
        races = auto.classification_rows(2032, "race", raw)
        qualifying = auto.classification_rows(2032, "qualifying", raw)
        timing = {"winner": races[0]["driver"], "completed": {row["driver"]: 10 for row in races}}
        responses = {"race": (races, timing), "qualifying": (qualifying, {})}
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(auto, "get_calendar", return_value=[race]),
            patch.object(auto, "get_classification", side_effect=lambda _, kind: responses[kind]),
        ):
            root = Path(directory)
            write_json(auto.season_path(root, 2032), season_data(race, results=races, qualifying=qualifying))
            write_json(auto.cache_path(root, 2032, 1, "race"), cache_payload(races))
            self.assertEqual(auto.plan_updates(root, utc(13, 17), None, None, "fast"), [])

    def test_incomplete_or_regressed_timing_is_rejected(self):
        rows = [{"driver": "Winner"}, {"driver": "Runner-up"}]
        timing = {"winner": "Winner", "completed": {"Winner": 10, "Runner-up": 10}}
        full = cache_payload(rows)
        partial = cache_payload(rows, laps=9)
        self.assertTrue(auto.positions_valid(full, 2032, 1, "race", timing))
        self.assertFalse(auto.positions_valid(partial, 2032, 1, "race", timing))
        self.assertFalse(auto.keeps_timing(full, partial))
        full["completed_laps_by_driver"]["Runner-up"] = 0
        self.assertFalse(auto.positions_valid(full, 2032, 1, "race", timing))

    def test_dry_run_and_staging_only_copy_validated_generated_files(self):
        race = event()
        rows = [{"driver": "Winner"}]
        payload = cache_payload(rows)
        tasks = [{"race": race, "refresh": [], "timing": {
            "race": {"winner": "Winner", "completed": {"Winner": 10}},
        }}]

        def updater(scratch, year, round_no, kind, refresh):
            self.assertFalse(refresh)
            write_json(auto.cache_path(scratch, year, round_no, kind.lower()), payload)
            (scratch / "unrelated.txt").write_text("leave in scratch", encoding="utf-8")

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(auto, "run_updater", side_effect=updater),
            patch.object(auto, "timing_available", return_value=True),
        ):
            root = Path(directory)
            (root / "backend" / "app").mkdir(parents=True)
            (root / "backend" / "scripts").mkdir()
            (root / "update-gp.ps1").write_text("# Test", encoding="utf-8")
            write_json(auto.season_path(root, 2032), season_data(race, results=rows))
            subprocess.run(["git", "init", "-q"], cwd=root, check=True)
            subprocess.run(["git", "add", "."], cwd=root, check=True)
            subprocess.run(
                ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com",
                 "commit", "-qm", "Fixture"],
                cwd=root, check=True,
            )
            intended = auto.cache_path(root, 2032, 1, "race").relative_to(root)
            self.assertEqual(auto.prepare(root, tasks), [intended])
            self.assertFalse((root / intended).exists())
            self.assertEqual(auto.prepare(root, tasks, stage=True), [intended])
            staged = subprocess.check_output(["git", "diff", "--cached", "--name-only"], cwd=root, text=True)
            self.assertEqual(staged.splitlines(), [intended.as_posix()])
            self.assertFalse((root / "unrelated.txt").exists())

    def test_retry_after_is_respected(self):
        self.assertEqual(retry_delay("15", 0), 15)
        self.assertEqual(retry_delay("invalid", 2), 8)


if __name__ == "__main__":
    unittest.main()
