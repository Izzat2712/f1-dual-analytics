"""Race Control contracts using illustrative, offline OpenF1 fixtures."""

from unittest import TestCase
from unittest.mock import patch

from test_api_contracts import OfflineApiCase
from app.analytics.race_control import interruption_intervals, normalize_events, summarize
from app.core import cache
from app.providers import openf1
from app.providers.transport import ProviderError

PATH = "/api/engineering/race-control/"


def message(minute, text, *, category="Flag", lap=None, flag=None, scope="Track", **extra):
    return dict(date=f"2025-03-16T04:{minute:02d}:00+00:00" if minute is not None else None,
                message=text, category=category, lap_number=lap, flag=flag, scope=scope, **extra)


class RaceControlNormalizationTests(TestCase):
    def test_order_flags_duplicate_and_unresolved_values(self):
        yellow = message(2, "YELLOW IN SECTOR 7", flag="YELLOW", lap=4, scope="Sector", sector=7)
        untimed = message(None, "  Recorded verbatim  ", category="NewCategory", scope=None)
        events = normalize_events([
            message(4, "BLUE FLAG FOR CAR 44", flag="BLUE", lap=5, scope="Driver", driver_number=44),
            yellow, dict(yellow, date="2025-03-16T05:02:00+01:00"), dict(yellow, date="2025-03-16T04:03:00Z"),
            message(3, "DOUBLE YELLOW", flag="DOUBLE YELLOW", lap=4),
            message(1, "GREEN FLAG", flag="GREEN"), untimed, untimed,
            message(5, "CHEQUERED FLAG", flag="CHEQUERED", lap=9),
        ], {})
        self.assertEqual([e["category"] for e in events], [
            "green_flag", "yellow_flag", "yellow_flag", "double_yellow_flag",
            "blue_flag", "chequered_flag", "other", "other",
        ])
        self.assertEqual((events[1]["scope"], events[1]["sector"], events[3]["scope"]), ("sector", 7, "track"))
        self.assertEqual((events[4]["driver_number"], events[4]["driver"]), (44, None))
        self.assertEqual((events[-1]["lap"], events[-1]["timestamp"], events[-1]["driver"]), (None, None, None))
        self.assertEqual(events[-1]["message"], "  Recorded verbatim  ")
        self.assertEqual(events[-1]["provider_category"], "NewCategory")
        self.assertEqual(len({e["id"] for e in events}), len(events))
        self.assertEqual(summarize(events, available=True)["yellow_notifications"], 3)

    def test_explicit_actions_and_interruption_evidence(self):
        def safety(minute, text, lap):
            return message(minute, text, category="SafetyCar", lap=lap)

        def status(minute, text, lap):
            return message(minute, text, category="SessionStatus", lap=lap)

        events = normalize_events([
            status(1, "SESSION STARTED", 1), safety(2, "SAFETY CAR DEPLOYED", 5),
            safety(3, "SAFETY CAR IN THIS LAP", 6), safety(4, "SAFETY CAR WITHDRAWN", 7),
            safety(5, "VIRTUAL SAFETY CAR DEPLOYED", 8), safety(6, "VSC ENDING", 9),
            message(7, "GREEN FLAG", lap=10, flag="GREEN"),
            message(8, "RED FLAG", flag="RED", lap=11), status(9, "SESSION SUSPENDED", 11),
            status(12, "SESSION RESUMED", None),
            message(13, "INCIDENT INVOLVING CAR 44 NOTED", category="Other"),
            message(14, "CAR 44 UNDER INVESTIGATION FOR FAILING TO SERVE A PENALTY", category="Other"),
            message(15, "FIA STEWARDS: 5 SECOND TIME PENALTY FOR CAR 44", category="Other"),
            message(16, "NO FURTHER ACTION", category="Other"),
        ], {})
        self.assertEqual([e["category"] for e in events[-4:]], ["investigation", "investigation", "penalty", "other"])
        self.assertEqual(summarize(events, available=True), dict(
            yellow_notifications=0, red_notifications=1, safety_car_deployments=1,
            virtual_safety_car_deployments=1, penalty_notifications=1, session_status_notifications=3,
        ))
        sc, vsc, red = interruption_intervals(events)
        self.assertEqual((sc["kind"], sc["start_lap"], sc["end_lap"]), ("safety_car", 5, 7))
        self.assertIsNone(vsc["end_event_id"])
        self.assertIsNone(vsc["end_lap"])
        self.assertIsNone(vsc["end_timestamp"])
        self.assertEqual((red["kind"], red["start_lap"], red["end_lap"]), ("red_flag", 11, None))
        self.assertEqual(red["end_event_id"], events[9]["id"])
        vsc_start = safety(5, "VSC DEPLOYED", 8)
        timed_end = safety(7, "VIRTUAL SAFETY CAR ENDED", 10)
        untimed_end = safety(None, "VIRTUAL SAFETY CAR ENDED", None)
        self.assertEqual(interruption_intervals(normalize_events([vsc_start, timed_end], {}))[0]["end_lap"], 10)
        self.assertIsNone(interruption_intervals(normalize_events([vsc_start, timed_end, untimed_end], {}))[0]["end_timestamp"])
        red_flags = [message(2, "RED FLAG", flag="RED", lap=3), message(5, "RED FLAG", flag="RED", lap=8),
                     status(12, "SESSION RESUMED", 9)]
        self.assertEqual([interval["end_lap"] for interval in interruption_intervals(normalize_events(red_flags, {}))],
                         [None, 9])


class RaceControlApiTests(OfflineApiCase):
    def setUp(self):
        super().setUp()
        self.calls = []
        self.events = {
            100: [message(2, "BLUE FLAG", flag="BLUE", driver_number=44, scope="Driver", session_key=100)],
            200: [message(1, "SPRINT STARTED", category="SessionStatus", lap=1, session_key=200)],
        }
        self.include_sprint = True
        openf1.fetch_openf1.side_effect = self.provider

    def provider(self, endpoint, **params):
        self.calls.append((endpoint, params))
        if endpoint == "sessions":
            return [
                dict(session_key=99, session_name="Race", date_start="2025-03-15T04:00:00Z", country_name="Australia"),
                dict(session_key=100, session_name="Race", date_start="2025-03-16T04:00:00Z", country_name="Australia"),
                dict(session_key=105, session_name="Race", date_start="2025-03-23T04:00:00Z", country_name="China"),
            ] + ([dict(session_key=200, session_name="Sprint", date_start="2025-03-22T04:00:00Z", country_name="China")]
                 if self.include_sprint else [])
        if endpoint == "race_control":
            rows = self.events.get(params["session_key"], [])
            if isinstance(rows, ProviderError):
                raise rows
            return rows
        if endpoint == "drivers":
            return [dict(driver_number=44, full_name="Lewis Hamilton", team_name="Ferrari", session_key=100)]
        self.fail(f"Unexpected OpenF1 resource {endpoint}")

    def race_control_keys(self):
        return [params["session_key"] for endpoint, params in self.calls if endpoint == "race_control"]

    def test_exact_race_and_sprint_identity_and_validation(self):
        self.events[200] += [dict(self.events[100][0])]
        race = self.get_json(PATH + "1")
        sprint = self.get_json(PATH + "2", session="sprint")
        self.assertEqual(self.race_control_keys(), [100, 200])
        self.assertEqual((race["season"], race["round"], race["session"], race["source"], race["availability"]),
                         (2025, 1, "race", "openf1", "available"))
        self.assertEqual((race["events"][0]["driver"], race["events"][0]["team"]), ("Lewis Hamilton", "Ferrari"))
        self.assertIn("Some events have no recorded lap reference.", race["limitations"])
        self.assertEqual((sprint["session"], [e["message"] for e in sprint["events"]]), ("sprint", ["SPRINT STARTED"]))
        self.get_json(PATH + "999", status=404)
        self.get_json(PATH + "1", session="qualifying", status=422)
        self.get_json(PATH + "1", season=2099, status=400)

    def test_missing_sprint_empty_and_unavailable_result_recovery(self):
        self.include_sprint = False
        clock = [100]
        with patch.object(cache, "RACE_CONTROL_CACHE", cache.TTLCache(24, 300, clock=lambda: clock[0])):
            missing = self.get_json(PATH + "2", session="sprint")
            self.assertEqual((missing["availability"], missing["source"]), ("unavailable", "unavailable"))
            self.assertTrue(all(value is None for value in missing["summary"].values()))
            self.assertEqual(self.race_control_keys(), [])
            self.include_sprint = True
            self.events[200] = []
            clock[0] += 14
            self.assertEqual(self.get_json(PATH + "2", session="sprint"), missing)
            clock[0] += 1
            empty = self.get_json(PATH + "2", session="sprint")
            self.assertEqual((empty["availability"], empty["source"], empty["events"]), ("empty", "openf1", []))
            self.assertTrue(all(value == 0 for value in empty["summary"].values()))
            clock[0] += 15
            self.assertEqual(self.get_json(PATH + "2", session="sprint"), empty)
            self.assertEqual(self.race_control_keys(), [200])

    def test_transient_failure_recovery_and_snapshot_revision(self):
        original = self.events[100]
        self.events[100] = ProviderError("timed out", 503)
        clock = [100]
        with patch.object(cache, "RACE_CONTROL_CACHE", cache.TTLCache(24, 300, clock=lambda: clock[0])):
            failed = self.get_json(PATH + "1")
            self.assertEqual((failed["availability"], failed["source"], failed["events"]), ("retrieval_failed", "unavailable", []))
            self.assertEqual(self.get_json(PATH + "1"), failed)
            self.events[100] = original
            clock[0] += 15
            recovered = self.get_json(PATH + "1")
            self.assertEqual(self.get_json(PATH + "1"), recovered)
            self.assertEqual(self.race_control_keys(), [100, 100])
            with patch.object(cache, "season_revision", return_value=("updated",)):
                self.assertEqual(self.get_json(PATH + "1"), recovered)
            self.assertEqual(self.race_control_keys(), [100, 100, 100])
