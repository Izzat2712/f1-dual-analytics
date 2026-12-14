"""Offline interval observations, deliberately asynchronous."""
from unittest import TestCase
from unittest.mock import patch

from test_api_contracts import OfflineApiCase
from app.analytics.race_gaps import analyze, measurement, micros
from app.core import cache
from app.providers import openf1
from app.providers.transport import ProviderError, request_scope, revision_key

PATH = "/api/engineering/race-gaps/1"
fetch_openf1 = openf1.fetch_openf1


def row(second, gap=None, interval=None, car=44, **extra):
    return dict(session_key=100, date=f"2025-03-16T04:00:{second:02d}.000123Z",
                driver_number=car, gap_to_leader=gap, interval=interval, **extra)


class AnalysisTests(TestCase):
    def test_units_order_duplicates_and_denominator(self):
        rows = [row(8, "+2 LAPS", "+1 LAP"), row(4, 1, 1), row(0, 0, 0),
                row(4, 1, 1), row(5), row(6, 2, 3)]
        driver = analyze(rows, [], {})[0]
        self.assertEqual([s[1] for s in driver["samples"]], [0, 1, None, 2, "+2 LAPS"])
        self.assertEqual(driver["valid_intervals"], 3)
        self.assertEqual([c["count"] for c in driver["close"]], [1, 2, 2])
        self.assertEqual(driver["close"][1]["percent"], 66.67)
        self.assertIsNone(driver["gap_change"])
        self.assertEqual(driver["samples"][0][0] % 1000000, 123)
        for invalid in (True, -1, float("inf"), float("nan"), "nan", "0 LAP", "--"):
            self.assertIsNone(measurement(invalid))

    def test_as_of_leader_change_conflict_expiry_and_unresolved_null(self):
        positions = [row(1, position=2), row(2, car=4, position=1),
                     row(4, car=4, position=3), row(4, car=3, position=1),
                     row(6, car=5, position=1)]
        d = analyze([row(t, t) for t in [0, 1, 2, 4, 6, 15]], positions, {})[0]
        self.assertEqual([s[3:] for s in d["samples"]], [
            [None, None, None], [2, None, None], [2, 4, 4], [2, 3, 3],
            [2, None, None], [None, None, None]])
        self.assertEqual(d["gap_change"], {"unit": "seconds", "value": 15})
        self.assertIsNone(d["close"][0]["percent"])
        self.assertEqual(analyze([row(1, "+1 LAP"), row(3, "+3 LAPS")], [], {})[0]["gap_change"],
                         {"unit": "laps", "value": 2})


class GapApiTests(OfflineApiCase):
    def setUp(self):
        super().setUp()
        self.rows = [row(2, 1, 1), dict(row(3), session_key=101)]
        self.calls = []
        openf1.fetch_openf1.side_effect = self.fetch

    def fetch(self, path, **params):
        self.calls.append(path)
        if path == "sessions":
            self.assertEqual(params["session_name"], "Race")
            return [dict(session_key=100, session_name="Race", date_start=row(0)["date"], country_name="Australia")]
        self.assertEqual(params["session_key"], 100)
        if path == "intervals":
            if isinstance(self.rows, Exception):
                raise self.rows
            return self.rows
        if path == "position":
            return [row(1, position=2)]
        if path == "drivers":
            return [dict(row(0), full_name="Lewis Hamilton", team_name="Ferrari")]
        self.fail(path)

    def test_validation_and_unsupported(self):
        self.assertEqual(self.get_json(PATH, session="sprint")["availability"], "unsupported")
        self.get_json(PATH, session="quali", status=422)
        self.get_json(PATH, season=2099, status=400)
        self.get_json(PATH + "99", status=404)
        self.assertFalse(self.calls)

    def test_exact_session_cache_and_late_context(self):
        data = self.get_json(PATH)
        self.assertEqual(data["coverage"]["count"], 1)
        self.assertEqual(data["drivers"][0]["driver"], "Lewis Hamilton")
        self.assertEqual(data["drivers"][0]["samples"][0][3], 2)
        self.assertEqual(data["pits"], [])
        with request_scope(2025) as rev:
            cache.PIT_OBSERVATIONS_CACHE.load((revision_key(), "openf1", 100),
                lambda: [{"timestamp": row(2)["date"], "provider_driver": 44}])
            cache.RACE_CONTROL_CACHE.load((2025, 1, "race", rev, "openf1"), lambda: {"interruptions": [
                dict(start_timestamp=row(0)["date"], end_timestamp=row(4)["date"], kind="safety_car"),
                dict(start_timestamp=row(5)["date"], end_timestamp=None, kind="red_flag")]})
        updated = self.get_json(PATH)
        self.assertEqual(updated["pits"], [[micros(row(2)["date"]), 44]])
        self.assertEqual(len(updated["interruptions"]), 1)
        self.assertEqual(self.calls, ["sessions", "intervals", "position", "drivers"])

    def test_recovery_and_successful_empty(self):
        now = [0]
        with patch.object(cache, "RACE_GAPS_CACHE", cache.TTLCache(4, 300, clock=lambda: now[0])):
            self.rows = ProviderError("timed out", 503)
            self.assertEqual(self.get_json(PATH)["availability"], "retrieval_failed")
            self.rows = []
            now[0] = 14
            self.assertEqual(self.get_json(PATH)["availability"], "retrieval_failed")
            now[0] = 15
            self.assertEqual(self.get_json(PATH)["availability"], "empty")
            now[0] = 314
            self.assertEqual(self.get_json(PATH)["source"], "openf1")
            self.assertEqual(self.calls.count("intervals"), 2)

    def test_limit_withholds_whole_series(self):
        with patch("app.services.race_gaps.MAX_ROWS", 0):
            self.assertEqual(self.get_json(PATH)["diagnostics"]["reason"], "row_limit")

    def test_interval_payloads_are_uncached_but_supported_analysis_is_reused(self):
        now = [0]
        cache.RACE_GAPS_CACHE.clock = lambda: now[0]
        openf1.fetch_openf1.side_effect = lambda path, **query: (
            fetch_openf1(path, **query) if path == "intervals" else self.fetch(path, **query)
        )
        with patch("app.services.race_gaps.MAX_ROWS", 1), patch.object(
            openf1, "get_openf1_access_token", return_value=""
        ), patch.object(openf1, "read_json", side_effect=[
            [row(2, 1, 1), row(3, 2, 2)], self.rows
        ]) as read:
            data = self.get_json(PATH)
            self.assertEqual(data["availability"], "unavailable")
            self.assertEqual(data["diagnostics"]["reason"], "row_limit")
            self.assertEqual(data["drivers"], [])
            self.assertEqual(self.calls, ["sessions"])
            now[0] = 14
            self.assertEqual(self.get_json(PATH), data)
            now[0] = 15
            supported = self.get_json(PATH)
            self.assertEqual(supported["availability"], "available")
            self.assertEqual(supported["coverage"]["count"], 1)
            now[0] = 314
            self.assertEqual(self.get_json(PATH), supported)
            self.assertEqual(read.call_count, 2)
            for store in vars(cache).values():
                if isinstance(store, cache.TTLCache):
                    self.assertFalse(any("intervals" in repr(key) for key, _ in store.items()))

    def test_optional_failures_leave_measurements_usable(self):
        def partial(path, **params):
            if path in ("position", "drivers"):
                raise ProviderError("timed out", 503)
            return self.fetch(path, **params)

        openf1.fetch_openf1.side_effect = partial
        data = self.get_json(PATH)
        self.assertEqual(data["availability"], "available")
        self.assertEqual(data["drivers"][0]["samples"][0][1:], [1, 1, None, None, None])
        self.assertCountEqual(data["diagnostics"]["missing_resources"], ["position", "drivers"])
