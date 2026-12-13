import io
import json
import os
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timezone
from email.message import Message
from threading import Event
from unittest.mock import Mock, patch
from urllib.error import HTTPError

from fastapi import HTTPException

from test_api_contracts import OfflineApiCase, mock_jolpica, mock_openf1
from app import season_data
from app.main import build_round_positions
from app.core import cache, config
from app.core.rate_limit import RateLimit, RateLimitExceeded
from app.providers import jolpica, openf1, transport
from app.routers import health
from app.services import h2h
from app.simulation import qualifying


class Clock:
    def __init__(self):
        self.now = 100

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class CacheTests(unittest.TestCase):
    def test_hit_exact_expiry_and_lru_bound(self):
        clock = Clock()
        store = cache.TTLCache(2, 10, clock=clock)
        loader = Mock(side_effect=["first", "second", "third", "refreshed"])
        self.assertEqual(store.load("a", loader), "first")
        store.load("b", loader)
        clock.advance(5)
        self.assertEqual(store.load("a", loader), "first")
        store.load("c", loader)
        self.assertEqual(dict(store.items()), {"a": "first", "c": "third"})
        clock.advance(5)
        self.assertEqual(store.load("a", loader), "refreshed")
        self.assertEqual(loader.call_count, 4)

    def test_identical_concurrent_loads_share_one_fetch(self):
        store = cache.TTLCache(2, 10)
        entered, joined, release = Event(), Event(), Event()

        class ObservedFuture(Future):
            def result(self, timeout=None):
                joined.set()
                return super().result(timeout)

        def load():
            entered.set()
            if not release.wait(5):
                raise TimeoutError("fixture did not release the loader")
            return "response"

        loader = Mock(side_effect=load)
        with patch.object(cache, "Future", ObservedFuture), ThreadPoolExecutor(2) as pool:
            first = pool.submit(store.load, "endpoint", loader)
            try:
                self.assertTrue(entered.wait(5))
                second = pool.submit(store.load, "endpoint", loader)
                self.assertTrue(joined.wait(5))
            finally:
                release.set()
            self.assertEqual((first.result(), second.result()), ("response", "response"))
        loader.assert_called_once()


class ProviderTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.enterContext(patch.object(transport.time, "monotonic", self.clock))
        self.enterContext(patch.object(transport.time, "sleep", self.clock.advance))

    def test_jolpica_cooldown_sanitized_and_recovery(self):
        headers = Message()
        headers["Retry-After"] = "20"
        failure = HTTPError("https://example.test/?secret", 429, "private response", headers, None)
        valid = {"MRData": {"RaceTable": {"Races": [{"round": "1"}]}}}
        self.enterContext(patch.object(jolpica, "JOLPICA_RATE_LIMIT", RateLimit(0.3, 500, 3600)))
        self.enterContext(patch.object(cache, "JOLPICA_CACHE", cache.TTLCache(4, 300, clock=self.clock)))
        with patch.object(jolpica, "urlopen", side_effect=[failure, io.BytesIO(json.dumps(valid).encode())]) as urlopen:
            with self.assertLogs(transport.logger, "WARNING") as logged:
                with self.assertRaisesRegex(transport.ProviderError, "^Provider HTTP 429$"):
                    jolpica.fetch("2025.json")
                with self.assertRaises(transport.ProviderError):
                    jolpica.fetch("2025/1.json")
            self.assertNotIn("secret", str(logged.output))
            self.assertNotIn("private response", str(logged.output))
            self.assertEqual(urlopen.call_count, 1)
            self.clock.advance(20)
            self.assertEqual(jolpica.fetch("2025.json"), valid)
            self.assertEqual(jolpica.fetch("2025.json"), valid)
            self.assertEqual(urlopen.call_count, 2)
            self.assertLessEqual(urlopen.call_args.kwargs["timeout"], 4)

    def test_rate_limit_enforces_burst_spacing_and_sustained_window(self):
        limiter = RateLimit(0.34, 2, 60)
        limiter.acquire(self.clock() + 1)
        limiter.acquire(self.clock() + 1)
        self.assertAlmostEqual(self.clock(), 100.34)
        with self.assertRaises(RateLimitExceeded):
            limiter.acquire(self.clock() + 5)
        limiter.acquire(self.clock() + 60)
        self.assertAlmostEqual(self.clock(), 160)

    def test_http_date_retry_after(self):
        with patch.object(season_data, "datetime", wraps=season_data.datetime) as dates:
            dates.now.return_value = datetime(2025, 1, 1, tzinfo=timezone.utc)
            self.assertEqual(season_data.retry_delay("Wed, 01 Jan 2025 00:01:00 GMT", 0), 60)

    def test_provider_query_identity_and_revision(self):
        self.enterContext(patch.object(openf1, "_RATE_LIMIT", RateLimit(0.34, 30, 60)))
        self.enterContext(patch.object(openf1, "get_openf1_access_token", return_value=""))
        self.enterContext(patch.object(cache, "OPENF1_CACHE", cache.TTLCache(4, 300, clock=self.clock)))
        with patch.object(cache, "season_revision", side_effect=[(1,), (2,)]), patch.object(
            openf1, "urlopen", side_effect=[io.BytesIO(b'[{"lap_duration": 30}]'), io.BytesIO(b'[{"lap_duration": 31}]')],
        ) as urlopen:
            with transport.request_scope(2025):
                first = openf1.fetch_openf1("laps", session_key=4, driver_number=1)
                self.assertEqual(openf1.fetch_openf1("laps", driver_number=1, session_key=4), first)
            with transport.request_scope(2025):
                corrected = openf1.fetch_openf1("laps", driver_number=1, session_key=4)
        self.assertEqual((first[0]["lap_duration"], corrected[0]["lap_duration"]), (30, 31))
        self.assertEqual(urlopen.call_count, 2)

    def test_openf1_runtime_attempts_and_ingestion_retries(self):
        self.enterContext(patch.object(openf1, "_RATE_LIMIT", RateLimit(0.34, 30, 60)))
        self.enterContext(patch.object(openf1, "get_openf1_access_token", return_value=""))
        self.enterContext(patch.object(cache, "OPENF1_CACHE", cache.TTLCache(4, 300, clock=self.clock)))
        with patch.object(openf1, "urlopen", side_effect=[
            TimeoutError, TimeoutError, TimeoutError, io.BytesIO(b'[{"lap_number": 2}]'),
        ]) as urlopen:
            with self.assertLogs(transport.logger, "WARNING"), self.assertRaises(transport.ProviderError):
                openf1.fetch_openf1("laps", session_key=5)
            self.assertEqual(urlopen.call_count, 1)
            self.assertEqual(openf1.fetch_openf1("laps", session_key=5, ingestion=True), [{"lap_number": 2}])
            self.assertEqual(urlopen.call_count, 4)


class PerformanceContracts(OfflineApiCase):
    def setUp(self):
        super().setUp()
        self.clock = Clock()
        for store in vars(cache).values():
            if isinstance(store, cache.TTLCache):
                self.enterContext(patch.object(store, "clock", self.clock))

    def test_positions_recover_after_short_negative_ttl(self):
        path = "/api/engineering/positions/2"
        openf1.fetch_openf1.side_effect = TimeoutError("private diagnostic")
        self.assertEqual(self.get_json(path, session="sprint")["source"], "unavailable")
        self.assertEqual(openf1.fetch_openf1.call_count, 1)
        openf1.fetch_openf1.side_effect = mock_openf1
        self.assertEqual(self.get_json(path, session="sprint")["source"], "unavailable")
        self.assertEqual(openf1.fetch_openf1.call_count, 1)
        self.clock.advance(cache.NEGATIVE_TTL)
        self.assertEqual(self.get_json(path, session="sprint")["source"], "openf1")
        self.assertEqual(openf1.fetch_openf1.call_count, 4)

    def test_race_positions_recover_after_classification_failure(self):
        url = "/api/engineering/positions/1"
        path = cache.positions_cache_file(2025, 1)

        def fail_classification(endpoint, **query):
            if endpoint == "2025/1/results.json":
                raise TimeoutError()
            return mock_jolpica(endpoint, **query)

        jolpica.fetch_positions_fast.side_effect = fail_classification
        unavailable = build_round_positions(2025, 1)
        self.assertEqual(unavailable["source"], "unavailable")
        self.assertEqual(unavailable["laps"], [])
        self.assertFalse(path.exists())
        self.assertIn("2025/1/laps.json", [call.args[0] for call in jolpica.fetch_positions_fast.call_args_list])

        jolpica.fetch_positions_fast.side_effect = mock_jolpica
        self.assertEqual(self.get_json(url), unavailable)
        self.clock.advance(cache.NEGATIVE_TTL)
        recovered = self.get_json(url)
        self.assertEqual(recovered["source"], "jolpica")
        self.assertEqual(recovered["laps"][1]["Lando Norris"], 1)
        jolpica.fetch_positions_fast.reset_mock()
        self.clock.advance(cache.NEGATIVE_TTL)
        self.assertEqual(self.get_json(url), recovered)
        jolpica.fetch_positions_fast.assert_not_called()

    def test_published_position_history_requires_a_driver_observation_after_lap_zero(self):
        path = cache.positions_cache_file(2025, 1)
        payload = build_round_positions(2025, 1)
        published = json.loads(path.read_bytes())
        partial = {**published, "laps": [published["laps"][0], {"lap": 1}, published["laps"][2]]}
        cache.save_positions_to_disk(partial, published["round_revision"])
        self.assertEqual(cache.load_positions_from_disk(2025, 1), partial)

        invalid = {**partial, "laps": [partial["laps"][0], {"lap": 1}, {"lap": 2}]}
        cache.save_positions_to_disk(invalid, published["round_revision"])
        self.assertEqual(json.loads(path.read_bytes()), partial)
        path.write_text(json.dumps(invalid), encoding="utf-8")
        self.assertIsNone(cache.load_positions_from_disk(2025, 1))
        self.assertEqual(self.get_json("/api/engineering/positions/1")["laps"], payload["laps"])

    def test_snapshot_revision_invalidates_derived_cache_and_reads_leave_file_intact(self):
        path = season_data.season_file(2025)
        original = path.read_bytes()
        simulator = "/api/engineering/quali-simulator/1"
        before = self.get_json(simulator, simulations=400)
        self.get_json("/api/casual/overview")
        self.assertEqual(path.read_bytes(), original)
        data = json.loads(original)
        data["rounds"][0]["qualifying"][0]["q3"] = "1:15.012"
        path.write_text(json.dumps(data), encoding="utf-8")
        after = self.get_json(simulator, simulations=400)
        self.assertEqual(before["reference_grid"][0]["q3"], "1:15.096")
        self.assertEqual(after["reference_grid"][0]["q3"], "1:15.012")

    def test_position_publication_and_snapshot_correction_invalidate_memory(self):
        url = "/api/engineering/positions/2"
        path = cache.positions_cache_file(2025, 2, "sprint")
        self.get_json(url, session="sprint")
        from app.main import build_round_positions
        build_round_positions(2025, 2, "sprint")
        published = json.loads(path.read_text(encoding="utf-8"))
        published["quality"]["fixture"] = "new publication"
        path.write_text(json.dumps(published), encoding="utf-8")
        self.assertEqual(self.get_json(url, session="sprint")["quality"]["fixture"], "new publication")
        snapshot = season_data.season_file(2025)
        revised = json.loads(snapshot.read_bytes())
        revised["rounds"][1]["race"] += " (corrected)"
        snapshot.write_text(json.dumps(revised), encoding="utf-8")
        response = self.get_json(url, session="sprint")
        self.assertTrue(response["race"].endswith(" (corrected)"))
        self.assertNotIn("fixture", response["quality"])
        self.assertEqual(json.loads(path.read_bytes()), published)

    def test_missing_snapshot_is_sanitized_and_a_new_file_bypasses_negative_cache(self):
        path = season_data.season_file(2025)
        content = path.read_bytes()
        path.unlink()
        with self.assertLogs("app.services.seasons", "ERROR") as logs:
            result = self.get_json("/api/casual/overview", status=500)
            self.get_json("/api/casual/overview", status=500)
        self.assertEqual(result, {"detail": "Failed to load season 2025."})
        self.assertEqual(len(logs.output), 1)
        self.assertFalse(path.exists())
        path.write_bytes(content)
        self.assertGreater(self.get_json("/api/casual/overview")["rounds_count"], 0)

    def test_h2h_fetches_session_laps_once_and_reuses_the_response(self):
        path = "/api/engineering/h2h/2"
        query = {"session": "sprint", "driver_a": "Lewis Hamilton", "driver_b": "Oscar Piastri"}
        first = self.get_json(path, **query)
        calls = [call.args[0] for call in openf1.fetch_openf1.call_args_list]
        self.assertEqual(calls, ["sessions", "drivers", "laps", "car_data", "car_data"])
        openf1.fetch_openf1.reset_mock()
        self.assertEqual(self.get_json(path, **query), first)
        openf1.fetch_openf1.assert_not_called()

    def test_sector_index_preserves_unsorted_samples_and_exclusive_end(self):
        samples = [
            {"date": f"2025-03-22T03:00:{second:02d}Z", "speed": speed}
            for second, speed in [(30, 999), (9, 80), (20, 200), (10, 100), (0, 40), (10, 120)]
        ]
        laps = [{
            "driver_number": 44, "lap_number": 1, "lap_duration": 30,
            "date_start": "2025-03-22T03:00:00Z",
            "duration_sector_1": 10, "duration_sector_2": 10, "duration_sector_3": 10,
        }]
        with patch.object(openf1, "fetch_openf1", return_value=samples):
            result = h2h._build_openf1_driver_h2h_laps(1, 44, laps)
        self.assertEqual([sector["avg_speed_kph"] for sector in result[0]["sectors"]], [60, 110, 200])

    def test_calendar_cache_serves_round_schedule(self):
        self.get_json("/api/casual/session-schedule")
        self.get_json("/api/casual/results/1")
        self.assertEqual([call.args[0] for call in jolpica.fetch.call_args_list], ["2025.json"])

    def test_repeated_trace_reuses_processed_samples(self):
        path = "/api/engineering/telemetry/2/trace"
        query = {"session": "sprint", "driver": "Lewis Hamilton"}
        first = self.get_json(path, **query)
        openf1.fetch_openf1.reset_mock()
        self.assertEqual(self.get_json(path, **query), first)
        openf1.fetch_openf1.assert_not_called()

    def test_busy_simulator_preserves_cached_results_and_warmup_rejects_overlap(self):
        path = "/api/engineering/quali-simulator/1"
        first = self.get_json(path, simulations=400)
        with qualifying._SIMULATION_SLOT:
            self.assertEqual(self.get_json(path, simulations=400), first)
            busy = self.client.get(path, params={"season": 2025, "simulations": 20000})
            self.assertEqual((busy.status_code, busy.headers["Retry-After"]), (429, "2"))
        with health._POSITION_WARMUP_SLOT:
            busy = self.client.get("/api/warmup/positions", params={"seasons": 2025, "rounds": "1"})
            self.assertEqual((busy.status_code, busy.headers["Retry-After"]), (429, "2"))

    def test_public_warmup_uses_memory_and_keeps_disk_read_only(self):
        path = "/api/warmup/positions"
        first = self.get_json(path, seasons=2025, rounds="1")
        self.assertEqual(first["warmed"][0]["source"], "jolpica")
        second = self.get_json(path, seasons=2025, rounds="1")
        self.assertEqual(second["warmed"][0]["source"], "memory")
        self.assertEqual(second["cached_position_keys"], ["2025-1-race"])
        self.assertFalse(cache.positions_cache_file(2025, 1).exists())

    def test_warmup_defaults_follow_supported_seasons(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(config, "SUPPORTED_SEASONS", [2025, 2032]):
            self.assertEqual(config.parse_warm_seasons(), [2032])
            self.assertEqual(config.parse_warm_position_seasons(), [2032])
            with patch.dict(os.environ, {"WARM_SEASONS": "2025"}):
                self.assertEqual(config.parse_warm_position_seasons(), [2025])
