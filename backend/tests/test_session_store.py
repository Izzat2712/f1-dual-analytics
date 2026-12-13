"""Illustrative offline observations only. No provider or published data writes."""

from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
import gzip
from io import StringIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

from test_fastf1_batch import BACKEND, fixture
from app.providers import fastf1_batch as batch, session_store as store
import ingest_session as cli


class SessionStoreTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "store"
        self.folder = self.root / "2021/01/race"
        self.active = self.folder / "manifest.json"
        self.expected = batch.expected_session(2021, 1, "race")
        self.provider, self.session, _ = fixture()
        self.session.car_data = {"44": pd.DataFrame([dict(
            Source="car", Date=pd.Timestamp("2021-03-28T15:00:11Z"),
            SessionTime=pd.Timedelta(seconds=11), Speed=0, RPM=4000, Brake=False,
            Throttle=0, nGear=1, DRS=0)])}
        self.session.weather_data = pd.DataFrame([dict(Time=pd.Timedelta(seconds=8), AirTemp=30)])
        self.session.track_status = pd.DataFrame([dict(Time=pd.Timedelta(seconds=8), Status="1")])
        self.original = self.ingest(["laps", "stints", "weather", "telemetry"], [(44, 1)])

    def ingest(self, datasets, selections=()):
        with patch.dict(sys.modules, fastf1=self.provider):
            return batch.ingest_session(2021, 1, "race", datasets, self.root.parent / "cache",
                                        selections=selections)

    def save(self, data):
        return store.activate(self.root, self.expected, data)

    def read(self, name, **kwargs):
        return store.read_dataset(self.root, self.expected, name, **kwargs)

    def test_round_trip_and_independent_trace(self):
        manifest, changed = self.save(self.original)
        self.assertTrue(changed)
        self.assertEqual(store.read_manifest(self.root, self.expected), manifest)
        self.assertEqual(self.read("session"), self.original["session"])
        for name in ("entries", "laps", "weather", "stints"):
            self.assertEqual(self.read(name), self.original["datasets"][name])
        info = manifest["datasets"]
        self.assertEqual(info["laps"]["timed"], 1)
        self.assertEqual(info["weather"]["availability"], "partial")
        self.assertEqual(info["telemetry"]["traces"][0]["missing"]["drs_raw"], 1)
        path = self.folder / "revisions" / manifest["revision"] / info["laps"]["path"]
        self.assertEqual(json.loads(gzip.decompress(path.read_bytes())), self.read("laps"))
        path.write_bytes(gzip.compress(b"[]"))
        self.assertEqual(self.read("telemetry", driver_id="sub", lap=1),
                         self.original["datasets"]["telemetry"][0])
        self.assertIsNone(self.read("telemetry", driver_id="sub", lap=2))
        with self.assertRaisesRegex(ValueError, "hash"):
            self.read("laps")

    def test_determinism_and_historical_read(self):
        first, _ = self.save(self.original)
        reordered = dict(reversed(list(self.original.items())), ingested_at="later", cache_dir="elsewhere")
        reordered["datasets"] = dict(reversed(list(reordered["datasets"].items())))
        before = self.active.stat().st_mtime_ns
        self.assertEqual(self.save(reordered), (first, False))
        self.assertEqual(before, self.active.stat().st_mtime_ns)
        self.assertEqual(len(list((self.folder / "revisions").iterdir())), 1)
        updated = deepcopy(self.original)
        updated["datasets"]["laps"][0]["position"] = 4
        second, changed = self.save(updated)
        self.assertTrue(changed)
        self.assertNotEqual(first["revision"], second["revision"])
        self.assertEqual(self.read("laps", revision=first["revision"])[0]["position"], 3)
        self.assertEqual(self.read("laps")[0]["position"], 4)

    def test_failed_validation_leaves_active_intact(self):
        self.save(self.original)
        previous = self.active.read_bytes()
        for name, changes in [
            ("session", dict(session_id="2021-r02-race")),
            ("laps", dict(driver_id="other")), ("laps", dict(lap=0)),
            ("laps", dict(lap_us=-1)), ("laps", dict(generated=True)),
            ("laps", dict(position_source="recorded")), ("laps", dict(start_utc="12:00")),
            ("stints", dict(last_lap=0)), ("weather", dict(air_c=float("nan"))),
            ("weather", dict(air_c=float("inf"))),
        ]:
            invalid = deepcopy(self.original)
            row = invalid["session"] if name == "session" else invalid["datasets"][name][0]
            row.update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.save(invalid)
        invalid = deepcopy(self.original)
        invalid["datasets"]["laps"] *= 2
        with self.assertRaises(ValueError):
            self.save(invalid)
        self.assertEqual(self.active.read_bytes(), previous)

    def test_interruption_and_rerun(self):
        self.save(self.original)
        previous = self.active.read_bytes()
        update = self.ingest(["track_status"])
        for operation in ("gzip.compress", "os.replace"):
            with patch("app.providers.session_store." + operation, side_effect=OSError("interrupted")):
                with self.assertRaises(OSError):
                    self.save(update)
            self.assertEqual(self.active.read_bytes(), previous)
            self.assertEqual(self.read("laps"), self.original["datasets"]["laps"])
        self.assertTrue(self.save(update)[1])
        self.assertEqual(self.read("track_status")[0]["status"], "1")
        self.assertEqual(len(list((self.folder / "revisions").iterdir())), 2)

    def test_unavailable_failed_and_unrequested_preservation(self):
        self.save(self.original)
        self.session.car_data = {}
        self.session.weather_data = pd.DataFrame()
        update = self.ingest(["telemetry", "weather", "track_status"], [(44, 1), (44, 2)])
        update["failed"] = ["weather"]
        requested = store.validate_batch(self.expected, update)["datasets"]
        self.assertEqual(requested["telemetry"]["availability"], "unavailable")
        self.assertEqual(requested["weather"]["availability"], "failed")
        active, _ = self.save(update)
        self.assertEqual(active["datasets"]["telemetry"]["availability"], "partial")
        self.assertTrue(self.read("telemetry", driver_id="sub", lap=1)["samples"])
        self.assertIsNone(self.read("telemetry", driver_id="sub", lap=2))
        for name in ("weather", "laps", "stints"):
            self.assertEqual(self.read(name), self.original["datasets"][name])

    def test_unavailable_trace_does_not_block_timing(self):
        self.session.car_data = {}
        manifest, _ = self.save(self.ingest(["laps", "telemetry"], [(44, 1)]))
        self.assertEqual(manifest["datasets"]["telemetry"]["availability"], "unavailable")
        self.assertEqual(manifest["datasets"]["laps"]["availability"], "available")
        self.assertIsNone(self.read("telemetry", driver_id="sub", lap=1))
        self.assertTrue(self.read("laps"))

    def test_failed_refresh_is_no_op_when_previous_data_covers_request(self):
        first, _ = self.save(self.original)
        self.session.car_data = {}
        self.session.weather_data = pd.DataFrame()
        refresh = self.ingest(["telemetry", "weather"], [(44, 1)])
        refresh["failed"] = ["weather"]
        self.assertEqual(self.save(refresh), (first, False))

    def test_partial_timing_and_condition_codes(self):
        self.session.laps.loc[0, "IsAccurate"] = False
        self.session.session_status = pd.DataFrame([dict(Time=pd.Timedelta(seconds=10), Status="Started")])
        self.session.race_control_messages = pd.DataFrame([dict(
            Time=pd.Timestamp("2021-03-28T15:00:10Z"), Flag="RED", Lap=1)])
        data = self.ingest(["laps", "race_control_messages", "session_status"])
        active, _ = self.save(data)
        info = active["datasets"]["laps"]
        self.assertEqual((info["availability"], info["timed"], info["sectors"]), ("partial", 0, 3))
        self.assertEqual(self.read("race_control_messages")[0]["flag"], "RED")
        self.assertEqual(self.read("session_status")[0]["time_us"], 10000000)

    def test_protected_paths_and_manifest_tampering(self):
        with self.assertRaises(ValueError):
            store.activate(BACKEND / "data/positions_cache", self.expected, self.original)
        manifest, _ = self.save(self.original)
        manifest["datasets"]["laps"]["path"] = "../outside"
        del manifest["revision"]
        manifest["revision"] = store._hash(manifest)
        self.active.write_text(json.dumps(manifest))
        with self.assertRaises(ValueError):
            self.read("laps")

    def test_cli_activation_and_validation_only(self):
        args = ["--season", "2021", "--round", "1", "--session", "R", "--datasets", "laps",
                "--cache-dir", str(self.root.parent / "cache"), "--output-dir", str(self.root)]
        with patch.dict(sys.modules, fastf1=self.provider), redirect_stdout(StringIO()) as output:
            cli.main(args + ["--activate-local"])
            cli.main(args + ["--activate-local"])
            self.assertIn('"action": "no-op"', output.getvalue())
            previous = self.active.read_bytes()
            self.session.laps.loc[0, "Position"] = 9
            cli.main(args + ["--validate-only"])
            self.assertEqual(self.active.read_bytes(), previous)
            self.assertEqual(self.read("laps")[0]["position"], 3)
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                cli.main(args + ["--activate-local", "--validate-only"])

