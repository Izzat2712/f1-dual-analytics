"""Synthetic engineering observations in temporary stores only. No live providers."""

import json
import os
import sys
from unittest.mock import patch

from test_api_contracts import OfflineApiCase
from test_fastf1_batch import fixture
from app import season_data
from app.core import cache
from app.providers import fastf1_batch as batch, jolpica, openf1, session_store as store
from app.services import historical, positions


class HistoricalIntegrationTests(OfflineApiCase):
    def setUp(self):
        super().setUp()
        self.root = cache.POSITIONS_CACHE_DIR.parent / "fixture-store"
        self.folder = self.root / "2025/01/race"
        self.enterContext(patch.dict(os.environ, HISTORICAL_DATASETS_ENABLED="1",
                                     HISTORICAL_DATASET_ROOT=str(self.root),
                                     WARM_SEASONS="2025", WARM_POSITIONS_ON_STARTUP="0"))
        self.expected = batch.expected_session(2025, 1, "race")
        provider, session, _ = fixture(2025, 1, "Melbourne", "2025-03-16")
        with patch.dict(sys.modules, fastf1=provider):
            self.batch = batch.ingest_session(2025, 1, "race", ["laps", "stints"], self.root.parent / "cache")
        self.data = self.batch["datasets"]
        a, = self.data["entries"]
        a.update(name="LANDO NORRIS")
        self.data["entries"].append(dict(a, driver_id="other", entry_id="2025-r01-race:driver:other",
                                         name="Max Verstappen", car_number=9, provider_ref="9", abbreviation="OTH"))
        lap, = self.data["laps"]
        lap.update(pit_in_us=0)
        second = dict(lap, lap=2, position=None, position_source="missing", pit_in_us=None,
                      pit_out_us=100, lap_us=91_000_000, sectors_us=[31_000_000, 30_000_000, 30_000_000])
        self.data["laps"].extend([
            second, dict(second, lap=3, lap_us=None, sectors_us=[None, 30_000_000, None], pit_out_us=None),
            dict(second, lap=4, generated=True, lap_us=None, sectors_us=[None]*3),
            dict(second, driver_id="other", lap=1, position=2, position_source="reconstructed",
                 compound="UNKNOWN"),
        ])
        stint, = self.data["stints"]
        stint.update(last_lap=3, last_age_laps=4)
        self.data["stints"].append(dict(stint, driver_id="other", last_lap=1, compound="UNKNOWN"))

    def activate(self):
        return store.activate(self.root, self.expected, self.batch)[0]

    def h2h(self):
        return self.get_json("/api/engineering/h2h/1", driver_a="Lando Norris", driver_b="Max Verstappen")

    def tyres(self):
        return self.get_json("/api/engineering/tyre-strategy/1")

    def positions(self):
        return self.get_json("/api/engineering/positions/1")

    def test_local_hits_startup_and_telemetry_isolation(self):
        self.activate()
        with patch.dict(sys.modules, fastf1=None), self.client:
            history = self.positions()
            self.assertEqual(history["laps"], [{"lap": 1, "Lando Norris": 3, "Max Verstappen": 2}])
            self.assertEqual(history["quality"]["positions_method"], "reconstructed")
            self.assertFalse(cache.positions_cache_file(2025, 1).exists())
            pair = self.h2h()
            self.assertEqual(pair["source"], self.batch["provider"])
            self.assertTrue(pair["track_dominance"]["sectors_available"])
            times = pair["lap_times"]
            self.assertEqual(times["common_laps"][0]["delta_s"], -1)
            self.assertEqual(times["pace"]["driver_a"]["median_pace_s"], 90.5)
            laps = times["driver_a_laps"]
            self.assertEqual([r["lap"] for r in laps], [1, 2, 3])
            self.assertIsNone(laps[2]["lap_time_s"])
            self.assertEqual([s["time_s"] for s in laps[2]["sectors"]], [None, 30, None])
            self.assertIsNone(laps[0]["sectors"][0]["avg_speed_kph"])
            a, b = self.tyres()["drivers"]
            self.assertEqual((a["pit_in_laps"], a["pit_out_laps"]), ([1], [2]))
            stint, = a["stints"]
            self.assertEqual((stint["compound"], stint["compound_source"]), ("SOFT", self.batch["provider"]))
            self.assertEqual((stint["boundary_source"], stint["fresh"], stint["first_age_laps"]), ("derived", False, 2))
            self.assertEqual(stint["pace_trend_s_per_lap"], 1)
            self.assertEqual(b["stints"][0]["compound"], "UNKNOWN")
            self.assertEqual(b["stints"][0]["compound_source"], "unknown")
            for fetch in (openf1.fetch_openf1, jolpica.fetch, jolpica.fetch_positions_fast):
                fetch.assert_not_called()
            with patch.object(store, "read_manifest") as manifest:
                self.get_json("/api/engineering/telemetry/1")
                self.get_json("/api/engineering/telemetry/2/trace", session="sprint", driver="Lewis Hamilton", lap="fastest")
                manifest.assert_not_called()

    def test_disabled_and_valid_disk_precedence(self):
        self.activate()
        with patch.dict(os.environ, HISTORICAL_DATASETS_ENABLED="0"), patch.object(store, "read_manifest") as read:
            self.assertEqual(self.h2h()["source"], "jolpica")
            self.assertEqual(self.positions()["source"], "jolpica")
            self.assertEqual(self.tyres()["source"], "unavailable")
            positions.build_round_positions(2025, 1)
            read.assert_not_called()
        path = cache.positions_cache_file(2025, 1)
        before = path.read_bytes()
        with patch.object(store, "read_dataset") as read:
            self.assertEqual(self.positions()["source"], "jolpica")
            read.assert_not_called()
        self.assertEqual(path.read_bytes(), before)

    def test_grid_and_lap_numbers_only_cannot_mask_historical_positions(self):
        self.activate()
        path = cache.positions_cache_file(2025, 1)
        path.parent.mkdir()
        path.write_text(json.dumps({
            "cache_version": season_data.POSITIONS_CACHE_VERSION, "season": 2025, "round": 1,
            "session": "race", "source": "jolpica", "drivers": [{"driver": "Lando Norris"}],
            "laps": [{"lap": 0, "Lando Norris": 1}, {"lap": 1}],
        }))
        before = path.read_bytes()
        self.assertEqual(positions.build_round_positions(2025, 1)["source"], self.batch["provider"])
        self.assertEqual(path.read_bytes(), before)

    def test_missing_then_activation_and_revision_change(self):
        self.assertEqual(self.positions()["source"], "jolpica")
        self.assertEqual(self.h2h()["source"], "jolpica")
        self.assertEqual(self.tyres()["source"], "unavailable")
        first = self.activate()
        self.assertEqual(self.positions()["source"], first["provider"])
        self.assertEqual(self.h2h()["historical_revision"], first["revision"])
        self.assertEqual(self.tyres()["drivers"][0]["stints"][0]["avg_lap_s"], 90.5)
        self.data["laps"][0].update(position=1, lap_us=87_000_000, sectors_us=[29_000_000]*3)
        second = self.activate()
        self.assertNotEqual(first["revision"], second["revision"])
        self.assertEqual(self.positions()["laps"][0]["Lando Norris"], 1)
        self.assertEqual(self.h2h()["lap_times"]["common_laps"][0]["delta_s"], -4)
        self.assertEqual(self.tyres()["drivers"][0]["stints"][0]["avg_lap_s"], 89)

    def test_activation_between_reads_keeps_one_revision(self):
        first = self.activate()
        read = store.read_dataset

        def switch(root, expected, name, **kwargs):
            if name == "entries":
                self.data["stints"][0]["fresh"] = True
                self.activate()
            self.assertEqual(kwargs["revision"], first["revision"])
            return read(root, expected, name, **kwargs)

        with patch.object(store, "read_dataset", side_effect=switch):
            self.assertFalse(self.tyres()["drivers"][0]["stints"][0]["fresh"])
        self.assertTrue(self.tyres()["drivers"][0]["stints"][0]["fresh"])

    def test_insufficient_positions_and_pair_fall_back_independently(self):
        for lap in self.data["laps"]:
            lap.update(position=None, position_source="missing")
        self.data["laps"][-1].update(lap_us=None, accurate=False)
        self.activate()
        self.assertEqual(self.positions()["source"], "jolpica")
        self.assertEqual(self.h2h()["source"], "jolpica")
        self.assertEqual(self.tyres()["source"], self.batch["provider"])

    def test_corrupt_stints_do_not_block_laps(self):
        manifest = self.activate()
        base = self.folder / "revisions" / manifest["revision"]
        (base / manifest["datasets"]["stints"]["path"]).write_bytes(b"[]")
        self.assertEqual(self.tyres()["source"], "unavailable")
        self.assertEqual(self.h2h()["source"], manifest["provider"])
        (base / manifest["datasets"]["laps"]["path"]).write_bytes(b"bad gzip")
        self.assertEqual(self.positions()["source"], "jolpica")

    def test_sprint_reads_only_matching_session_without_stints(self):
        provider, _, fields = fixture(2025, 2, "Shanghai", "2025-03-23", True)
        fields["Session4"] = "Sprint"
        with patch.dict(sys.modules, fastf1=provider):
            sprint = batch.ingest_session(2025, 2, "sprint", ["laps"], self.root.parent / "cache")
        expected = batch.expected_session(2025, 2, "sprint")
        entries = self.data["entries"]
        for row, name in zip(entries, ["Lewis Hamilton", "Oscar Piastri"]):
            row.update(name=name, entry_id=f"{expected.session_id}:driver:{row['driver_id']}")
        sprint["datasets"].update(entries=entries, laps=self.data["laps"])
        store.activate(self.root, expected, sprint)
        pair = self.get_json("/api/engineering/h2h/2", session="sprint",
                             driver_a="Lewis Hamilton", driver_b="Oscar Piastri")
        self.assertEqual((pair["session"], pair["source"]), ("sprint", sprint["provider"]))
        openf1.fetch_openf1.assert_not_called()
        tyres = self.get_json("/api/engineering/tyre-strategy/2", session="sprint")
        self.assertEqual(tyres["source"], "openf1")

    def test_wrong_session_manifest_rejected(self):
        self.activate()
        sprint = self.root / "2025/01/sprint"
        sprint.mkdir()
        (sprint / "manifest.json").write_bytes((self.folder / "manifest.json").read_bytes())
        self.assertIsNone(historical.open_session(2025, 1, "sprint"))
        self.assertEqual(self.get_json("/api/engineering/tyre-strategy/1", session="sprint")["source"], "unavailable")
