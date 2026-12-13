"""Offline pilot context. All provider keys, roster and observations are illustrative."""

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, Mock, patch

import pandas as pd

BACKEND = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(BACKEND), str(BACKEND / "scripts")]

from app.providers import fastf1_batch as batch
import ingest_session as cli


def fixture(year=2021, number=1, place="Sakhir", day="2021-03-28", sprint=False):
    race = pd.Timestamp(day + "T18:00:00+03:00")
    start = race - pd.Timedelta(days=int(sprint))
    fields = {f"Session{i}": None for i in range(1, 6)}
    fields.update(RoundNumber=number, Location=place, Session5="Race", Session5Date=race)
    if sprint:
        fields.update(Session4="Sprint Qualifying", Session4Date=start)
    event = MagicMock(year=year)
    event.__getitem__.side_effect = fields.__getitem__
    session = event.get_session.return_value
    session.name = "Sprint" if sprint else "Race"
    session.date = start.tz_convert("UTC").tz_localize(None)
    session.session_info = dict(Name=session.name, StartDate=start.tz_localize(None), Key=123,
                                Meeting=dict(Location=place, Number=number, Key=12))
    session.results = pd.DataFrame([dict(DriverNumber="44", DriverId="sub", FullName="Test Substitute",
                                         TeamName="Test Team", TeamId="fixture", Abbreviation="SUB")])
    session.laps = pd.DataFrame([dict(DriverNumber="44", Driver="SUB", LapNumber=1,
                                      LapStartTime=pd.Timedelta(seconds=10), Time=pd.Timedelta(seconds=100),
                                      LapTime=pd.Timedelta(seconds=90), Sector1Time=pd.Timedelta(seconds=30),
                                      Sector2Time=pd.Timedelta(seconds=30), Sector3Time=pd.Timedelta(seconds=30),
                                      Position=3, Compound="SOFT", TyreLife=2, Stint=1, FreshTyre=False,
                                      PitInTime=pd.NaT, IsAccurate=True, FastF1Generated=False, Deleted=False)])
    provider = Mock(__version__=batch.VERSION)
    provider.get_event_schedule.return_value = Schedule([event])
    return provider, session, fields


class Schedule(list):
    @property
    def iloc(self):
        return self


class BatchTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.cache = self.root / "cache"
        self.provider, self.session, self.fields = fixture()
        modules = patch.dict(sys.modules, fastf1=self.provider)
        modules.start()
        self.addCleanup(modules.stop)

    def ingest(self, *datasets, **kwargs):
        return batch.ingest_session(2021, 1, "R", datasets, self.cache, **kwargs)

    def test_pilot_identity_and_selective_load(self):
        result = self.ingest("entries")
        self.assertEqual(result["session"]["session_id"], "2021-r01-race")
        self.assertEqual(result["session"]["scheduled_utc"], "2021-03-28T15:00:00Z")
        self.assertEqual(result["datasets"]["entries"][0]["constructor_id"], "fixture")
        self.session.load.assert_called_once_with(laps=False, messages=False, weather=False, telemetry=False)
        self.provider.Cache.enable_cache.assert_called_once_with(str(self.cache.resolve()))
        for params, label, sid in [
            ((2022, 4, "Imola", "2022-04-24", True), "SQ", "2022-r04-sprint"),
            ((2023, 15, "Singapore", "2023-09-17"), "Race", "2023-r15-race"),
        ]:
            with patch.dict(sys.modules, fastf1=fixture(*params)[0]):
                result = batch.ingest_session(*params[:2], label, ["session"], self.cache)
                self.assertEqual(result["session"]["session_id"], sid)

    def test_reject_conflicts_and_ambiguity(self):
        for changes in [dict(Location="Manama"), dict(RoundNumber=2),
                        dict(Session5Date=pd.Timestamp("2021-03-29T18:00:00Z")),
                        dict(Session4="Race", Session4Date=self.fields["Session5Date"])]:
            with patch.dict(self.fields, changes), self.assertRaises(ValueError):
                self.ingest("laps")
        self.session.load.assert_not_called()
        self.session.session_info["Name"] = "Practice 1"
        with self.assertRaises(ValueError):
            self.ingest("laps")

    def test_provider_round_and_roster(self):
        self.fields["RoundNumber"] = self.session.session_info["Meeting"]["Number"] = 2
        result = self.ingest("laps", provider_round=2)
        self.assertEqual(result["session"]["local_round"], 1)
        self.assertEqual(result["datasets"]["laps"][0]["driver_id"], "sub")
        self.session.laps.loc[0, "Driver"] = "OLD"
        with self.assertRaises(ValueError):
            self.ingest("laps", provider_round=2)

    def test_timing_stints_and_pits(self):
        lap = self.session.laps.to_dict("records")[0]
        self.session.laps = pd.DataFrame([
            dict(lap, PitInTime=pd.Timedelta(microseconds=99000001),
                 LapStartDate=pd.Timestamp("2021-03-28T15:00:10")),
            dict(lap, LapNumber=2, Stint=2, Compound=None, TyreLife=1, FreshTyre=True,
                 PitOutTime=pd.Timedelta(seconds=115), IsAccurate=False, Deleted=True),
            dict(lap, LapNumber=3, Stint=2, Compound=None, Sector2Time=pd.NaT),
            dict(lap, LapNumber=4, FastF1Generated=True)])
        data = self.ingest("laps", "stints")["datasets"]
        a, b, c, d = data["laps"]
        self.assertEqual((a["lap_us"], a["sectors_us"]), (90000000, [30000000]*3))
        self.assertEqual(a["position_source"], "reconstructed")
        self.assertEqual((a["pit_in_us"], b["pit_out_us"]), (99000001, 115000000))
        self.assertEqual(a["end_utc"], "2021-03-28T15:01:40Z")
        self.assertIsNone(b["start_utc"])
        self.assertIsNone(d["end_us"])
        self.assertEqual([b["lap_us"], c["lap_us"], d["lap_us"]], [None]*3)
        self.assertTrue(b["deleted"] and d["generated"])
        self.assertIsNone(c["sectors_us"][1])
        soft, unknown = data["stints"]
        self.assertEqual((soft["compound"], soft["last_lap"]), ("SOFT", 1))
        self.assertEqual((unknown["compound"], unknown["first_lap"], unknown["last_lap"]),
                         ("UNKNOWN", 2, 3))
        self.assertTrue(unknown["fresh"])
        self.assertEqual(unknown["boundary_source"], "derived")

    def test_conditions_and_strict_json(self):
        t = pd.Timedelta(microseconds=42)
        self.session.track_status = pd.DataFrame([dict(Time=t, Status="4", Message="SC")])
        self.session.session_status = pd.DataFrame([dict(Time=t, Status="Started")])
        self.session.weather_data = pd.DataFrame([dict(Time=t, AirTemp=28, Humidity=float("inf"),
                                                      Pressure=float("nan"), WindSpeed=0, Rainfall=False)])
        self.session.race_control_messages = pd.DataFrame([dict(Time=pd.Timestamp("2021-03-28T16:00"),
                                                               Flag="RED", Sector=float("nan"))])
        result = self.ingest("weather", "track_status", "session_status", "race_control_messages")
        data = json.loads(json.dumps(result, allow_nan=False))["datasets"]
        self.assertEqual(data["track_status"][0]["status"], "4")
        self.assertEqual(data["session_status"][0]["time_us"], 42)
        self.assertEqual(data["race_control_messages"][0]["utc"], "2021-03-28T16:00:00Z")
        weather = data["weather"][0]
        self.assertEqual(weather["air_c"], 28)
        for key in ("humidity_pct", "pressure_mbar", "wind_m_s", "rainfall"):
            self.assertIsNone(weather[key])

    def test_native_samples_and_padding(self):
        row = dict(Source="car", Date=pd.Timestamp("2021-03-28T15:00:00Z"),
                   SessionTime=pd.Timedelta(seconds=11), Speed=0, Throttle=0, RPM=1000,
                   nGear=0, Brake=False, DRS=0)
        frame = pd.DataFrame([row, dict(row, Source=None), dict(row, Brake=True, DRS=12, Throttle=104,
                              Speed=float("nan")), dict(row, SessionTime=pd.Timedelta(seconds=100))])
        self.session.car_data = {"44": frame}
        result = self.ingest("telemetry", selections=[(44, 1)])
        a, b = result["datasets"]["telemetry"][0]["samples"]
        self.assertEqual((a["speed_kmh"], a["throttle_pct"], a["elapsed_us"]), (0, 0, 1000000))
        self.assertIs(a["brake"], False)
        self.assertIsNone(a["drs_raw"])
        self.assertEqual(a["provenance"]["drs_raw"], "uncertain")
        self.assertIsNone(b["speed_kmh"])
        self.assertIsNone(b["throttle_pct"])
        self.assertIs(b["brake"], True)
        self.assertEqual(b["drs_raw"], 12)
        self.assertEqual(result["coverage"]["samples"], 2)
        self.assertNotIn("laps", result["datasets"])
        json.dumps(result, allow_nan=False)
        lap = dict(generated=False, start_us=0, end_us=12000000, driver_id="sub", lap=1)
        self.assertIsNone(batch._trace(frame, lap, 2026)["samples"][1]["drs_raw"])

    def test_lazy_optional_import(self):
        subprocess.run([sys.executable, "-B", "-c",
                        "import sys; import app.providers.fastf1_batch; assert 'fastf1' not in sys.modules"],
                       cwd=BACKEND, check=True)
        with patch.dict(sys.modules, fastf1=None), self.assertRaisesRegex(RuntimeError, "requirements-fastf1"):
            self.ingest("laps")

    def test_cli_guards_validation_and_output(self):
        args = ["--season", "2021", "--round", "1", "--session", "Race", "--cache-dir", str(self.cache),
                "--datasets", "laps", "--output-dir", str(self.root / "export")]
        with redirect_stderr(StringIO()), redirect_stdout(StringIO()):
            for extra in [["--datasets", "bogus"], ["--datasets", "telemetry"], ["--round", "99"],
                          ["--session", "invalid"], ["--cache-dir", str(BACKEND / "data")],
                          ["--output-dir", str(BACKEND / "data/positions_cache")],
                          ["--output-dir", str(BACKEND / "../docs")]]:
                with self.assertRaises(SystemExit):
                    cli.main(args + extra)
            self.provider.get_event_schedule.assert_not_called()
            cli.main(args + ["--validate-only"])
            self.assertFalse((self.root / "export").exists())
            cli.main(args)
            result = json.loads((self.root / "export/2021-r01-race.json").read_text())
            self.assertEqual(result["coverage"]["laps"], 1)
            with self.assertRaises(SystemExit):
                cli.main(args)

    def test_cli_selected_trace(self):
        self.session.car_data = {"44": pd.DataFrame([dict(
            Source="car", Date=pd.Timestamp("2021-03-28T15:00:11"),
            SessionTime=pd.Timedelta(seconds=11), Speed=100)])}
        with redirect_stdout(StringIO()):
            cli.main(["--season", "2021", "--round", "1", "--session", "R",
                      "--cache-dir", str(self.cache), "--datasets", "telemetry",
                      "--select", "44:1", "--validate-only"])
        self.session.load.assert_called_once_with(laps=True, telemetry=True, weather=False, messages=False)

