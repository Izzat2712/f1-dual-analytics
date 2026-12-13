"""Offline identity fixtures. Provider keys and driver rosters are illustrative."""

from dataclasses import replace
from datetime import date
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.identity import (
    CircuitIdentity,
    ConstructorEntry,
    DriverIdentity,
    MeetingIdentity,
    ProviderRef,
    ProviderSession,
    SessionEntry,
    SessionIdentity,
    match_provider_session,
    normalize_session_kind,
    resolve_session_entry,
)


BAHRAIN = MeetingIdentity(2021, 1, date(2021, 3, 28), CircuitIdentity("bahrain"), "Sakhir")
IMOLA = MeetingIdentity(2022, 4, date(2022, 4, 24), CircuitIdentity("imola"), "Imola")
SINGAPORE = MeetingIdentity(
    2023, 15, date(2023, 9, 17),
    CircuitIdentity("marina_bay", "fixture-layout", (ProviderRef("openf1", "fixture-circuit"),)),
    "Marina Bay",
)


class SessionIdentityTests(unittest.TestCase):
    def test_pilot_session_matches(self):
        fixtures = (
            (
                SessionIdentity(BAHRAIN, "race"),
                ProviderSession(ProviderRef("jolpica", "fixture-bahrain"), 2021, "Race", 1,
                                race_date=BAHRAIN.race_date, location="Sakhir"),
                "2021-r01-race",
            ),
            (
                SessionIdentity(IMOLA, "sprint", date(2022, 4, 23)),
                ProviderSession(ProviderRef("fastf1", "fixture-imola"), 2022, "Sprint Qualifying",
                                session_date=date(2022, 4, 23), location="Imola"),
                "2022-r04-sprint",
            ),
            (
                SessionIdentity(SINGAPORE, "race"),
                ProviderSession(ProviderRef("openf1", "fixture-singapore"), 2023, "Race",
                                session_date=SINGAPORE.race_date,
                                circuit_ref=ProviderRef("openf1", "fixture-circuit")),
                "2023-r15-race",
            ),
        )
        for session, candidate, expected_id in fixtures:
            with self.subTest(session=expected_id):
                self.assertEqual(session.session_id, expected_id)
                self.assertEqual(match_provider_session(
                    session, [candidate], provider=candidate.ref.provider
                ), candidate)
        self.assertEqual(SINGAPORE.circuit.layout_id, "fixture-layout")
        self.assertIsNone(IMOLA.circuit.layout_id)

    def test_session_labels_distinguish_sprint_formats(self):
        for season, label, kind in (
            (2021, "Sprint Qualifying", "sprint"),
            (2022, "Sprint", "sprint"),
            (2022, "SQ", "sprint"),
            (2023, "Sprint Shootout", "sprint-shootout"),
            (2024, "Sprint Qualifying", "sprint-qualifying"),
            (2024, "Sprint", "sprint"),
            (2021, "Q", "qualifying"),
            (2021, "Practice 1", "fp1"),
            (2021, "FP2", "fp2"),
            (2021, "Free Practice 3", "fp3"),
            (2023, "unknown", None),
        ):
            with self.subTest(season=season, label=label):
                self.assertEqual(normalize_session_kind(season, label), kind)

    def test_local_round_and_provider_round_are_independent(self):
        session = SessionIdentity(IMOLA, "race")
        candidate = ProviderSession(
            ProviderRef("jolpica", "fixture-r3"), 2022, "Race", 3,
            session_date=IMOLA.race_date, location="Imola",
        )
        with patch.dict("app.core.config.LIVE_RESULT_ROUND_OVERRIDES", {(2022, 4): 3}):
            self.assertEqual(match_provider_session(session, [candidate], provider="jolpica"), candidate)
            self.assertIsNone(match_provider_session(
                session, [replace(candidate, provider_round=4)], provider="jolpica"
            ))
        fastf1_candidate = replace(candidate, ref=ProviderRef("fastf1", "fixture-r3"))
        self.assertIsNone(match_provider_session(session, [fastf1_candidate], provider="fastf1"))
        self.assertEqual(match_provider_session(
            session, [fastf1_candidate], provider="fastf1", expected_provider_round=3
        ), fastf1_candidate)
        self.assertEqual(session.session_id, "2022-r04-race")

    def test_contradictory_or_ambiguous_sessions_stay_unresolved(self):
        session = SessionIdentity(IMOLA, "sprint", date(2022, 4, 23))
        candidate = ProviderSession(
            ProviderRef("fastf1", "fixture-sprint"), 2022, "Sprint",
            race_date=IMOLA.race_date, session_date=session.session_date, location="Imola",
        )
        for changes in (
            {"season": 2021}, {"session_label": "Race"}, {"location": "Monza"},
            {"race_date": date(2022, 9, 11)}, {"session_date": date(2022, 4, 24)},
            {"circuit_ref": ProviderRef("fastf1", "unmapped-circuit")},
            {"race_date": None, "session_date": None},
        ):
            with self.subTest(changes=changes):
                self.assertIsNone(match_provider_session(
                    session, [replace(candidate, **changes)], provider="fastf1"
                ))
        other = replace(candidate, ref=ProviderRef("fastf1", "fixture-duplicate"))
        self.assertIsNone(match_provider_session(session, [candidate, other], provider="fastf1"))
        practice = SessionIdentity(IMOLA, "fp1", date(2022, 4, 22))
        practice_candidate = replace(candidate, session_label="Practice 1", session_date=practice.session_date)
        self.assertEqual(match_provider_session(practice, [practice_candidate], provider="fastf1"),
                         practice_candidate)


class DriverIdentityTests(unittest.TestCase):
    def test_ambiguous_names_and_conflicting_identifiers(self):
        session = SessionIdentity(BAHRAIN, "race")
        one = SessionEntry(session.session_id, DriverIdentity("fixture_one", "Álex Example"),
                           car_number=11, abbreviation="EXA")
        two = SessionEntry(session.session_id, DriverIdentity("fixture_two", "Alex Example"),
                           car_number=12, abbreviation="EXA")
        entries = [one, two]
        self.assertIsNone(resolve_session_entry(session, entries, display_name="alex example"))
        self.assertIsNone(resolve_session_entry(session, entries, abbreviation="exa"))
        self.assertIsNone(resolve_session_entry(session, entries, display_name="Example"))
        self.assertIsNone(resolve_session_entry(session, entries, driver_id="fixture_one", car_number=12))
        self.assertIsNone(resolve_session_entry(session, entries))
        self.assertEqual(resolve_session_entry(session, entries, display_name="  alex   example ", car_number=11), one)

    def test_substitutions_use_session_numbers_and_constructor_entries(self):
        race = SessionIdentity(IMOLA, "race")
        practice = SessionIdentity(IMOLA, "fp1")
        regular = DriverIdentity("fixture_regular", "Regular Driver")
        reserve = DriverIdentity("fixture_reserve", "Reserve Driver")
        provider_ref = ProviderRef("fastf1", "fixture-11")
        race_team = ConstructorEntry(race.session_id, "fixture_team")
        fp1_team = ConstructorEntry(practice.session_id, "fixture_team")
        race_entry = SessionEntry(race.session_id, regular, race_team, 11, "REG", (provider_ref,))
        fp1_entry = SessionEntry(practice.session_id, reserve, fp1_team, 11, "RES", (provider_ref,))
        entries = [race_entry, fp1_entry]
        self.assertEqual(resolve_session_entry(race, entries, car_number=11), race_entry)
        self.assertEqual(resolve_session_entry(practice, entries, provider_ref=provider_ref), fp1_entry)
        self.assertIsNone(resolve_session_entry(practice, entries, driver_id=regular.driver_id))
        self.assertIsNone(resolve_session_entry(practice, entries, provider_ref=ProviderRef("openf1", "fixture-11")))
        self.assertEqual(race_entry.entry_id, "2022-r04-race:driver:fixture_regular")
        self.assertEqual(fp1_team.entry_id, "2022-r04-fp1:constructor:fixture_team")
        with self.assertRaises(ValueError):
            replace(fp1_entry, constructor=race_team)

    def test_explicit_name_alias_keeps_original_display_name(self):
        meeting = replace(BAHRAIN, season=2026, race_date=date(2026, 3, 8))
        session = SessionIdentity(meeting, "race")
        entry = SessionEntry(session.session_id, DriverIdentity("antonelli", "Kimi Antonelli"))
        result = resolve_session_entry(
            session, [entry], display_name="Andrea Kimi Antonelli", provider_ref=ProviderRef("jolpica", "antonelli")
        )
        self.assertEqual(result, entry)
        self.assertEqual(entry.driver.display_name, "Kimi Antonelli")
