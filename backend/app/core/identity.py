"""Local identity and strict matching for offline session ingestion."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from typing import Literal

from ..analytics.drivers import canonical_driver_name, normalize_driver_name_key
from .config import external_round_no, is_cancelled_round

SessionKind = Literal[
    "race", "sprint", "qualifying", "sprint-qualifying", "sprint-shootout",
    "fp1", "fp2", "fp3",
]

_SESSION_NAMES: dict[str, SessionKind] = {
    "race": "race",
    "r": "race",
    "sprint": "sprint",
    "s": "sprint",
    "qualifying": "qualifying",
    "q": "qualifying",
    "sprint qualifying": "sprint-qualifying",
    "sq": "sprint-qualifying",
    "sprint shootout": "sprint-shootout",
    "ss": "sprint-shootout",
    "fp1": "fp1",
    "fp2": "fp2",
    "fp3": "fp3",
    "practice 1": "fp1",
    "practice 2": "fp2",
    "practice 3": "fp3",
    "free practice 1": "fp1",
    "free practice 2": "fp2",
    "free practice 3": "fp3",
}


def normalize_session_kind(season: int, label: str) -> SessionKind | None:
    key = " ".join(label.casefold().replace("-", " ").replace("_", " ").split())
    kind = _SESSION_NAMES.get(key)
    if season in (2021, 2022) and kind == "sprint-qualifying":
        return "sprint"
    return kind


@dataclass(frozen=True)
class ProviderRef:
    """An opaque identifier within a named provider and entity type."""

    provider: str
    key: str


@dataclass(frozen=True)
class CircuitIdentity:
    circuit_id: str
    layout_id: str | None = None
    provider_refs: tuple[ProviderRef, ...] = ()


@dataclass(frozen=True)
class MeetingIdentity:
    season: int
    round_no: int
    race_date: date
    circuit: CircuitIdentity
    location: str | None = None

    def __post_init__(self) -> None:
        if self.round_no < 1 or self.race_date.year != self.season:
            raise ValueError("Expected a positive local round and a race date in the season")

    @property
    def meeting_id(self) -> str:
        return f"{self.season}-r{self.round_no:02d}"


@dataclass(frozen=True)
class SessionIdentity:
    meeting: MeetingIdentity
    kind: SessionKind
    session_date: date | None = None

    def __post_init__(self) -> None:
        if self.session_date is not None:
            days_before_race = (self.meeting.race_date - self.session_date).days
            if not 0 <= days_before_race <= (0 if self.kind == "race" else 3):
                raise ValueError("Session date does not fit the meeting weekend")

    @property
    def session_id(self) -> str:
        return f"{self.meeting.meeting_id}-{self.kind}"


@dataclass(frozen=True)
class ProviderSession:
    ref: ProviderRef
    season: int
    session_label: str
    provider_round: int | None = None
    race_date: date | None = None
    session_date: date | None = None
    circuit_ref: ProviderRef | None = None
    location: str | None = None


def match_provider_session(
    session: SessionIdentity,
    candidates: Iterable[ProviderSession],
    *,
    provider: str,
    expected_provider_round: int | None = None,
) -> ProviderSession | None:
    """Resolve one session using event-local dates and validated place evidence.

    The Jolpica round defaults to the existing live round mapping. For other
    providers, callers supply the expected round when candidates carry one.
    """
    meeting = session.meeting
    if is_cancelled_round(meeting.season, meeting.round_no):
        return None
    if expected_provider_round is None and provider == "jolpica":
        expected_provider_round = external_round_no(meeting.season, meeting.round_no)
    session_date = session.session_date
    if session_date is None and session.kind == "race":
        session_date = meeting.race_date
    circuit_refs = (ProviderRef("jolpica", meeting.circuit.circuit_id), *meeting.circuit.provider_refs)
    location = normalize_driver_name_key(meeting.location)

    matches = []
    for candidate in candidates:
        if candidate.ref.provider != provider or not candidate.ref.key or candidate.season != meeting.season:
            continue
        if normalize_session_kind(candidate.season, candidate.session_label) != session.kind:
            continue
        if candidate.provider_round is not None and candidate.provider_round != expected_provider_round:
            continue
        if candidate.race_date is not None and candidate.race_date != meeting.race_date:
            continue
        if candidate.session_date is not None:
            if session_date is not None and candidate.session_date != session_date:
                continue
            if not 0 <= (meeting.race_date - candidate.session_date).days <= 3:
                continue
        if candidate.race_date is None and (session_date is None or candidate.session_date is None):
            continue
        candidate_location = normalize_driver_name_key(candidate.location)
        if candidate_location and location and candidate_location != location:
            continue
        if candidate.circuit_ref is not None:
            if candidate.circuit_ref.provider != provider or candidate.circuit_ref not in circuit_refs:
                continue
        elif not (location and candidate_location == location):
            continue
        matches.append(candidate)
    return matches[0] if len(matches) == 1 else None


@dataclass(frozen=True)
class DriverIdentity:
    driver_id: str
    display_name: str


@dataclass(frozen=True)
class ConstructorEntry:
    session_id: str
    constructor_id: str
    provider_refs: tuple[ProviderRef, ...] = ()

    @property
    def entry_id(self) -> str:
        return f"{self.session_id}:constructor:{self.constructor_id}"


@dataclass(frozen=True)
class SessionEntry:
    session_id: str
    driver: DriverIdentity
    constructor: ConstructorEntry | None = None
    car_number: int | None = None
    abbreviation: str | None = None
    provider_refs: tuple[ProviderRef, ...] = ()

    def __post_init__(self) -> None:
        if self.constructor is not None and self.constructor.session_id != self.session_id:
            raise ValueError("Driver and constructor entries must belong to the same session")

    @property
    def entry_id(self) -> str:
        return f"{self.session_id}:driver:{self.driver.driver_id}"


def resolve_session_entry(
    session: SessionIdentity,
    entries: Iterable[SessionEntry],
    *,
    driver_id: str | None = None,
    provider_ref: ProviderRef | None = None,
    display_name: str | None = None,
    car_number: int | None = None,
    abbreviation: str | None = None,
) -> SessionEntry | None:
    """Find a unique entry with exact agreement on all supplied identifiers."""
    season = session.meeting.season

    def name_key(name: str | None) -> str:
        return normalize_driver_name_key(canonical_driver_name(season, name))

    name = name_key(display_name)
    code = (abbreviation or "").strip().casefold()
    if not (driver_id or (provider_ref and provider_ref.key) or name or car_number is not None or code):
        return None
    matches = [
        entry for entry in entries
        if entry.session_id == session.session_id
        and (driver_id is None or driver_id == entry.driver.driver_id)
        and (provider_ref is None or provider_ref in entry.provider_refs
             or provider_ref == ProviderRef("jolpica", entry.driver.driver_id))
        and (not name or name == name_key(entry.driver.display_name))
        and (car_number is None or car_number == entry.car_number)
        and (not code or code == (entry.abbreviation or "").strip().casefold())
    ]
    return matches[0] if len(matches) == 1 else None
