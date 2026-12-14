"""Read a validated subset of one immutable local session revision."""

import zlib
from dataclasses import dataclass

from ..core.config import historical_dataset_root
from ..core.identity import DriverIdentity, SessionEntry, SessionIdentity, resolve_session_entry
from ..providers import session_store
from ..providers.fastf1_batch import expected_session


_READ_ERRORS = (OSError, EOFError, zlib.error, ValueError, KeyError, TypeError, AttributeError, OverflowError)


@dataclass(frozen=True)
class HistoricalSession:
    root: str
    expected: SessionIdentity
    manifest: dict

    @property
    def revision(self) -> str:
        return self.manifest["revision"]

    @property
    def source(self) -> str:
        return self.manifest["provider"]

    def observations(self, rows, *, include_stints=False, include_generated=False):
        """Return observations indexed by the API's session-specific display names."""
        names = ("entries", "laps", "stints") if include_stints else ("entries", "laps")
        try:
            data = {}
            for name in names:
                if self.manifest["datasets"].get(name, {}).get("availability") not in ("available", "partial"):
                    return {}
                data[name] = session_store.read_dataset(self.root, self.expected, name, revision=self.revision)
            session_store.validate_batch(self.expected, {**self.manifest, "datasets": data})
            entries = [
                SessionEntry(self.expected.session_id, DriverIdentity(row["driver_id"], row["name"]),
                             car_number=row["car_number"], abbreviation=row["abbreviation"])
                for row in data["entries"]
            ]
            by_id = {}
            for row in rows:
                name = row.get("driver")
                entry = resolve_session_entry(self.expected, entries, display_name=name)
                if entry:
                    by_id[entry.driver.driver_id] = {"driver": name, "laps": [], "stints": []}
            for name in names[1:]:
                for item in data[name]:
                    driver = by_id.get(item["driver_id"])
                    if driver and (name != "laps" or include_generated or item["generated"] is False):
                        driver[name].append(item)
            return {driver["driver"]: driver for driver in by_id.values()}
        except _READ_ERRORS:
            return {}


def open_session(season: int, round_no: int, kind: str) -> HistoricalSession | None:
    root = historical_dataset_root()
    if not root:
        return None
    try:
        expected = expected_session(season, round_no, kind)
        return HistoricalSession(root, expected, session_store.read_manifest(root, expected))
    except _READ_ERRORS:
        return None
