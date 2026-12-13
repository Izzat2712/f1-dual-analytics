from __future__ import annotations

import unicodedata

from ..core.config import DRIVER_NAME_ALIASES_BY_SEASON
from ..season_data import map_driver


def canonical_driver_name(season: int, name: str | None) -> str:
    raw = str(name or "").strip()
    key = unicodedata.normalize("NFD", raw)
    key = "".join(ch for ch in key if unicodedata.category(ch) != "Mn").lower()
    return DRIVER_NAME_ALIASES_BY_SEASON.get(season, {}).get(key, raw)


def map_live_driver(season: int, driver: dict) -> str:
    return canonical_driver_name(season, map_driver(driver))


def normalize_driver_name_key(name: str | None) -> str:
    normalized = unicodedata.normalize("NFKD", str(name or "").strip())
    ascii_only = "".join(ch for ch in normalized if not unicodedata.combining(ch))
    return " ".join(ascii_only.casefold().split())


def resolve_canonical_driver_name(name: str | None, canonical_names: dict[str, str]) -> str | None:
    normalized_name = normalize_driver_name_key(name)
    if not normalized_name:
        return None
    direct = canonical_names.get(normalized_name)
    if direct:
        return direct

    name_tokens = set(normalized_name.split())
    candidates = []
    for canonical_key, canonical_name in canonical_names.items():
        canonical_tokens = set(canonical_key.split())
        if canonical_tokens and (canonical_tokens <= name_tokens or name_tokens <= canonical_tokens):
            candidates.append(canonical_name)

    if len(candidates) == 1:
        return candidates[0]
    return str(name) if name else None


def driver_code_from_name(driver_name: str) -> str:
    parts = str(driver_name or "").strip().split()
    if not parts:
        return ""
    return parts[-1][:3].upper()


def resolve_driver_selection(requested: str | None, available: list[str]) -> str | None:
    if not available:
        return None
    if not requested:
        return available[0]
    req = str(requested).strip()
    if not req:
        return available[0]
    if req in available:
        return req
    req_norm = normalize_driver_label(req)
    for name in available:
        if normalize_driver_label(name) == req_norm:
            return name
    return None


def normalize_driver_label(name: str | None) -> str:
    raw = unicodedata.normalize("NFD", str(name or ""))
    no_marks = "".join(ch for ch in raw if unicodedata.category(ch) != "Mn")
    return "".join(ch for ch in no_marks.lower().strip() if ch.isalnum() or ch.isspace())
