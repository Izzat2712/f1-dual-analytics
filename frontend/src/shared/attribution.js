import { observation } from "./observations.js";

const providers = new Map([
  ["jolpica", "Jolpica"],
  ["openf1", "OpenF1"],
  ["fastf1", "FastF1"],
  ["published_season_snapshot", "Published season snapshot"],
  ["unavailable", "Unavailable"],
]);

export function sourceLabel(source) {
  const name = typeof source === "string" ? source.trim() : "";
  return providers.get(name.toLowerCase()) ?? (name || "Source unspecified");
}

export function positionsAttribution({ source, quality }) {
  const method = quality?.positions_method;
  const details = [`Position history from ${sourceLabel(source)}.`];
  if (method === "reported") details.push("Reported lap positions.");
  if (method === "reconstructed_from_lap_times") details.push("Positions reconstructed from lap timing.");
  if (method === "reconstructed") {
    const provenance = quality.position_source;
    details.push(provenance ? `Position provenance: ${provenance}.` : "Reconstructed lap positions.");
  }
  if (quality?.carried_forward_laps?.length) details.push("Some positions were carried forward across missing laps.");
  return details.join(" ");
}

export function sectorAvailability(track, selectedSector) {
  return {
    timing: Boolean(track?.sectors_available),
    carMetrics: [selectedSector?.driverA, selectedSector?.driverB].some(sector =>
      ["avg_speed_kph", "avg_throttle_pct", "avg_brake_pct"].some(key => observation(sector?.[key]) !== null)
    ),
  };
}

export function tyreStintDetails(stint) {
  const compound = stint.compound?.trim() || "UNKNOWN";
  const compoundSource = compound.toUpperCase() !== "UNKNOWN"
    && stint.compound_source && stint.compound_source !== "unknown"
    ? sourceLabel(stint.compound_source)
    : null;
  const age = (value) => Number.isFinite(value) && value >= 0 ? `${value} laps` : "unknown";
  const hasAge = Number.isFinite(stint.first_age_laps) || Number.isFinite(stint.last_age_laps);
  return {
    compound,
    compoundSource,
    boundary: stint.boundary_source === "derived" ? "Bounds derived from lap observations" : null,
    age: hasAge ? `${age(stint.first_age_laps)} at start · ${age(stint.last_age_laps)} at end` : null,
    freshness: stint.fresh === true ? "Fresh" : stint.fresh === false ? "Previously used"
      : Object.hasOwn(stint, "fresh") ? "Unknown" : null,
  };
}
