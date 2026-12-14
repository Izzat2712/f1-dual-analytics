
export const INSIGHT_TABS = { sectors: "Sectors", ideal: "Ideal Lap", speeds: "Speeds" };
export const SPEED_POINTS = { st: "Speed trap", i1: "Intermediate 1", i2: "Intermediate 2" };

export function hasInsights(data) {
  const available = data?.availability;
  return Boolean(available?.sectors || available?.ideal || Object.values(available?.speeds ?? {}).some(Boolean));
}

export function rankedInsights(rows, measurement, team = "") {
  return rows.filter(row => !team || row.team === team).sort((a, b) =>
    (measurement(a)?.rank ?? Infinity) - (measurement(b)?.rank ?? Infinity) ||
    (a.driver ?? a.team).localeCompare(b.driver ?? b.team));
}

export function selectedRow(rows, name, identity = "driver") {
  return rows.find(row => row[identity] === name) ?? rows[0];
}

export function sectorProgression(drivers, sector) {
  const series = drivers.map(d => new Map(d.laps.map(p => [p.lap, p.sectors_s[sector]])));
  const laps = series.flatMap(points => [...points.keys()]);
  if (!laps.length) return [];
  const first = Math.min(...laps);
  return Array.from({ length: Math.max(...laps) - first + 1 }, (_, index) => {
    const lap = first + index;
    return { lap, values: series.map(points => points.get(lap) ?? null) };
  });
}

export function idealComparison(ideal) {
  return {
    actual: ideal.actual_s, actualLap: ideal.actual_lap, ideal: ideal.comparable_ideal_s,
    sectorLaps: ideal.comparable_sector_laps, difference: ideal.difference_s,
    count: ideal.complete_count, limitation: ideal.limitation,
  };
}

export function speedPoint(availability, selected) {
  return Object.hasOwn(SPEED_POINTS, selected) ? selected :
    Object.keys(SPEED_POINTS).find(point => availability?.[point]) ?? "st";
}

export function insightsError(error) {
  return error.status === 404 ? "Session Insights is unavailable on this backend or for this round." :
    "Session Insights could not be loaded. Try again shortly.";
}
