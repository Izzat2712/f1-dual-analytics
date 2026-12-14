export function formatSeconds(value, signed = false) {
  if (!Number.isFinite(value)) return "—";
  return `${signed && value > 0 ? "+" : ""}${value.toFixed(3)} s`;
}

export function leaderboard(drivers, ranking, team = "") {
  const key = ranking === "consistency" ? "consistency_rank" : "pace_rank";
  return drivers.filter(row => !team || row.team === team).sort((a, b) =>
    (a.summary[key] ?? Infinity) - (b.summary[key] ?? Infinity) || a.driver.localeCompare(b.driver));
}

export function initialDrivers(drivers) {
  const ranked = leaderboard(drivers, "pace");
  return [...ranked.filter(d => d.included), ...ranked.filter(d => !d.included && d.available)]
    .slice(0, 2).map(d => d.driver);
}

export function toggleDriver(selected, driver) {
  return selected.includes(driver) ? selected.filter(name => name !== driver) : [...selected, driver];
}

export function lapRows(drivers, first, last, showExcluded) {
  const byDriver = drivers.map(d => new Map(d.laps.map(p => [p.lap, p])));
  return Array.from({ length: Math.max(0, last - first + 1) }, (_, i) => {
    const lap = first + i;
    const points = byDriver.map(pointsByLap => pointsByLap.get(lap));
    return { lap, points, ...Object.fromEntries(points.flatMap((p, index) => [
      [`included${index}`, p?.included && Number.isFinite(p.lap_time_s) ? p.lap_time_s : null],
      [`excluded${index}`, showExcluded && p && !p.included && Number.isFinite(p.lap_time_s) ? p.lap_time_s : null],
    ])) };
  });
}

export function compareLaps(a, b) {
  const eligible = laps => laps.filter(p => p.included && Number.isFinite(p.lap_time_s));
  const other = new Map(eligible(b?.laps ?? []).map(p => [p.lap, p.lap_time_s]));
  const laps = eligible(a?.laps ?? []).filter(p => other.has(p.lap)).map(p => {
    const b_s = other.get(p.lap);
    const delta = Math.round(p.lap_time_s * 1e6) - Math.round(b_s * 1e6);
    return { lap: p.lap, a_s: p.lap_time_s, b_s, delta_s: delta / 1e6 };
  });
  const sorted = laps.map(p => p.delta_s).sort((a, b) => a - b);
  const n = sorted.length;
  return {
    laps, matched: n,
    median: n ? (sorted[Math.floor((n - 1) / 2)] + sorted[Math.floor(n / 2)]) / 2 : null,
    mean: n ? Number((sorted.reduce((sum, delta) => sum + delta, 0) / n).toFixed(6)) : null,
  };
}

const STATUS = {
  unavailable: "Timing is unavailable for this session.",
  insufficient_sample: "Descriptive results are available. No driver meets the ranking threshold.",
  insufficient_coverage: "There is insufficient evidence for the selected analysis.",
  no_eligible_laps: "No observed laps qualify under this policy.",
};

export function analysisStatus(data) {
  if (data.quality?.warnings?.includes("condition_selection_required")) {
    return "Both wet and dry evidence is present. Select a condition for representative pace.";
  }
  return STATUS[data.status] ?? "";
}

export function requestError(error) {
  return error.status === 404 ? "Race Pace is unavailable on this backend or for this round." : error.message;
}
