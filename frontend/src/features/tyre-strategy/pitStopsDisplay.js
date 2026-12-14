export const metricLabels = { stationary: "Stationary", lane: "Pit lane" };

export function defaultPitMetric(availability) {
  return availability.stationary || !availability.lane ? "stationary" : "lane";
}

export function pitSeconds(value, digits = 0, signed = false) {
  if (!Number.isFinite(value)) return "—";
  if (signed && value !== 0 && Math.abs(value) < 0.5 * 10 ** -digits) {
    return `${value > 0 ? "+" : "−"}<${pitSeconds(10 ** -digits, digits)}`;
  }
  const formatted = new Intl.NumberFormat("en", {
    useGrouping: false, minimumFractionDigits: digits, maximumFractionDigits: digits,
    signDisplay: signed ? "exceptZero" : "auto",
  }).format(value);
  return `${formatted} s`;
}

export function measured(measurement) {
  return pitSeconds(measurement?.seconds, measurement?.digits);
}

export function filterStops(stops, driver, team) {
  return stops.filter(stop => (!driver || stop.driver === driver) && (!team || stop.team === team));
}

export function leaderboard(data, stops, metric, view, sort) {
  const selected = new Set(stops.map(stop => stop[view === "drivers" ? "driver" : "team"]));
  const rows = view === "stops" ? stops : data[view].filter(row => selected.has(row[view === "drivers" ? "driver" : "team"]));
  const stat = view === "stops" ? "seconds" : `${sort}_s`;
  const rank = view === "stops" ? "rank" : `${sort}_rank`;
  return rows.map(row => ({
    row, value: row[metric]?.[stat], rank: row[metric]?.[rank], digits: row[metric]?.digits,
    stopId: row.id || row[metric]?.fastest_stop_id
      || stops.find(stop => view === "drivers" ? stop.driver === row.driver : stop.team === row.team)?.id,
  })).sort((a, b) => {
    if (view === "stops" && sort === "lap") return (a.row.lap ?? Infinity) - (b.row.lap ?? Infinity) || 0;
    if (a.value == null) return b.value == null ? 0 : 1;
    if (b.value == null) return -1;
    return sort === "slowest" ? b.value - a.value : a.value - b.value;
  });
}

export function selectedStop(stops, id, metric) {
  return stops.find(stop => stop.id === id)
    || stops.reduce((best, stop) => (stop[metric]?.seconds ?? Infinity) < (best?.[metric]?.seconds ?? Infinity)
      ? stop : best, undefined)
    || stops[0];
}

export function timelineLaps(stops) {
  const groups = new Map();
  for (const stop of stops) {
    if (!Number.isInteger(stop.lap) || stop.lap < 1) continue;
    if (!groups.has(stop.lap)) groups.set(stop.lap, []);
    groups.get(stop.lap).push(stop);
  }
  return [...groups].sort(([a], [b]) => a - b);
}

export function compareStops(a, b, metric) {
  if (!a || !b || a.source !== b.source || a.id === b.id || !a[metric] || !b[metric]) return null;
  return { seconds: a[metric].seconds - b[metric].seconds, digits: Math.min(a[metric].digits, b[metric].digits) };
}

export function laneBreakdown(stop) {
  if (!Number.isFinite(stop.remaining_lane_s) || stop.stationary?.seconds > stop.lane?.seconds
    || !(stop.lane?.seconds > 0) || !Number.isFinite(stop.stationary?.seconds)) return null;
  return {
    stationaryPercent: 100 * stop.stationary.seconds / stop.lane.seconds,
    remainder: pitSeconds(stop.remaining_lane_s, Math.min(stop.stationary.digits, stop.lane.digits)),
  };
}

export function pitStopsError(error) {
  return error?.status === 404
    ? "Pit Stops are unavailable on this server for the selected session."
    : "Pit Stops could not be loaded for this session.";
}
