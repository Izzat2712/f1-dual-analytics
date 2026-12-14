export const OUTCOMES = {
  finished: { label: "Finished", code: "F", color: "#50d8ae" },
  mechanical: { label: "Mechanical retirement", code: "M", color: "#ff797d" },
  incident: { label: "Incident retirement", code: "I", color: "#ffc15c" },
  other_retirement: { label: "Other retirement cause", code: "O", color: "#bcabff" },
  unknown_retirement: { label: "Unknown retirement cause", code: "R?", color: "#9aa9c9" },
  other_non_finish: { label: "Other non-finish", code: "NF", color: "#ed9dd7" },
  dns: { label: "Did not start", code: "DNS", color: "#93bade" },
  withdrawal: { label: "Withdrawal", code: "WD", color: "#85c8e7" },
  disqualified: { label: "Disqualified", code: "DQ", color: "#ed997c" },
  unknown: { label: "Unsupported outcome", code: "?", color: "#c0c5d3" },
};

const RETIREMENTS = new Set(["mechanical", "incident", "other_retirement", "unknown_retirement"]);

export function formatRate(value) {
  return Number.isFinite(value) ? `${(100 * value).toFixed(1)}%` : "—";
}

export function entityName(name, view) {
  return name ?? { drivers: "Unresolved driver", constructors: "Unresolved constructor", power_units: "Unresolved power unit" }[view];
}

export function sortLeaderboard(rows, view, metric) {
  return [...rows].sort((a, b) => {
    const first = a[metric] ?? -Infinity;
    const second = b[metric] ?? -Infinity;
    return (first > second ? -1 : first < second ? 1 : 0)
      || entityName(a.name, view).localeCompare(entityName(b.name, view));
  });
}

export function selectEntity(rows, choice) {
  return rows.find(row => row.name === choice) ?? rows[0];
}

export function laneKey(entry) {
  return JSON.stringify([entry.driver, entry.constructor]);
}

export function prepareTimeline(rounds, view, name) {
  const field = { constructors: "constructor", drivers: "driver", power_units: "power_unit" }[view];
  const lanes = new Map();
  const events = rounds.map(event => {
    const entries = event.entries.filter(entry => entry[field] === name);
    const byLane = new Map(entries.map(entry => {
      const key = laneKey(entry);
      lanes.set(key, { key, driver: entry.driver, constructor: entry.constructor });
      return [key, entry];
    }));
    return { ...event, entries, byLane };
  });
  return { lanes: [...lanes.values()], events };
}

export function filterObservations(entries, category) {
  return category ? entries.filter(entry => entry.outcome === category) : entries;
}

export function buildProgression(events, category) {
  let total = 0;
  let starts = 0;
  return events.map(event => {
    const count = category ? filterObservations(event.entries, category).length
      : event.entries.filter(entry => RETIREMENTS.has(entry.outcome)).length;
    total += count;
    starts += event.entries.filter(entry => entry.started === true).length;
    return { round: event.round, race: event.race, total, starts, observed: event.entries.length };
  });
}

export function reliabilityError(error) {
  return error.status === 404 ? "Reliability is unavailable on this server." : error.message;
}
