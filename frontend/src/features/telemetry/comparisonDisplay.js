export const DISTANCE = "estimated_distance_m";
export const PAIR_COLORS = { a: "#43c9f5", b: "#ffad58" };

export const CHANNELS = [
  { key: "speed", title: "Speed", unit: "km/h" },
  { key: "delta_s", title: "Estimated time delta", unit: "s" },
  { key: "throttle", title: "Throttle", unit: "%", domain: [0, 100] },
  { key: "brake", title: "Brake application", step: true, domain: [0, 100], ticks: [0, 100] },
  { key: "gear", title: "Gear", step: true, domain: [0, 8] },
  { key: "rpm", title: "Engine speed", unit: "rpm" },
  { key: "drs", title: "DRS activation", step: true, domain: [0, 1], ticks: [0, 1] },
];

const numeric = value => Number.isFinite(value) ? value : null;

export function prepareComparison(response, season) {
  if (!response?.available || response.coordinate !== DISTANCE || response.units?.[DISTANCE] !== "m") return null;
  const { aligned, overlap } = response;
  const distances = aligned?.[DISTANCE];
  if (!Array.isArray(distances) || distances.length < 2) return null;
  if (overlap?.start_m !== distances[0] || overlap?.end_m !== distances.at(-1)) return null;

  const supported = new Set();
  const rows = distances.map((distance, index) => {
    const row = { distance, delta_s: numeric(aligned.delta_s?.[index]) };
    if (row.delta_s !== null) supported.add("delta_s");
    for (const side of ["a", "b"]) {
      const columns = aligned[side];
      row[`${side}_elapsed_s`] = numeric(columns?.elapsed_s?.[index]);
      for (const { key } of CHANNELS) {
        if (key === "delta_s") continue;
        let value = numeric(columns?.[key]?.[index]);
        if (key === "drs") {
          const state = columns?.drs_state?.[index];
          value = season >= 2026 ? null : state === "open" ? 1 : state === "closed" ? 0 : null;
          row[`${side}_drsEligible`] = value === 0 && columns?.drs_raw?.[index] === 8;
        }
        row[`${side}_${key}`] = value;
        if (value !== null) supported.add(key);
      }
    }
    return row;
  });
  return { rows, channels: CHANNELS.filter(({ key }) => supported.has(key)) };
}

// Resolve cursor coordinates against the shared observations for charts and future linked views.
export function nearestIndex(rows, distance, first, last) {
  if (!Number.isFinite(distance)) return null;
  const minimum = first;
  while (first < last) {
    const mid = Math.floor((first + last) / 2);
    if (rows[mid].distance < distance) first = mid + 1;
    else last = mid;
  }
  return first > minimum
    && distance - rows[first - 1].distance < rows[first].distance - distance ? first - 1 : first;
}

export function rangeWithBoundary([first, last], side, index) {
  return side === "start" ? [Math.min(index, last - 1), last] : [first, Math.max(index, first + 1)];
}

export function visibleChannels(channels, hidden) {
  return channels.filter(({ key }) => !hidden.includes(key));
}

export function traceFallback(a, b, comparisonSettled, plot) {
  if (plot || (a && b && !comparisonSettled)) return [];
  return [["a", a], ["b", b]].filter(([, selection]) => selection);
}

export function signedSeconds(value) {
  if (!Number.isFinite(value)) return "—";
  if (value === 0) return "0.000 s";
  const magnitude = Math.abs(value);
  const sign = value > 0 ? "+" : "−";
  return magnitude < .001 ? `${sign}<0.001 s` : `${sign}${magnitude.toFixed(3)} s`;
}

export function quickerSide(delta) {
  return !Number.isFinite(delta) || delta === 0 ? null : delta > 0 ? "a" : "b";
}

export function reading(key, value, eligible = false) {
  if (!Number.isFinite(value)) return "—";
  if (key === "brake") return value === 100 ? "Applied" : "Released";
  if (key === "drs") return value === 1 ? "Open" : eligible ? "Closed (eligible)" : "Closed";
  if (key === "gear") return value === 0 ? "N" : String(value);
  return Number(value.toFixed(key === "elapsed_s" ? 3 : 1)).toLocaleString();
}

export function comparisonMessage(reason) {
  switch (reason) {
    case "comparison_not_found": return "Comparison is unavailable on this server or for this selection.";
    case "pit_excursion": return "A selected lap includes a pit excursion.";
    case "trace_unavailable": return "Telemetry is missing for at least one selected lap.";
    case "unsupported_origin":
    case "boundary_conflict": return "The available lap timing cannot support a shared distance axis.";
    case "no_overlap": return "The laps have no shared supported distance range.";
    default: return "Distance comparison is unavailable for these laps.";
  }
}
