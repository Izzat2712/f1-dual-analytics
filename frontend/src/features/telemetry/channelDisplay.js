import { nearestIndex } from "./comparisonDisplay.js";

export const channelNames = { brake: "Braking", throttle: "Throttle", gear: "Gears", drs: "DRS" };

export function channelPlan(selections, active, optionsFor) {
  const options = [];
  const indexes = {};
  const keys = new Map();
  if (active) for (const side of ["a", "b"]) {
    if (!selections[side]) continue;
    const option = optionsFor(selections[side]);
    if (!option.enabled) continue;
    const key = JSON.stringify(option.queryKey);
    if (!keys.has(key)) {
      keys.set(key, options.length);
      options.push(option);
    }
    indexes[side] = keys.get(key);
  }
  return { options, indexes };
}

export const channelsForSeason = season => Object.keys(channelNames).filter(key => key !== "drs" || season < 2026);
export const eventPoint = event => event.start ?? event;
export const formatValue = (value, unit = "") => Number.isFinite(value)
  ? `${Number(value.toFixed(3))}${unit === "%" ? "" : unit ? " " : ""}${unit}` : "Unavailable";
export const gearLabel = value => value === 0 ? "Neutral" : `Gear ${value}`;

export function eventName(event, key) {
  if (event.start) return `${event.complete ? "Complete" : "Partial"} ${key === "brake" ? "brake application" : "DRS activation"}`;
  if (key === "gear") {
    return `${event.kind === "upshift" ? "Upshift" : "Downshift"} · ${gearLabel(event.from)} → ${gearLabel(event.to)}${Math.abs(event.to - event.from) > 1 ? " · multi-gear jump" : ""}`;
  }
  return event.kind === "application" ? "Throttle application" : "Throttle release";
}

export function sameLap(a, b) {
  return a?.session_key != null && a.driver_number != null && a.selected_lap != null
    && a.session_key === b?.session_key && a.driver_number === b.driver_number && a.selected_lap === b.selected_lap;
}

export function compatibleCoverage(a, b, key) {
  return Boolean(a?.channels?.[key]?.complete && b?.channels?.[key]?.complete
    && a.season === b.season && a.round === b.round && a.session === b.session
    && a.lap.session_key != null && a.lap.session_key === b.lap.session_key
    && a.lap.pit_status !== "excursion" && b.lap.pit_status !== "excursion"
    && !a.lap.coverage?.timing_conflict && !b.lap.coverage?.timing_conflict
    && (key !== "throttle" || ["off_max", "full_min", "apply_min"]
      .every(field => Number.isFinite(a.thresholds_pct?.[field]) && a.thresholds_pct[field] === b.thresholds_pct?.[field])));
}

export function linkedDistance(plot, bounds, profile, lap, side, channel, point) {
  if (!plot || !sameLap(profile, lap) || !Number.isFinite(point?.estimated_distance_m)) return null;
  const { rows } = plot;
  const first = Math.min(bounds?.[0] ?? 0, rows.length - 2);
  const last = Math.min(bounds?.[1] ?? rows.length - 1, rows.length - 1);
  const distance = Number(point.estimated_distance_m.toFixed(9));
  if (distance < rows[first].distance || distance > rows[last].distance) return null;
  const index = nearestIndex(rows, distance, first, last);
  const supported = row => Number.isFinite(row?.[`${side}_elapsed_s`]) && Number.isFinite(row?.[`${side}_${channel}`]);
  const row = rows[index];
  if (!supported(row)) return null;
  if (row.distance !== distance && !supported(rows[index + (distance > row.distance ? 1 : -1)])) return null;
  return row.distance;
}

export function elapsedMarker(points, elapsed) {
  if (!Number.isFinite(elapsed)) return null;
  const next = points.findIndex(point => point.x >= elapsed);
  if (next < 0 || !Number.isFinite(points[next].value)) return null;
  return points[next].x === elapsed || Number.isFinite(points[next - 1]?.value) ? elapsed : null;
}
