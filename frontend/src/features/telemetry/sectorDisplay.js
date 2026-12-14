import { eventPoint, sameLap } from "./channelDisplay.js";
import { quickerSide } from "./comparisonDisplay.js";
import { hasPosition } from "./replayDisplay.js";

export function sectorCard(a, b, index) {
  const first = a?.sector_timing?.sectors[index]?.duration_s;
  const second = b?.sector_timing?.sectors[index]?.duration_s;
  const paired = [a, b].every(data => data?.lap?.session_key != null && data.lap.driver_number != null
    && data.lap.selected_lap != null) && a.lap.session_key === b.lap.session_key
    && a.season === b.season && a.round === b.round && a.session === b.session;
  const delta = paired && [first, second].every(v => Number.isFinite(v) && v > 0) ? second - first : null;
  return { a: first, b: second, delta, faster: quickerSide(delta) };
}

export function sectorEvents(data, sector) {
  if (!sector?.end) return [];
  const lo = sector.start.elapsed_s, hi = sector.end.elapsed_s;
  return ["brake", "throttle", "gear"].flatMap(key =>
    (data.channels[key]?.events ?? []).filter(event => {
      const t = eventPoint(event).elapsed_s;
      return t < hi && (t >= lo || event.end?.elapsed_s > lo);
    }).map(event => ({ event, key })))
    .sort((a, b) => eventPoint(a.event).elapsed_s - eventPoint(b.event).elapsed_s);
}

export function sectorMarker(spatial, lap, point) {
  if (!spatial?.available || !spatial.bounds || spatial.coordinates?.frame !== "openf1_native_xyz"
      || !spatial.samples?.length || !sameLap(spatial.lap, lap)) return null;
  return spatial.sectors?.find(marker => marker.source === "timing_derived" && marker.utc === point.utc
    && marker.elapsed_s === point.elapsed_s && hasPosition(marker.position)) ?? null;
}

export function exposureRows(key, values) {
  if (!values) return [];
  const total = Object.values(values).reduce((sum, value) => sum + value, 0);
  const labels = { throttle: ["full", "partial", "off"], brake: ["on"], drs: ["active"] };
  return total > 0 ? (labels[key] ?? Object.keys(values)).map(state => ({
    state, total, seconds: values[state] ?? 0, pct: 100 * (values[state] ?? 0) / total,
  })) : [];
}
