import { compatibleCoverage } from "./channelDisplay.js";
import { queries } from "../../shared/queries.js";

export const LIMIT = 5;
const positive = value => Number.isFinite(value) && value > 0;
const sameSession = (data, [season, round, session]) => data?.season === season
  && data.round === round && data.session === session && ["race", "sprint"].includes(session);

export function cachedContext(client, scope, driver) {
  function read(options, allowTimingFallback = false) {
    const state = client.getQueryState(options.queryKey);
    const data = state?.data;
    if (!state?.isInvalidated && sameSession(data, scope) &&
      (data.source === "openf1" || (allowTimingFallback && data.source === "jolpica"))) return data;
  }
  const find = rows => rows?.find(row => row.driver === driver);
  const pace = find(read(queries.racePace(...scope, false), true)?.drivers);
  const tyres = read(queries.tyrePerformance(...scope, null));
  const strategy = find((tyres ?? read(queries.tyres(...scope, false)))?.drivers);
  const analysis = find(tyres?.performance?.drivers);
  return lap => {
    const timing = pace?.laps.find(row => row.lap === lap);
    const stint = analysis?.stints.find(s => s.start_lap <= lap && lap <= s.end_lap);
    const point = stint?.laps.find(row => row.lap === lap);
    const base = strategy?.stints.find(s => s.start_lap <= lap && lap <= s.end_lap);
    const pit = [analysis, strategy].some(row => row?.pit_in_laps?.includes(lap)
      || row?.pit_out_laps?.includes(lap) || row?.pit_out_laps?.includes(lap + 1));
    return {
      excluded: pit || timing?.included === false || point?.included === false,
      compound: point?.compound ?? timing?.compound ?? stint?.compound ?? base?.compound,
      stint: point?.stint ?? timing?.stint ?? stint?.stint,
      age: point?.tyre_age_laps ?? timing?.tyre_age_laps,
    };
  };
}

export function candidates(entry, items, context) {
  if (!entry || items.some(item => item.pending)) return [];
  const used = items.filter(item => item.driver === entry.driver);
  if (used.length >= LIMIT) return [];
  return entry.laps.filter(lap => Number.isInteger(lap) && lap > 1 && !context(lap).excluded
    && !used.some(item => item.lap === lap)).sort((a, b) => a - b);
}

export async function loadSample(client, scope, selection) {
  const options = queries.telemetryChannels(...scope, selection, true);
  const data = await client.fetchQuery({ ...options, retry: false });
  const p = data?.lap;
  if (!sameSession(data, scope) || data.representation !== "channels"
    || p?.driver !== selection.driver || p.selected_lap !== selection.lap
    || !positive(p.session_key) || !positive(p.driver_number)) return null;
  if (!p.eligibility?.timing_only || p.pit_status === "excursion" || p.coverage?.timing_conflict
    || !positive(p.recorded_lap_s) || !positive(data.window_s)) return null;
  // Keep the selected summaries only. Event windows remain in the shared query cache.
  const channels = Object.fromEntries(Object.entries(data.channels).map(([key, channel]) => {
    const { available, complete, exposure, counts, valid_s } = channel;
    return [key, { available, complete, exposure, counts, valid_s }];
  }));
  return { season: data.season, round: data.round, session: data.session, lap: p, channels,
    thresholds_pct: data.thresholds_pct, sectors: data.sector_timing?.sectors.map(s => s.duration_s) ?? [] };
}

export function sampleRows(items, driver, context) {
  const rows = items.filter(item => item.driver === driver);
  const first = rows.find(item => item.data)?.data.lap;
  return rows.map(item => {
    const info = context(item.lap);
    const p = item.data?.lap;
    const accepted = p && !info.excluded && first.session_key === p.session_key
      && first.driver_number === p.driver_number;
    return { ...item, info, data: accepted ? item.data : null };
  });
}

export function distribution(values) {
  const sorted = values.filter(Number.isFinite).sort((a, b) => a - b);
  const n = sorted.length;
  if (!n) return null;
  const median = (sorted[Math.floor((n - 1) / 2)] + sorted[Math.floor(n / 2)]) / 2;
  return { n, median, min: sorted[0], max: sorted[n - 1], iqr: n === 5 ? sorted[3] - sorted[1] : null };
}

export function summarize(rows, key) {
  const samples = rows.map(row => row.channels[key]).filter(c => c?.available && positive(c.valid_s) && c.exposure);
  if (!samples.length) return null;
  if (key === "throttle" && rows.some(row => ["off_max", "apply_min", "full_min"].some(field =>
    !Number.isFinite(row.thresholds_pct?.[field]) || row.thresholds_pct[field] !== rows[0].thresholds_pct?.[field]))) return null;
  const valid = samples.reduce((sum, c) => sum + c.valid_s, 0);
  const seconds = {};
  for (const sample of samples) for (const { state, seconds: value } of sample.exposure) {
    if (!Number.isFinite(value)) return null;
    seconds[state] = (seconds[state] ?? 0) + value;
  }
  const counts = samples.map(({ counts }) => key === "gear"
    ? Number.isFinite(counts?.upshift) && Number.isFinite(counts?.downshift) ? counts.upshift + counts.downshift : null
    : counts?.application);
  return { valid, n: samples.length, seconds,
    count: counts.every(Number.isFinite) ? counts.reduce((a, b) => a + b, 0) : null,
    pct: state => 100 * (seconds[state] ?? 0) / valid };
}

export function comparable(a, b, key) {
  if (!a.length || !b.length) return false;
  const first = a[0], other = b[0];
  const conditions = new Set([...a, ...b].map(row => row.lap.eligibility?.conditions).filter(Boolean));
  if (conditions.size > 1) return false;
  if ((first.lap.driver === other.lap.driver) !== (first.lap.driver_number === other.lap.driver_number)) return false;
  return [...a, ...b].every(row => row.channels[key]?.available && positive(row.channels[key].valid_s)
    && compatibleCoverage(first, row, key));
}
