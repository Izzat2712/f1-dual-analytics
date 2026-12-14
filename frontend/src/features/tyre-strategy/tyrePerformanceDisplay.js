export const AXES = {
  lap: "Race lap",
  tyre_age_laps: "Tyre age at lap start",
  stint_lap: "Stint-relative lap",
};
export const stintKey = stint => JSON.stringify([stint.start_lap, stint.end_lap]);
export const selectionKey = (driver, stint) => JSON.stringify([driver, stintKey(stint)]);
export const freshnessLabel = fresh => fresh === true ? "Fresh" : fresh === false ? "Previously used" : "Freshness unknown";

export function strategyDrivers(data) {
  const analyses = new Map(data?.performance?.drivers?.map(driver => [driver.driver, driver]));
  return (data?.drivers ?? []).map(driver => {
    const analysis = analyses.get(driver.driver);
    const stints = new Map(analysis?.stints.map(stint => [stintKey(stint), stint]));
    return {
      ...driver,
      pit_in_laps: analysis?.pit_in_laps ?? driver.pit_in_laps ?? [],
      pit_out_laps: analysis?.pit_out_laps ?? driver.pit_out_laps ?? [],
      stints: driver.stints.map(stint => ({
        ...stint, compound: stint.compound || "UNKNOWN", analysis: stints.get(stintKey(stint)),
      })),
    };
  }).filter(driver => driver.stints.length);
}

export function visibleStints(drivers, driverName, compound, selectedKey) {
  const rows = drivers.filter(driver => !driverName || driver.driver === driverName);
  const choices = rows.flatMap(driver => driver.stints
    .filter(stint => !compound || stint.compound === compound)
    .map(stint => ({ driver, stint, key: selectionKey(driver.driver, stint) })));
  const selected = choices.find(choice => choice.key === selectedKey)
    ?? choices.find(choice => choice.stint.analysis?.included)
    ?? choices[0];
  return { rows, selected };
}

export function coverageMessage(data) {
  const performance = data?.performance;
  if (!performance) return "Tyre Performance is unavailable on this backend. You can still explore the strategy timeline.";
  if (performance.condition_selection_required) return "Select dry or wet conditions for Clean Stint.";
  if (!performance.availability?.pace) return performance.policy === "clean_stint"
    ? "There is insufficient verified evidence for Clean Stint. Choose another policy to explore the timing."
    : "No lap times meet the selected criteria.";
  if (performance.limitations?.includes("Track conditions could not be fully verified.")) {
    return "Track conditions could not be fully verified.";
  }
  return null;
}

export function chartRows(laps, axis) {
  const points = laps.filter(lap => Number.isFinite(lap[axis])).map(lap => ({
    x: lap[axis], lap,
    eligible: lap.included && lap.lap_time_s > 0 ? lap.lap_time_s : null,
    excluded: !lap.included && lap.lap_time_s > 0 ? lap.lap_time_s : null,
  })).sort((a, b) => a.x - b.x);
  const rows = [];
  for (const point of points) {
    const previous = rows.at(-1);
    if (previous && (point.x - previous.x > 1 || Math.abs(point.lap.lap - previous.lap.lap) > 1)) {
      rows.push({ x: (point.x + previous.x) / 2, eligible: null, excluded: null });
    }
    rows.push(point);
  }
  return rows;
}

export function trendSegment(stint, axis, min, max) {
  const trend = stint?.trend;
  if (!Number.isFinite(min) || !Number.isFinite(max)
    || !Number.isFinite(trend?.slope_s_per_lap) || !Number.isFinite(trend?.first_fitted_s)
    || !trend.range?.every(Number.isFinite)) return null;
  // Translate an axis only when every contributing observation has the same offset.
  const offsets = new Set(stint.laps.filter(lap => lap.included)
    .map(lap => Number.isFinite(lap[axis]) && Number.isFinite(lap[trend.axis]) ? lap[axis] - lap[trend.axis] : null));
  if (offsets.size !== 1 || offsets.has(null)) return null;
  const [offset] = offsets;
  const [start, end] = trend.range;
  const left = Math.max(min, start + offset);
  const right = Math.min(max, end + offset);
  if (right <= left) return null;
  return [left, right].map(x => ({ x, y: trend.first_fitted_s + (x - offset - start) * trend.slope_s_per_lap }));
}

const interruptionLabels = {
  safety_car: "Safety Car", virtual_safety_car: "Virtual Safety Car", red_flag: "Red flag", yellow_flag: "Yellow flag",
};
export function interruptionLabelsFor(ids, intervals) {
  return [...new Set((intervals ?? []).filter(event => ids?.includes(event.start_event_id))
    .map(event => interruptionLabels[event.kind]).filter(Boolean))];
}

const reasonLabels = {
  opening_lap: "Opening lap", pit_in_lap: "Pit entry", pit_out_lap: "Pit exit", deleted_lap: "Deleted lap",
  generated_lap: "Generated timing", invalid_lap: "Invalid timing", invalid_duration: "Invalid timing",
  inaccurate_lap: "Inaccurate timing", missing_duration: "Timing unavailable", reconstructed_timing: "Reconstructed timing",
  incompatible_conditions: "Different track conditions", incompatible_tyres: "Compound and conditions differ",
  condition_selection_required: "Select dry or wet conditions", unknown_tyre_age: "Tyre age unavailable",
  unknown_compound: "Compound unavailable", missing_stint: "Stint membership unverified", ...interruptionLabels,
};
export function exclusionLabels(lap) {
  return [...new Set((lap.reasons ?? []).map(reason => reasonLabels[reason] || "Required evidence unavailable"))];
}

export function hasWindow(lap) {
  return Date.parse(lap.start_utc) < Date.parse(lap.end_utc);
}

const knownCompounds = new Set(["SOFT", "MEDIUM", "HARD", "INTERMEDIATE", "WET"]);
export function compareStints(a, b, method, condition) {
  const empty = message => ({ matched: 0, median: null, message });
  if (!a?.observed_stint || !b?.observed_stint || a.compound !== b.compound || !knownCompounds.has(a.compound)) {
    return empty("Choose two observed stints on the same known compound to match laps.");
  }
  const expected = ["INTERMEDIATE", "WET"].includes(a.compound) ? "wet" : "dry";
  function eligible(stint) {
    return stint.laps.filter(lap => lap.included && lap.lap_time_s > 0 && lap.compound === stint.compound
      && lap.conditions === expected && (!condition || lap.conditions === condition));
  }
  const left = eligible(a);
  const right = eligible(b);
  if (!left.length || !right.length) return empty("There are no eligible laps with compatible, known conditions on both sides.");

  function matches(lap, other) {
    if (method === "concurrent") {
      return hasWindow(lap) && hasWindow(other) && Date.parse(lap.start_utc) < Date.parse(other.end_utc)
        && Date.parse(other.start_utc) < Date.parse(lap.end_utc);
    }
    return Number.isFinite(lap[method]) && lap[method] === other[method];
  }
  const deltas = [];
  for (const lap of left) {
    const candidates = right.filter(other => matches(lap, other));
    if (candidates.length === 1 && left.filter(other => matches(other, candidates[0])).length === 1) {
      deltas.push(lap.lap_time_s - candidates[0].lap_time_s);
    }
  }
  if (!deltas.length) return empty("No unambiguous compatible laps match on this axis.");
  deltas.sort((x, y) => x - y);
  const middle = Math.floor(deltas.length / 2);
  const median = deltas.length % 2 ? deltas[middle] : (deltas[middle - 1] + deltas[middle]) / 2;
  return { matched: deltas.length, median, message: deltas.length < 5 ? "Small sample. Treat the difference as descriptive." : null };
}
