const distance = { key: "estimated_distance_m", label: "Estimated distance", unit: "m" };
const elapsed = { key: "elapsed_s", label: "Elapsed time", unit: "s" };
const progress = { key: "sample_progress_pct", label: "Sample progress", unit: "%" };

export function telemetryPlot(trace, channel, preferred) {
  const samples = trace.samples;
  const axes = [];
  const supported = trace.coordinates;
  if (supported?.estimated_distance_m) {
    const usable = samples.filter(row => Number.isFinite(row.estimated_distance_m) && Number.isFinite(row[channel]));
    if (usable.length && usable.at(-1).estimated_distance_m > usable[0].estimated_distance_m) axes.push(distance);
  }
  if (supported?.elapsed_s) axes.push(elapsed);
  axes.push(progress);
  const axis = axes.find(option => option.key === preferred) ?? axes[0];
  const points = [];
  for (const row of samples) {
    const x = axis === progress ? row.sample_progress_pct ?? row.distance_pct : row[axis.key];
    if (!Number.isFinite(x)) continue;
    if (row.break_before && points.length) {
      points.push({ x: (points.at(-1).x + x) / 2, value: null });
    }
    points.push({ x, value: Number.isFinite(row[channel]) ? row[channel] : null });
  }
  const partial = trace.coverage?.complete === false;
  const note = axis === distance
    ? "Estimated from recorded speed. Only supported distances are shown."
    : supported && !axes.includes(distance) ? "Distance unavailable for this trace." : "";
  return { axis, axes, points, note: [partial && "Partial telemetry coverage.", note].filter(Boolean).join(" ") };
}

export function coordinateLabel(axis, x, precision = 2) {
  return Number.isFinite(x) ? Number(x.toFixed(precision)) + (axis.unit === "%" ? "" : " ") + axis.unit : "-";
}
