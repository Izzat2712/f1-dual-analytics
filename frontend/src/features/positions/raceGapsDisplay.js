export const second = 1_000_000;

export function clock(us, precise = false) {
  if (us == null) return "—";
  const iso = new Date(Math.floor(us / 1000)).toISOString();
  return precise ? iso.slice(11, 19) + "." + String(us % second).padStart(6, "0") : iso.slice(11, 19);
}

export function timing(value) {
  return typeof value === "number" ? value.toFixed(3) + " s" : value ?? "—";
}

export function atTime(samples, cursor, fresh) {
  let low = 0, high = samples.length;
  while (low < high) {
    const mid = (low + high) >> 1;
    if (samples[mid][0] <= cursor) low = mid + 1;
    else high = mid;
  }
  const sample = samples[low - 1];
  return sample && cursor - sample[0] <= fresh ? sample : null;
}

export function snapshot(data, cursor, selected, metric) {
  const rows = data.drivers.map(driver => {
    const sample = atTime(driver.samples, cursor, data.fresh_us);
    return { driver, sample, value: sample?.[metric], selected: driver.number === selected };
  });
  return rows.sort((a, b) => (a.sample?.[3] ?? 99) - (b.sample?.[3] ?? 99) || a.driver.number - b.driver.number);
}

export function windowAt(coverage, minutes, anchor) {
  const { first_us: first, last_us: last } = coverage;
  const span = minutes ? Math.min(last - first, minutes * 60 * second) : last - first;
  const start = Math.max(first, Math.min(last - span, anchor - span / 2));
  return [start, start + Math.max(1, span)];
}

export function qualifies(sample, threshold) {
  return typeof sample?.[2] === "number" && sample[2] <= threshold;
}

// One SVG path per driver. Tiny horizontal strokes keep isolated samples visible.
export function trace(samples, metric, start, end, fresh, x, y, threshold) {
  let line = "", highlights = "", laps = "", previous = null;
  for (const sample of samples) {
    const t = sample[0], value = sample[metric];
    if (t < start || t > end) continue;
    const px = x(t).toFixed(2);
    if (typeof value === "number") {
      const move = previous == null || t <= previous || t - previous > fresh;
      line += (move ? "M" : "L") + px + "," + y(value).toFixed(2) + (move ? "h0.01" : "");
      previous = t;
    } else {
      previous = null;
      if (value != null) laps += "M" + px + ",305v6";
    }
    if (qualifies(sample, threshold)) highlights += "M" + px + ",322v5";
  }
  return { line, highlights, laps };
}

export function gapMessage(data, error) {
  if (error?.status === 404) return "Race Gaps is unavailable on this server.";
  if (data?.availability === "unsupported") return "Measured gaps are available for races only. Select Race to explore them.";
  if (data?.availability === "empty") return "OpenF1 returned no interval observations for this race.";
  if (data?.availability === "unavailable") return "Measured gaps are unavailable for this race.";
  return "Race timing could not be retrieved. Try again shortly.";
}
