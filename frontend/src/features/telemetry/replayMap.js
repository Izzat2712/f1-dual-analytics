import { carInterval, hasPosition, spatialInterval } from "./replayDisplay.js";

export const modes = { speed: "Speed", throttle: "Throttle", brake: "Brake", neutral: "Neutral" };
export const palettes = {
  speed: ["#6578ff", "#419ef8", "#40dcec", "#55e597", "#c7ec63", "#ffcf52", "#ff8b4a", "#ff555f"],
  throttle: ["#8c76ed", "#728df2", "#51b7f9", "#46cfd0", "#49e5a0", "#a1f45e"],
  brake: ["#a6c7e2", "#ff414c"],
  neutral: ["#d5e1ee"],
};
export const missing = "#78849a";

export function projectXY(bounds, width, height, pad = 44) {
  const { min_x, min_y, max_x, max_y } = bounds;
  const dx = max_x - min_x, dy = max_y - min_y;
  const scale = Math.min(dx ? Math.max(1, width - 2 * pad) / dx : Infinity,
    dy ? Math.max(1, height - 2 * pad) / dy : Infinity);
  const unit = Number.isFinite(scale) ? scale : 1;
  return p => ({
    x: width / 2 + (p.x - min_x - dx / 2) * unit,
    y: height / 2 - (p.y - min_y - dy / 2) * unit,
  });
}

export function prepareTrack(model, project) {
  return model.rows.map((row, i, rows) => hasPosition(row.position) ? {
    ...project(row.position), time: row.elapsed_s,
    joined: i > 0 && spatialInterval(rows[i - 1], row, model.spatialGap),
  } : null);
}

export function segmentColor(a, b, mode, gap) {
  const palette = palettes[mode];
  if (mode === "neutral") return palette[0];
  if (!carInterval(a, b, gap) || !Number.isFinite(a[mode]) || !Number.isFinite(b[mode])) return missing;
  if (mode === "brake") return palette[Number(a.brake === 100)];
  const value = (a[mode] + b[mode]) / 2;
  const fraction = value / (mode === "speed" ? 320 : 100);
  return palette[Math.min(palette.length - 1, Math.floor(fraction * palette.length))];
}

// One SVG path per colour. Isolated fixes use a round zero-length stroke.
export function trackPaths(model, points, mode) {
  const paths = new Map();
  const xy = p => `${p.x.toFixed(2)} ${p.y.toFixed(2)}`;
  points.forEach((p, i) => {
    if (!p || (!p.joined && points[i + 1]?.joined)) return;
    const j = p.joined ? i - 1 : i;
    const color = segmentColor(model.rows[j], model.rows[i], mode, model.carGap);
    paths.set(color, (paths.get(color) ?? "") + `M${xy(points[j])}L${xy(p)}`);
  });
  return paths;
}

// Evaluate hits on deliberate picks only. Each local minimum is a possible
// passage through this area. Distinct visits must remain separate choices.
export function mapChoices(points, target, radius) {
  const hits = [];
  points.forEach((p, i) => {
    if (!p || (!p.joined && points[i + 1]?.joined)) return;
    const a = p.joined ? points[i - 1] : p;
    const dx = p.x - a.x, dy = p.y - a.y;
    const length2 = dx * dx + dy * dy;
    const f = length2 ? Math.min(1, Math.max(0,
      ((target.x - a.x) * dx + (target.y - a.y) * dy) / length2)) : .5;
    const distance = Math.hypot(a.x + dx * f - target.x, a.y + dy * f - target.y);
    if (distance <= radius) hits.push({ a, p, distance, f });
  });
  const times = new Set();
  hits.forEach(({ a, p, distance, f }, i) => {
    const prev = hits[i - 1], next = hits[i + 1];
    if (prev?.p === a && prev.distance < distance && f === 0) return;
    if (next?.a === p && next.distance < distance && f === 1) return;
    if (f <= .5) times.add(a.time);
    if (f >= .5) times.add(p.time);
  });
  return [...times].sort((a, b) => a - b);
}
