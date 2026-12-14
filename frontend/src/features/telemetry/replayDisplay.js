import { CHANNELS, DISTANCE, reading } from "./comparisonDisplay.js";
import { timeIndex } from "./playbackClock.js";
import { channelsForSeason, eventName } from "./channelDisplay.js";

export const eventTypes = {
  brake: ["Brake", "#ff6969"], throttle: ["Throttle", "#54e6ac"], gear: ["Gear", "#ffc65c"],
  drs: ["DRS", "#cba4ff"], sector: ["Sector time", "#f3f6ff"],
};

export function replayMessage(data) {
  if (data?.reason === "spatial_disabled") return "Circuit Replay is disabled on this server.";
  if (data?.reason === "spatial_unavailable") return "This server does not support Circuit Replay.";
  if (!data?.available || !data.bounds || !data.samples?.length) return "Recorded locations unavailable for this lap.";
  return null;
}

export function hasPosition(p) {
  return (p?.status === "native" || p?.status === "interpolated") && Number.isFinite(p.x) && Number.isFinite(p.y);
}

function replayEvents(trace, season) {
  const result = [];
  for (const key of channelsForSeason(season)) {
    for (const event of trace.events?.[key] ?? []) {
      if (!event.start) {
        result.push({ ...event, key, label: eventName(event, key) });
        continue;
      }
      // A partial interval may have only one genuine transition, or none.
      for (const edge of ["start", "end"]) {
        if (event[edge + "_reason"] !== "transition") continue;
        const on = edge === "start";
        const label = key === "brake" ? (on ? "Brake applied" : "Brake released") : (on ? "DRS opened" : "DRS closed");
        result.push({ ...event[edge], id: event.id + "/" + edge, key, label });
      }
    }
  }
  for (const split of trace.sectors ?? []) {
    result.push({ ...split, key: "sector", id: "sector/" + split.after_sector,
      label: `End of S${split.after_sector} · timing estimate` });
  }
  return result.sort((a, b) => a.elapsed_s - b.elapsed_s);
}

export function prepareReplay(trace, season) {
  const rows = trace.samples;
  const events = replayEvents(trace, season);
  const eligible = new Set();
  if (season < 2026) {
    // The spatial stream reports activation. Only an explicit code 8 proves eligibility.
    for (const event of trace.events?.drs ?? []) {
      if (event.end_reason === "transition" && event.end_raw === 8) eligible.add(event.end.elapsed_s);
    }
  }
  const channels = CHANNELS.filter(({ key }) => key !== "delta_s" && (key !== "drs" || season < 2026))
    .map(channel => ({ ...channel, step: trace.provenance?.stepped?.includes(channel.key) ?? channel.step }));
  const start = Math.min(rows[0].elapsed_s, events[0]?.elapsed_s ?? Infinity);
  const end = Math.max(rows.at(-1).elapsed_s, events.at(-1)?.elapsed_s ?? -Infinity);
  return {
    rows, events, eligible, channels, start, end,
    carGap: trace.coordinates.car_gap_s, spatialGap: trace.coordinates.spatial_gap_s,
    hasSpeed: rows.some(row => Number.isFinite(row.speed)),
    hasDistance: rows.some(row => Number.isFinite(row[DISTANCE])),
  };
}

export function eventCursor(events, time, selected) {
  let index = timeIndex(events, time);
  if (selected?.elapsed_s === time) {
    // Several controls can change at one timestamp.
    for (let i = index; events[i]?.elapsed_s === time; i++) {
      if (events[i].id === selected.id) {
        index = i;
        break;
      }
    }
  }
  const active = events[index]?.elapsed_s === time ? events[index] : null;
  return { active, previous: events[index - 1], next: events[index + (active ? 1 : 0)] };
}

export function carInterval(a, b, gap) {
  return a.car_status !== "unavailable" && b.car_status !== "unavailable"
    && b.elapsed_s - a.elapsed_s <= gap + 1e-9;
}

export function spatialInterval(a, b, gap) {
  return b.break_before === false && hasPosition(a.position) && hasPosition(b.position)
    && b.elapsed_s - a.elapsed_s <= gap + 1e-9;
}

const tween = (a, b, f) => Number.isFinite(a) && Number.isFinite(b) ? a + (b - a) * f : null;

// Animate only adjacent rows of the server's synchronized timeline.
// Never search past a missing reading or construct a new distance from speed.
export function inspectTime(model, time) {
  const { rows, channels, spatialGap, carGap } = model;
  const index = timeIndex(rows, time);
  const a = rows[index - 1], b = rows[index];
  if (b?.elapsed_s === time) return b;
  const frame = { elapsed_s: time, position: null, car_status: "unavailable" };
  if (!a || !b) return frame;
  const f = (time - a.elapsed_s) / (b.elapsed_s - a.elapsed_s);
  if (spatialInterval(a, b, spatialGap)) {
    frame.position = { status: "interpolated" };
    for (const axis of ["x", "y", "z"]) frame.position[axis] = tween(a.position[axis], b.position[axis], f);
  }
  if (carInterval(a, b, carGap)) {
    frame.car_status = "interpolated";
    for (const { key, step } of channels) {
      frame[key] = step ? (Number.isFinite(b[key]) ? a[key] : null) : tween(a[key], b[key], f);
    }
    frame[DISTANCE] = tween(a[DISTANCE], b[DISTANCE], f);
  }
  return frame;
}

export function hudValue(model, frame, key) {
  if (frame.car_status === "unavailable") return "—";
  const eligible = frame.drs_raw === 8 || model.eligible.has(frame.elapsed_s);
  return reading(key, frame[key], eligible);
}

export const percentage = (model, time) => 100 * (time - model.start) / (model.end - model.start || 1);

export function chartPath(model, { key, step, domain }) {
  const { rows, carGap } = model;
  const max = domain?.[1] ?? rows.reduce((peak, row) => Math.max(peak, row[key] ?? 0), 0);
  let path = "", previous = null;
  for (const row of rows) {
    const value = row[key];
    if (!Number.isFinite(value) || row.car_status === "unavailable") {
      previous = null;
      continue;
    }
    const x = (percentage(model, row.elapsed_s) * 10).toFixed(2);
    const y = (96 - 92 * value / (max || 1)).toFixed(2);
    if (!previous || !carInterval(previous, row, carGap)) path += `M${x} ${y}h0`;
    else path += step ? `H${x}V${y}` : `L${x} ${y}`;
    previous = row;
  }
  return { path, max };
}
