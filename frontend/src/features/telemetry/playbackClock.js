// All commands share a monotonic millisecond clock. No dependence on sampling cadence.
export function playbackClock(start, end) {
  return { start, end, time: start, rate: 1, playing: false, stamp: 0 };
}

export function advanceClock(clock, { type, now, value }) {
  const { start, end, stamp } = clock;
  let { playing, rate, time } = clock;
  if (playing) {
    time = Math.min(end, time + Math.max(0, now - stamp) * rate / 1000);
    if (time >= end) playing = false;
  }
  switch (type) {
    case "play":
      if (time >= end) time = start;
      playing = end > start;
      break;
    case "pause":
      playing = false;
      break;
    case "restart":
      time = start;
      break;
    case "seek":
      time = Math.min(end, Math.max(start, value));
      playing = false;
      break;
    case "rate":
      rate = value;
      break;
  }
  return { start, end, time, rate, playing, stamp: now };
}

export function timeIndex(rows, time) {
  // First row at or after time. This works for events as well as samples.
  let low = 0, high = rows.length;
  while (low < high) {
    const mid = (low + high) >>> 1;
    if (rows[mid].elapsed_s < time) low = mid + 1;
    else high = mid;
  }
  return low;
}

export function stepTime(rows, time, direction) {
  const index = timeIndex(rows, time);
  const next = direction < 0 ? index - 1 : index + Number(rows[index]?.elapsed_s === time);
  return rows[next]?.elapsed_s ?? null;
}
