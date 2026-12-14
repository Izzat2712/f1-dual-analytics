export const FILTERS = {
  all: "All events",
  flags: "Flags",
  safety: "Safety car / VSC",
  penalties: "Penalties",
  investigations: "Investigations",
  session: "Session events",
  other: "Other",
};

const types = {
  green_flag: ["Green flag", "G", "green", "flags"],
  yellow_flag: ["Yellow flag", "Y", "yellow", "flags"],
  double_yellow_flag: ["Double yellow flag", "YY", "yellow", "flags"],
  red_flag: ["Red flag", "R", "red", "flags"],
  blue_flag: ["Blue flag", "B", "blue", "flags"],
  chequered_flag: ["Chequered flag", "🏁", "chequered", "flags"],
  flag: ["Flag", "⚑", "neutral", "flags"],
  safety_car: ["Safety car notice", "SC", "safety", "safety"],
  safety_car_deployed: ["Safety car deployed", "SC", "safety", "safety"],
  safety_car_ended: ["Safety car ended", "SC", "safety", "safety"],
  virtual_safety_car: ["Virtual safety car notice", "VSC", "virtual", "safety"],
  virtual_safety_car_deployed: ["Virtual safety car deployed", "VSC", "virtual", "safety"],
  virtual_safety_car_ended: ["Virtual safety car ended", "VSC", "virtual", "safety"],
  session_start: ["Session started", "▶", "neutral", "session"],
  session_suspended: ["Session suspended", "Ⅱ", "red", "session"],
  session_resumed: ["Session resumed", "▶", "neutral", "session"],
  session_finished: ["Session finished", "🏁", "chequered", "session"],
  session_aborted: ["Session aborted", "■", "red", "session"],
  session_status: ["Session status", "◷", "neutral", "session"],
  investigation: ["Investigation notice", "?", "blue", "investigations"],
  penalty: ["Penalty", "P", "penalty", "penalties"],
  other: ["Other message", "•", "neutral", "other"],
};

export const SUMMARY = [
  ["safety_car_deployments", "Safety car deployment notices", "safety_car"],
  ["virtual_safety_car_deployments", "VSC deployment notices", "virtual_safety_car"],
  ["yellow_notifications", "Yellow flag notifications", "yellow_flag"],
  ["red_notifications", "Red flag notifications", "red_flag"],
  ["penalty_notifications", "Penalty notifications", "penalty"],
  ["session_status_notifications", "Session status notifications", "session_status"],
];

export function eventType(category) {
  return Object.hasOwn(types, category) ? types[category] : types.other;
}

export function raceControlSessionKey({ season, roundNo, session }) {
  return `${season}-${roundNo}-${session}`;
}

export function filterEvents(events, group, driver) {
  return events.filter(event => (group === "all" || eventType(event.category)[3] === group)
    && (driver === "" || String(event.driver_number) === driver));
}

export function selectedEvent(events, id) {
  return events.find(event => event.id === id) ?? null;
}

export function orderEvents(events, newestFirst) {
  if (!newestFirst) return events;
  const dated = events.filter(event => event.timestamp);
  return [...dated.reverse(), ...events.filter(event => !event.timestamp)];
}

export function countText(count) {
  return count == null ? "—" : String(count);
}

function isLap(lap) {
  return Number.isInteger(lap) && lap > 0;
}

export function prepareTimeline(events, intervals, visibleEvents) {
  let lastLap = 0;
  for (const event of events) {
    if (isLap(event.lap)) lastLap = Math.max(lastLap, event.lap);
  }
  const markers = new Map();
  for (const event of visibleEvents) {
    if (!isLap(event.lap)) continue;
    if (!markers.has(event.lap)) markers.set(event.lap, []);
    markers.get(event.lap).push(event);
  }
  const spans = intervals.filter(interval => interval.start_timestamp && interval.end_timestamp
    && isLap(interval.start_lap) && isLap(interval.end_lap)
    && interval.end_lap >= interval.start_lap && interval.end_lap <= lastLap);
  return { lastLap, markers: [...markers].sort(([a], [b]) => a - b), spans };
}

export function raceControlError(error) {
  return error?.status === 404
    ? "Race Control is unavailable on this backend."
    : "Race control data could not be retrieved. Try again.";
}
