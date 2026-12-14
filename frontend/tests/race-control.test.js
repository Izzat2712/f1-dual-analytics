import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { createQueryClient, queries } from "../src/shared/queries.js";
import {
  countText, filterEvents, orderEvents, prepareTimeline, raceControlError, raceControlSessionKey, selectedEvent,
} from "../src/features/positions/raceControlDisplay.js";

const start = "2025-03-16T04:15:00+00:00";
const end = "2025-03-16T04:20:00+00:00";
const events = [
  { id: "yellow", category: "yellow_flag", lap: 4, timestamp: start, driver_number: null },
  { id: "sc", category: "safety_car_deployed", lap: 4, timestamp: start, driver_number: null },
  { id: "blue", category: "blue_flag", lap: 12, timestamp: end, driver_number: 44 },
  { id: "penalty", category: "penalty", lap: null, timestamp: end, driver_number: 44 },
  { id: "other", category: "future_category", lap: null, timestamp: null, driver_number: null },
];
const fixture = { source: "openf1", availability: "available", events };

test("Race Control activates only on its tab and caches by exact session", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(fixture));
  const client = createQueryClient();
  t.after(() => client.clear());
  const query = (active, session = "race") => queries.raceControl(2025, 2, session, active);
  const observer = new QueryObserver(client, query(false));
  t.after(observer.subscribe(() => {}));
  assert.equal(query(false).subscribed, false);
  assert.equal(queries.raceControl(2025, 2, null, true).enabled, false);
  assert.equal(fetch.mock.callCount(), 0);
  observer.setOptions(query(true));
  await client.fetchQuery(query(true));
  assert.match(fetch.mock.calls[0].arguments[0], /race-control\/2\?season=2025&session=race$/);
  assert.ok(fetch.mock.calls[0].arguments[1].signal instanceof AbortSignal);
  observer.setOptions(query(false));
  observer.setOptions(query(true));
  await client.fetchQuery(query(true));
  assert.equal(fetch.mock.callCount(), 1);
  await client.fetchQuery(query(true, "sprint"));
  assert.match(fetch.mock.calls[1].arguments[0], /race-control\/2\?season=2025&session=sprint$/);
});

test("filters and shared selection include timestamp-only events and unknown categories", () => {
  assert.deepEqual(filterEvents(events, "flags", "").map(event => event.id), ["yellow", "blue"]);
  assert.deepEqual(filterEvents(events, "all", "44").map(event => event.id), ["blue", "penalty"]);
  assert.equal(selectedEvent(filterEvents(events, "penalties", "44"), "penalty"), events[3]);
  assert.equal(selectedEvent(filterEvents(events, "flags", "44"), "penalty"), null);
  assert.equal(selectedEvent(filterEvents(events, "other", ""), "other"), events[4]);
  assert.equal(orderEvents(events, false), events);
  assert.deepEqual(orderEvents(events, true).map(event => event.id), ["penalty", "blue", "sc", "yellow", "other"]);
});

test("timeline keeps recorded lap distances, stacked notifications and only supported spans", () => {
  const complete = { start_lap: 4, end_lap: 12, start_timestamp: start, end_timestamp: end };
  const incomplete = { start_lap: 4, end_lap: null, start_timestamp: start, end_timestamp: null };
  const timestampOnly = { ...complete, end_lap: null };
  const intervals = [complete, incomplete, timestampOnly];
  const view = prepareTimeline(events, intervals, events);
  assert.equal(view.lastLap, 12);
  assert.deepEqual(view.markers, [[4, [events[0], events[1]]], [12, [events[2]]]]);
  assert.deepEqual(view.spans, [complete]);
  assert.deepEqual(prepareTimeline(events, intervals, [events[3]]), { lastLap: 12, markers: [], spans: [complete] });
  assert.equal(prepareTimeline(events.slice(3), [], events.slice(3)).lastLap, 0);
});

test("session context resets the keyed panel and unavailable counts differ from zero", () => {
  const context = { season: 2025, roundNo: 2, session: "race" };
  const key = raceControlSessionKey(context);
  assert.notEqual(raceControlSessionKey({ ...context, session: "sprint" }), key);
  assert.notEqual(raceControlSessionKey({ ...context, season: 2026 }), key);
  assert.notEqual(raceControlSessionKey({ ...context, roundNo: 3 }), key);
  assert.equal(raceControlSessionKey({ ...context, driver: "44" }), key);
  assert.equal(countText(null), "—");
  assert.equal(countText(0), "0");
  const client = createQueryClient();
  const staleTime = client.getDefaultOptions().queries.staleTime;
  const queryKey = ["race-control", new Date().getUTCFullYear() - 1, 2, "race"];
  assert.equal(staleTime({ queryKey, state: { data: { source: "unavailable", availability: "retrieval_failed" } } }), 15_000);
  assert.equal(staleTime({ queryKey, state: { data: { source: "openf1", availability: "empty" } } }), 300_000);
});

test("an older backend 404 stays local to Race Control", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async url => url.includes("/race-control/")
    ? Response.json({ detail: "Not Found" }, { status: 404 })
    : Response.json({ source: "openf1", laps: [{ lap: 1 }] }));
  const client = createQueryClient();
  t.after(() => client.clear());
  await assert.rejects(client.fetchQuery(queries.raceControl(2025, 1, "race", true)), error =>
    error.status === 404 && /unavailable on this backend/.test(raceControlError(error)));
  const positions = await client.fetchQuery(queries.positions(2025, 1, "race", true));
  assert.deepEqual(positions.laps, [{ lap: 1 }]);
  assert.equal(fetch.mock.callCount(), 2);
});
