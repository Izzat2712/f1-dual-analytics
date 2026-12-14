import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { createQueryClient, queries } from "../src/shared/queries.js";
import {
  compareStops, defaultPitMetric, filterStops, laneBreakdown, leaderboard, measured,
  pitSeconds, pitStopsError, selectedStop, timelineLaps,
} from "../src/features/tyre-strategy/pitStopsDisplay.js";

const sessionData = { source: "openf1" };
const timing = (seconds, rank, digits = 1) => ({ seconds, rank, digits });
const stops = [
  { ...sessionData, id: "a", driver: "Norris", team: "McLaren", lap: 7, stationary: timing(2.2, 1), lane: timing(24.001, 2, 3), remaining_lane_s: 21.801 },
  { ...sessionData, id: "b", driver: "Piastri", team: "McLaren", lap: 7, stationary: timing(2.2, 1), lane: timing(23.125, 1, 3) },
  { ...sessionData, id: "c", driver: "Hamilton", team: "Ferrari", lap: 19, stationary: null, lane: timing(31.321, 3, 3) },
  { ...sessionData, id: "d", driver: "Hamilton", team: "Ferrari", lap: null, stationary: null, lane: null },
];
const data = {
  ...sessionData, stops, availability: { stationary: true, lane: true },
  drivers: [
    { driver: "Norris", team: "McLaren", stationary: { median_s: 2.2, median_rank: 1, digits: 1, fastest_stop_id: "a" } },
    { driver: "Piastri", team: "McLaren", stationary: { median_s: 2.2, median_rank: 1, digits: 1, fastest_stop_id: "b" } },
    { driver: "Hamilton", team: "Ferrari", stationary: { median_s: null, median_rank: null } },
  ],
  constructors: [
    { team: "McLaren", lane: { median_s: 23.563, median_rank: 1, digits: 3, fastest_stop_id: "b" } },
    { team: "Ferrari", lane: { median_s: 31.321, median_rank: 2, digits: 3, fastest_stop_id: "c" } },
  ],
};

test("Pit Stops query runs only when activated and reuses session data on tab return", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(data));
  const client = createQueryClient();
  const options = active => queries.pitStops(2025, 2, "sprint", active);
  t.after(() => client.clear());
  const observer = new QueryObserver(client, options(false));
  t.after(observer.subscribe(() => {}));
  assert.equal(options(false).subscribed, false);
  assert.equal(fetch.mock.callCount(), 0);
  observer.setOptions(options(true));
  assert.deepEqual(await client.fetchQuery(options(true)), data);
  observer.setOptions(options(false));
  observer.setOptions(options(true));
  assert.equal(fetch.mock.callCount(), 1);
  const [url, request] = fetch.mock.calls[0].arguments;
  assert.match(url, /pit-stops\/2\?season=2025&session=sprint$/);
  assert.ok(request.signal instanceof AbortSignal);
});

test("leaderboard switches metrics, preserves session ties and sorts missing timing last", () => {
  const rows = (metric, sort = "fastest") => leaderboard(data, stops, metric, "stops", sort);
  assert.deepEqual(rows("stationary").map(r => r.rank ?? null), [1, 1, null, null]);
  assert.deepEqual(rows("lane").map(r => r.stopId), ["b", "a", "c", "d"]);
  assert.deepEqual(rows("lane", "slowest").map(r => r.stopId), ["c", "a", "b", "d"]);
  assert.deepEqual(rows("lane", "lap").map(r => r.stopId), ["a", "b", "c", "d"]);
  assert.equal(defaultPitMetric({ stationary: false, lane: true }), "lane");
  assert.deepEqual(rows("stationary").slice(2).map(r => measured(r.row.stationary)), ["—", "—"]);
  assert.equal(measured(stops[0].stationary), "2.2 s");
  assert.equal(pitSeconds(0, 1, true), "0.0 s");
});

test("driver, constructor and timeline selections resolve the same recorded stop", () => {
  const mclaren = filterStops(stops, "", "McLaren");
  const constructor = leaderboard(data, mclaren, "lane", "constructors", "median")[0];
  assert.equal(selectedStop(mclaren, constructor.stopId, "lane"), stops[1]);
  const norris = filterStops(stops, "Norris", "");
  const driver = leaderboard(data, norris, "stationary", "drivers", "median")[0];
  assert.equal(selectedStop(norris, driver.stopId, "stationary"), stops[0]);
  const lapGroups = timelineLaps([stops[2], stops[1], stops[0], stops[3]]);
  assert.deepEqual(lapGroups.map(([lap, visits]) => [lap, visits.length]), [[7, 2], [19, 1]]);
  assert.equal(selectedStop(stops, lapGroups[1][1][0].id, "stationary"), stops[2]);
  assert.equal(selectedStop(stops, null, "lane"), stops[1]);
});

test("comparison and lane breakdown require compatible observations and preserve zero", () => {
  assert.deepEqual(compareStops(stops[0], stops[1], "stationary"), { seconds: 0, digits: 1 });
  assert.equal(compareStops(stops[0], stops[2], "stationary"), null);
  assert.equal(compareStops(stops[0], { ...stops[1], source: "jolpica" }, "lane"), null);
  assert.equal(laneBreakdown(stops[0]).remainder, "21.8 s");
  assert.equal(laneBreakdown({ ...stops[0], lane: timing(1, 1) }), null);
  assert.equal(laneBreakdown({ ...stops[0], lane: timing(2.2, 1), remaining_lane_s: 0 }).remainder, "0.0 s");
});

test("an older backend 404 stays local to Pit Stops and missing results are briefly fresh", async t => {
  t.mock.method(globalThis, "fetch", async url => url.includes("pit-stops/")
    ? Response.json({ detail: "Not Found" }, { status: 404 })
    : Response.json({ source: "openf1", drivers: [{ stints: [{}] }] }));
  const client = createQueryClient();
  t.after(() => client.clear());
  const pit = queries.pitStops(2025, 1, "race", true);
  const strategy = queries.tyres(2025, 1, "race", true);
  await assert.rejects(client.fetchQuery(pit), error => error.status === 404 && /unavailable on this server/.test(pitStopsError(error)));
  assert.equal((await client.fetchQuery(strategy)).source, "openf1");
  const stale = client.getDefaultOptions().queries.staleTime;
  assert.equal(stale({ queryKey: pit.queryKey, state: { data: { source: "unavailable", stops: [] } } }), 15_000);
  assert.equal(stale({ queryKey: pit.queryKey, state: { data: { ...data, availability: { stationary: false, lane: true } } } }), 300_000);
});
