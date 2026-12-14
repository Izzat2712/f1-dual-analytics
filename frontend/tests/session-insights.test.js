
import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { createQueryClient, queries } from "../src/shared/queries.js";
import { formatSeconds } from "../src/features/race-pace/racePaceDisplay.js";
import {
  hasInsights, idealComparison, insightsError, rankedInsights, sectorProgression, selectedRow, speedPoint,
} from "../src/features/race-pace/sessionInsightsDisplay.js";

const speed = { max_kmh: 326, median_kmh: 315, lap: 5, rank: 1, count: 4, gap_kmh: 0, driver: "A" };
const emptySector = { best_s: null, median_s: null, lap: null, rank: null, count: 0, gap_s: null };
const best = { best_s: 29, median_s: 30, lap: 4, rank: 1, count: 2, gap_s: 0 };
const ideal = { ideal_s: 87, sector_laps: [4, 2, 4], actual_s: 90, actual_lap: 2,
  comparable_ideal_s: 90, comparable_sector_laps: [2, 2, 2], complete_count: 1,
  difference_s: 0, limitation: null };
const drivers = [
  { driver: "A", team: "Red", sectors: [best, emptySector, emptySector], ideal, speeds: { st: speed },
    laps: [{ lap: 2, sectors_s: [31, null, null] }, { lap: 4, sectors_s: [29, null, null] },
      { lap: 5, sectors_s: [null, null, null] }] },
  { driver: "B", team: "Blue", sectors: [best, emptySector, emptySector], speeds: { st: { ...speed, driver: "B" } },
    laps: [{ lap: 4, sectors_s: [29, null, null] }] },
  { driver: "C", team: "Red", sectors: [emptySector, emptySector, emptySector], laps: [] },
];
const constructors = [{ team: "Red", speeds: { st: speed } }];
const availability = { sectors: true, ideal: false, speeds: { st: true, i1: false, i2: false } };
const fixture = { source: "openf1", speed_scope: "all_recorded", drivers, constructors, availability };

test("one cancellable query serves all Insights views and uses session and policy parameters", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async url => {
    const { searchParams } = new URL(url);
    return Response.json({ ...fixture, policy: searchParams.get("policy") });
  });
  const client = createQueryClient();
  t.after(() => client.clear());
  const options = (tab, session = "race") => queries.sessionInsights(2025, 2, session, tab);
  assert.equal(options("pace").subscribed, false);
  assert.equal(queries.sessionInsights(2025, null, "race", "sectors").enabled, false);
  const observer = new QueryObserver(client, options("pace"));
  t.after(observer.subscribe(() => {}));
  assert.equal(fetch.mock.callCount(), 0);
  observer.setOptions(options("sectors"));
  await client.fetchQuery(options("sectors"));
  assert.match(fetch.mock.calls[0].arguments[0], /session-insights\/2\?season=2025&session=race&policy=timing_only$/);
  assert.ok(fetch.mock.calls[0].arguments[1].signal instanceof AbortSignal);
  for (const tab of ["ideal", "speeds", "sectors"]) {
    assert.deepEqual(options(tab).queryKey, ["session-insights", 2025, 2, "race", "timing_only", ""]);
    observer.setOptions(options(tab));
    await client.fetchQuery(options(tab));
  }
  assert.equal(fetch.mock.callCount(), 1);
  const strict = queries.sessionInsights(2025, 2, "sprint", "speeds", "representative", "wet");
  const result = await client.fetchQuery(strict);
  assert.match(fetch.mock.calls[1].arguments[0], /session=sprint&policy=representative&conditions=wet$/);
  assert.equal(result.speed_scope, "all_recorded");
  assert.deepEqual(result.drivers[0].speeds.st, speed);
  assert.equal(queries.sessionInsights(2025, 2, "race", "ideal", "recorded", "wet").queryKey.at(-1), "");
});

test("independent availability drives freshness and historical revision invalidation", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async () =>
    Response.json({ ...fixture, source: "fastf1", historical_revision: "v2" }));
  const client = createQueryClient();
  t.after(() => client.clear());
  const freshness = client.getDefaultOptions().queries.staleTime;
  const year = new Date().getUTCFullYear();
  const prior = queries.sessionInsights(year - 1, 1, "race", "ideal");
  const pace = queries.racePace(year - 1, 1, "race", true);
  client.setQueryData(pace.queryKey, { source: "fastf1", historical_revision: "v1", quality: { included: 6 } });
  await client.fetchQuery(prior);
  assert.equal(client.getQueryState(pace.queryKey).isInvalidated, true);
  assert.equal(freshness(client.getQueryCache().find(prior)), 300_000);
  const timingUnavailable = { ...availability, sectors: false };
  const currentFreshness = availability => freshness({
    queryKey: ["session-insights", year], state: { data: { availability } },
  });
  assert.equal(currentFreshness(timingUnavailable), 60_000);
  assert.equal(currentFreshness({ ...timingUnavailable, speeds: {} }), 15_000);
  assert.equal(hasInsights({ availability: { ideal: true } }), true);
  assert.equal(hasInsights({ availability: { sectors: true } }), true);
  assert.equal(fetch.mock.callCount(), 1);
});

test("older backend 404 remains local to Insights", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async url =>
    url.includes("/session-insights/") ? Response.json({ detail: "Not Found" }, { status: 404 }) :
      Response.json({ source: "openf1", quality: { included: 3 } }));
  const client = createQueryClient();
  t.after(() => client.clear());
  await assert.rejects(client.fetchQuery(queries.sessionInsights(2025, 1, "race", "speeds")), error =>
    error.status === 404 && /unavailable on this backend/.test(insightsError(error)));
  assert.equal((await client.fetchQuery(queries.racePace(2025, 1, "race", true))).quality.included, 3);
  assert.equal(fetch.mock.callCount(), 2);
});

test("sector ranks and gaps stay as supplied and chart series preserve actual lap gaps", () => {
  const ranking = rankedInsights(drivers, row => row.sectors[0]);
  assert.deepEqual(ranking.map(row => row.sectors[0].rank), [1, 1, null]);
  assert.deepEqual(ranking.map(row => row.sectors[0].gap_s), [0, 0, null]);
  assert.equal(formatSeconds(0), "0.000 s");
  assert.notEqual(formatSeconds(null), formatSeconds(0));
  assert.deepEqual(rankedInsights(drivers, row => row.sectors[0], "Red").map(row => row.driver), ["A", "C"]);
  assert.deepEqual(sectorProgression(ranking.slice(0, 2), 0), [
    { lap: 2, values: [31, null] }, { lap: 3, values: [null, null] },
    { lap: 4, values: [29, 29] }, { lap: 5, values: [null, null] },
  ]);
});

test("complete-lap comparisons preserve compatible fields and withheld differences", () => {
  assert.deepEqual(idealComparison(ideal), {
    actual: 90, actualLap: 2, ideal: 90, sectorLaps: [2, 2, 2], difference: 0, count: 1, limitation: null,
  });
  const contradictory = idealComparison({ ...ideal, actual_s: 89, difference_s: null, limitation: "Lap and sector times disagree." });
  assert.equal(contradictory.difference, null);
  assert.equal(contradictory.limitation, "Lap and sector times disagree.");
  assert.equal(idealComparison({ ...ideal, actual_s: null, difference_s: null }).actual, null);
});

test("measurement point and driver or constructor selection work from the response", () => {
  assert.equal(speedPoint({ st: false, i1: true }, undefined), "i1");
  assert.equal(speedPoint(availability.speeds, "i2"), "i2");
  assert.equal(selectedRow(drivers, "B").driver, "B");
  assert.equal(selectedRow(constructors, "Red", "team").speeds.st.driver, "A");
  assert.equal(selectedRow(drivers.filter(row => row.team === "Red"), "B").driver, "A");
});
