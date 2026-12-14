import assert from "node:assert/strict";
import test from "node:test";
import { QueryClient, QueryObserver } from "@tanstack/react-query";
import { createQueryClient, queries } from "../src/shared/queries.js";
import {
  cachedContext, candidates, comparable, distribution, loadSample, sampleRows, summarize,
} from "../src/features/telemetry/driverProfile.js";

const scope = [2025, 2, "sprint"];
const selection = { driver: "A", lap: 2 };
const entry = { driver: "A", laps: [1, 5, 3, 2, 4, 6, 7] };
const context = () => ({});
const base = { season: 2025, round: 2, session: "sprint", source: "openf1" };
const lap = { driver: "A", driver_number: 1, selected_lap: 2, session_key: 81, recorded_lap_s: 90,
  eligibility: { timing_only: true, representative: false } };
const brake = (valid_s, seconds, application) => ({ available: true, complete: true, valid_s,
  exposure: [{ state: "on", seconds }], counts: { application }, events: [{}] });
const trace = { ...base, lap, representation: "channels", window_s: 90, channels: { brake: brake(10, 5, 2) } };
const load = data => loadSample({ fetchQuery: async () => data }, scope, selection);

test("only exact selected identity and supported timing enter a sample", async () => {
  assert.ok(await load(trace));
  for (const patch of [{ round: 3 }, { season: 2026 }, { session: "race" }, { representation: "legacy" }, { window_s: null }])
    assert.equal(await load({ ...trace, ...patch }), null);
  for (const patch of [{ driver: "B" }, { selected_lap: 3 }, { session_key: null }, { driver_number: null },
    { eligibility: null }, { eligibility: { timing_only: false } }, { pit_status: "excursion" },
    { recorded_lap_s: 0 }, { coverage: { timing_conflict: true } }])
    assert.equal(await load({ ...trace, lap: { ...lap, ...patch } }), null);
});

test("manual chronological candidates respect pending, duplicates, failed slots and five per driver", () => {
  const used = [2, 3, 4, 5, 6].map(lap => ({ driver: "A", lap, data: null }));
  assert.deepEqual(candidates(entry, used, context), []);
  assert.deepEqual(candidates(entry, [{ pending: true, driver: "B" }], context), []);
  assert.deepEqual(candidates(entry, used.slice(0, 1), context), [3, 4, 5, 6, 7]);
  assert.equal(candidates({ ...entry, driver: "B" }, used, context).length, 6);
});

test("cached exact timing and tyre evidence veto known exclusions and preserve zero age", () => {
  const client = new QueryClient();
  client.setQueryData(queries.tyrePerformance(...scope, null).queryKey, { ...base, performance: { drivers: [
    { driver: "A", pit_out_laps: [4], stints: [{ start_lap: 2, end_lap: 6, compound: "HARD", stint: 1,
      laps: [{ lap: 2, tyre_age_laps: 0 }] }] },
  ] } });
  const key = queries.racePace(...scope, false).queryKey;
  const pace = { ...base, drivers: [{ driver: "A", laps: [{ lap: 6, included: false }] }] };
  client.setQueryData(key, pace);
  const lookup = cachedContext(client, scope, "A");
  assert.deepEqual(lookup(2), { excluded: false, compound: "HARD", age: 0, stint: 1 });
  assert.deepEqual(candidates(entry, [], lookup), [2, 5, 7]);
  client.setQueryData(key, { ...pace, session: "race" });
  assert.equal(cachedContext(client, scope, "A")(6).excluded, false);
  client.clear();
});

test("partial profile excludes changed provider identities independently", () => {
  const items = [{}, { session_key: 88 }, { driver_number: 3 }].map((patch, i) => ({
    driver: "A", lap: i + 2, data: { ...trace, lap: { ...lap, selected_lap: i + 2, ...patch } },
  }));
  items.push({ driver: "A", lap: 7, pending: true });
  const rows = sampleRows(items, "A", context);
  assert.deepEqual(rows.map(row => !!row.data), [true, false, false, false]);
  assert.equal(rows[3].pending, true);
});

test("duration weighting, zero counts and independent channel support", () => {
  const rows = [trace, { channels: { brake: brake(40, 0, 0) } }, { channels: {} }];
  const result = summarize(rows, "brake");
  assert.deepEqual([result.valid, result.n, result.pct("on"), result.count], [50, 2, 10, 2]);
  assert.equal(summarize(rows.slice(1), "brake").count, 0);
  assert.equal(summarize(rows, "gear"), null);
  assert.equal(summarize([{ channels: { brake: brake(0, 0, 0) } }], "brake"), null);
  assert.equal(summarize([{ channels: { brake: brake(5, null, 1) } }], "brake"), null);
  const gear = { ...brake(6, 0, 0), exposure: [{ state: 0, seconds: 3 }], counts: { upshift: 2, downshift: 1 } };
  const gears = summarize([{ channels: { gear } }], "gear");
  assert.deepEqual([gears.pct(0), gears.pct(8), gears.count], [50, 0, 3]);
});

test("five valid timings required for linear IQR", () => {
  assert.equal(distribution([null]), null);
  assert.equal(distribution([90, 93, 92, null, 91]).iqr, null);
  assert.deepEqual(distribution([93, 90, 91, 96, 92]), { n: 5, median: 92, min: 90, max: 96, iqr: 2 });
});

test("comparison requires matching definitions, exact session and complete scopes", () => {
  const a = { ...trace, thresholds_pct: { off_max: 2, apply_min: 5, full_min: 98 },
    channels: { throttle: { ...brake(90, 10, 1) } } };
  const b = { ...a, lap: { ...lap, driver: "B", driver_number: 2 } };
  assert.ok(comparable([a], [b], "throttle"));
  assert.ok(!comparable([a, trace], [b], "throttle"));
  assert.ok(!comparable([a], [{ ...b, lap: { ...b.lap, session_key: 1 } }], "throttle"));
  const weather = conditions => ({ ...a, lap: { ...lap, eligibility: { conditions } } });
  assert.ok(!comparable([weather("dry")], [weather("wet")], "throttle"));
  const changed = { ...b, thresholds_pct: { ...a.thresholds_pct, off_max: 3 } };
  assert.ok(!comparable([a], [changed], "throttle"));
  assert.equal(summarize([a, changed], "throttle"), null);
});

test("inspection stays local and explicit load reuses fresh channels without event copies", async () => {
  const client = new QueryClient();
  const key = queries.telemetryChannels(...scope, selection, true).queryKey;
  client.setQueryData(key, trace);
  let calls = 0;
  const fetch = client.fetchQuery.bind(client);
  client.fetchQuery = options => {
    calls++;
    assert.deepEqual(options.queryKey, key);
    assert.equal(options.retry, false);
    return fetch({ ...options, queryFn: () => assert.fail("fresh cache should satisfy load") });
  };
  candidates(entry, [], cachedContext(client, scope, "A"));
  assert.equal(calls, 0);
  const row = await loadSample(client, scope, selection);
  assert.equal(row.channels.brake.events, undefined);
  for (const key of ["brake", "throttle", "gear", "drs"]) summarize([row], key);
  assert.equal(calls, 1);
  client.clear();
});

test("inactive channel event windows are collected after five minutes while profile summaries survive", async t => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const client = createQueryClient();
  t.after(() => client.clear());
  const options = queries.telemetryChannels(...scope, selection, true);
  await client.fetchQuery({ ...options, queryFn: async () => ({ ...trace, available: true }) });
  const summary = await loadSample(client, scope, selection);
  const unsubscribe = new QueryObserver(client, { ...options,
    queryFn: () => assert.fail("the fresh channel query should be reused") }).subscribe(() => {});
  t.mock.timers.tick(300_000);
  assert.ok(client.getQueryData(options.queryKey).channels.brake.events);
  unsubscribe();
  t.mock.timers.tick(299_999);
  assert.ok(client.getQueryData(options.queryKey));
  t.mock.timers.tick(1);
  assert.equal(client.getQueryData(options.queryKey), undefined);
  assert.equal(summary.lap.selected_lap, 2);
  assert.equal(summarize([summary], "brake").valid, 10);
});
