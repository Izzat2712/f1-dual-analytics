import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { createQueryClient, queries } from "../src/shared/queries.js";
import {
  AXES, chartRows, compareStints, coverageMessage, exclusionLabels, freshnessLabel,
  interruptionLabelsFor, selectionKey, strategyDrivers, trendSegment, visibleStints,
} from "../src/features/tyre-strategy/tyrePerformanceDisplay.js";
import { tyreSessionKey } from "../src/features/tyre-strategy/tyreStrategyDisplay.js";

const context = { season: 2025, roundNo: 2, session: "race" };
const query = (tab = "performance", policy, conditions, session = "race") =>
  queries.tyrePerformance(2025, 2, session, tab, policy, conditions);
const outerStint = { start_lap: 2, end_lap: 10, stint_index: 1, compound: "MEDIUM", laps_count: 9 };
const legacy = { source: "openf1", drivers: [{ driver: "Lewis Hamilton", stints: [outerStint] }] };
const data = { ...legacy, performance: { policy: "timing_only", availability: { pace: true }, drivers: [] } };

function lap(n, values = {}) {
  return { lap: n, stint_lap: n - 1, tyre_age_laps: n - 2, lap_time_s: 90,
    compound: "MEDIUM", conditions: "dry", included: true, ...values };
}

test("only Performance activates the cancellable request, with Timing Only by default", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(data));
  const client = createQueryClient();
  t.after(() => client.clear());
  const observer = new QueryObserver(client, query("strategy"));
  t.after(observer.subscribe(() => {}));
  assert.equal(query("strategy").subscribed, false);
  assert.equal(fetch.mock.callCount(), 0);

  observer.setOptions(query());
  await client.fetchQuery(query());
  assert.equal(fetch.mock.callCount(), 1);
  const [url, options] = fetch.mock.calls[0].arguments;
  assert.match(url, /tyre-strategy\/2\?season=2025&session=race&performance=true&policy=timing_only$/);
  assert.ok(options.signal instanceof AbortSignal);
  await client.fetchQuery(query("performance", "timing_only", "wet"));
  assert.equal(fetch.mock.callCount(), 1);
  await client.fetchQuery(query("performance", "clean_stint", "wet", "sprint"));
  assert.match(fetch.mock.calls[1].arguments[0], /session=sprint&performance=true&policy=clean_stint&conditions=wet$/);
  await client.fetchQuery(queries.tyres(2025, 2, "race", true));
  assert.match(fetch.mock.calls[2].arguments[0], /tyre-strategy\/2\?season=2025&session=race$/);
});

test("a new historical revision invalidates the matching strategy without refetching it", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ ...data, historical_revision: "new" }));
  const client = createQueryClient();
  t.after(() => client.clear());
  const strategy = queries.tyres(2025, 2, "race", true);
  const sprint = queries.tyres(2025, 2, "sprint", true);
  for (const option of [strategy, sprint]) client.setQueryData(option.queryKey, { ...legacy, historical_revision: "old" });
  await client.fetchQuery(query());
  assert.equal(client.getQueryState(strategy.queryKey).isInvalidated, true);
  assert.equal(client.getQueryState(sprint.queryKey).isInvalidated, false);
  assert.equal(fetch.mock.callCount(), 1);
});

test("legacy and insufficient Clean Stint coverage retain strategy with 15-second freshness", () => {
  const strict = { ...data, performance: { policy: "clean_stint", availability: { pace: false } } };
  assert.match(coverageMessage(legacy), /unavailable on this backend/);
  assert.match(coverageMessage(strict), /insufficient verified evidence/);
  assert.equal(strategyDrivers(strict)[0].stints[0].compound, "MEDIUM");
  assert.match(coverageMessage({ ...strict, performance: { ...strict.performance, condition_selection_required: true } }), /Select dry or wet/);
  const client = createQueryClient();
  const staleTime = client.getDefaultOptions().queries.staleTime;
  const year = new Date().getUTCFullYear();
  const stale = (value, season) => staleTime({ queryKey: ["tyre-performance", season], state: { data: value } });
  assert.equal(stale(legacy, year - 1), 15_000);
  assert.equal(stale(strict, year), 15_000);
  assert.equal(stale(data, year), 60_000);
  assert.equal(stale(data, year - 1), 300_000);
  client.clear();
});

test("compound filters and selection use driver and bounds, even with duplicate stint indices", () => {
  const unknown = { ...outerStint, start_lap: 11, end_lap: 14, compound: "UNKNOWN" };
  const stint = { ...outerStint, start_age_laps: 0, fresh: true };
  const missing = { ...unknown, start_age_laps: null, fresh: null, observed_stint: false };
  const payload = {
    ...legacy, drivers: [{ ...legacy.drivers[0], stints: [outerStint, unknown] }],
    performance: { drivers: [{ driver: "Lewis Hamilton", stints: [stint, missing], pit_in_laps: [10] }] },
  };
  const drivers = strategyDrivers(payload);
  const selected = visibleStints(drivers, "", "", selectionKey("Lewis Hamilton", unknown)).selected;
  assert.equal(selected.stint.analysis.start_age_laps, null);
  assert.equal(freshnessLabel(selected.stint.analysis.fresh), "Freshness unknown");
  const medium = visibleStints(drivers, "Lewis Hamilton", "MEDIUM", selected.key).selected;
  assert.equal(medium.stint.analysis.start_age_laps, 0);
  assert.equal(freshnessLabel(medium.stint.analysis.fresh), "Fresh");
  assert.deepEqual(drivers[0].pit_in_laps, [10]);
  assert.equal(visibleStints(drivers, "", "WET").selected, undefined);

  const key = tyreSessionKey(context);
  assert.notEqual(tyreSessionKey({ ...context, season: 2026 }), key);
  assert.notEqual(tyreSessionKey({ ...context, roundNo: 3 }), key);
  assert.notEqual(tyreSessionKey({ ...context, session: "sprint" }), key);
  assert.equal(tyreSessionKey({ ...context, driver: "Lewis Hamilton", compound: "MEDIUM" }), key);
});

test("progression retains lap spacing and missing times, and fits stay within support including zero slopes", () => {
  const laps = [lap(2), lap(4), lap(5, { lap_time_s: null, included: false }), lap(6, { tyre_age_laps: null })];
  assert.deepEqual(chartRows(laps, "lap").map(row => [row.x, row.eligible]), [[2, 90], [3, null], [4, 90], [5, null], [6, 90]]);
  assert.deepEqual(chartRows(laps, "tyre_age_laps").map(row => row.x), [0, 1, 2, 3]);
  assert.equal(AXES.tyre_age_laps, "Tyre age at lap start");
  assert.equal(AXES.stint_lap, "Stint-relative lap");

  const sample = { laps: [lap(2), lap(4), lap(5), lap(6), lap(7)], trend: {
    axis: "tyre_age_laps", samples: 5, range: [0, 5], slope_s_per_lap: 0.5, first_fitted_s: 90,
  } };
  assert.deepEqual(trendSegment(sample, "lap", 0, 6), [{ x: 2, y: 90 }, { x: 6, y: 92 }]);
  assert.equal(trendSegment(sample, "lap", 9, 12), null);
  assert.equal(trendSegment({ ...sample, trend: null }, "lap", 2, 7), null);
  assert.deepEqual(trendSegment({ ...sample, trend: { ...sample.trend, slope_s_per_lap: 0 } }, "stint_lap", 3, 9),
    [{ x: 3, y: 90 }, { x: 6, y: 90 }]);
  assert.equal(trendSegment({ ...sample, laps }, "lap", 2, 7), null);
});

test("pairing requires same compound, compatible known conditions and unique mutually eligible observations", () => {
  const a = { ...outerStint, observed_stint: true, laps: [lap(2), lap(4), lap(5, { included: false })] };
  const b = { ...a, laps: [lap(3, { tyre_age_laps: 0, stint_lap: 1, lap_time_s: 91 }), lap(4), lap(5)] };
  assert.deepEqual([compareStints(a, b, "lap").matched, compareStints(a, b, "lap").median], [1, 0]);
  assert.deepEqual([compareStints(a, b, "tyre_age_laps").matched, compareStints(a, b, "stint_lap").median], [2, -0.5]);
  assert.equal(compareStints(a, { ...b, compound: "HARD" }, "lap").median, null);
  assert.equal(compareStints(a, { ...b, laps: [lap(4, { conditions: null })] }, "lap").matched, 0);
  assert.equal(compareStints(a, b, "lap", "wet").matched, 0);
  assert.equal(compareStints(a, { ...b, laps: [lap(12)] }, "lap").median, null);
});

test("concurrent matches use one-to-one timestamp overlap and interruptions use associated IDs", () => {
  const stamp = minute => `2025-03-23T08:${String(minute).padStart(2, "0")}:00Z`;
  const timed = (n, start, end) => lap(n, { start_utc: stamp(start), end_utc: stamp(end) });
  const a = { ...outerStint, observed_stint: true, laps: [timed(2, 4, 7)] };
  const b = { ...a, laps: [timed(3, 5, 7), timed(4, 7, 9)] };
  assert.equal(compareStints(a, b, "concurrent").matched, 1);
  assert.equal(compareStints(a, b, "lap").matched, 0);
  assert.equal(compareStints(a, { ...b, laps: [...b.laps, timed(5, 6, 8)] }, "concurrent").median, null);
  const intervals = [{ start_event_id: "sc", kind: "safety_car" }, { start_event_id: "red", kind: "red_flag" }];
  assert.deepEqual(interruptionLabelsFor(["sc", "missing"], intervals), ["Safety Car"]);
  assert.deepEqual(interruptionLabelsFor(undefined, intervals), []);
  assert.deepEqual(exclusionLabels({ reasons: ["safety_car", "unknown_conditions"] }), ["Safety Car", "Required evidence unavailable"]);
});
