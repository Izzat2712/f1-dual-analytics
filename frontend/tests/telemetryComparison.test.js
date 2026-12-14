import assert from "node:assert/strict";
import test from "node:test";
import { readSelection, validateTelemetry, writeSelection } from "../src/app/selection.js";
import {
  nearestIndex, prepareComparison, quickerSide, rangeWithBoundary, reading, signedSeconds, traceFallback, visibleChannels,
} from "../src/features/telemetry/comparisonDisplay.js";
import { queries } from "../src/shared/queries.js";

const a = { driver: "Lewis Hamilton", lap: "fastest" };
const b = { driver: "Oscar Piastri", lap: "4" };
const fixture = {
  available: true, coordinate: "estimated_distance_m", units: { estimated_distance_m: "m" },
  overlap: { start_m: 2, end_m: 8, points: 3, delta_points: 2 },
  aligned: {
    estimated_distance_m: [2, 3, 8], delta_s: [0, null, -.4],
    a: { elapsed_s: [.2, null, .8], speed: [0, null, 36], brake: [0, null, 100], gear: [0, null, 3],
      drs_raw: [8, null, 12], drs_state: ["closed", "unknown", "open"] },
    b: { elapsed_s: [.2, .3, .4], speed: [36, 40, 72] },
  },
  recorded_delta_s: .1,
};

test("ordered comparison query gates on both ready sides and forwards signal", async t => {
  const controller = new AbortController();
  const options = queries.telemetryComparison(2025, 2, "sprint", a, b, true);
  assert.deepEqual(options.queryKey, ["telemetry-compare", 2025, 2, "sprint", a.driver, a.lap, b.driver, b.lap]);
  assert.notDeepEqual(queries.telemetryComparison(2025, 2, "sprint", b, a, true).queryKey, options.queryKey);
  assert.equal(options.enabled, true);
  assert.equal(options.subscribed, true);
  assert.equal(queries.telemetryComparison(2025, 2, "sprint", a, b, false).subscribed, false);
  assert.equal(queries.telemetryComparison(2025, 2, "sprint", a, null, true).enabled, false);
  t.mock.method(globalThis, "fetch", async (url, { signal }) => {
    const request = new URL(url);
    assert.equal(request.pathname, "/api/engineering/telemetry/2/compare");
    assert.deepEqual(Object.fromEntries(request.searchParams), {
      season: "2025", session: "sprint", driver_a: a.driver, lap_a: a.lap, driver_b: b.driver, lap_b: b.lap,
    });
    assert.equal(signal, controller.signal);
    return Response.json(fixture);
  });
  assert.deepEqual(await options.queryFn({ signal: controller.signal }), fixture);
  assert.equal(options.staleTime({ state: { data: fixture } }), 300_000);
});

test("column preparation retains native spacing, nulls and zeros", () => {
  const plot = prepareComparison(fixture, 2025);
  assert.deepEqual(plot.rows.map(row => row.distance), [2, 3, 8]);
  assert.deepEqual(plot.rows.map(row => row.a_speed), [0, null, 36]);
  assert.deepEqual(plot.rows.map(row => row.a_elapsed_s), [.2, null, .8]);
  assert.deepEqual(plot.rows.map(row => row.delta_s), [0, null, -.4]);
  assert.equal(signedSeconds(fixture.recorded_delta_s), "+0.100 s");
  assert.equal(signedSeconds(plot.rows[2].delta_s), "−0.400 s");
  assert.equal(quickerSide(fixture.recorded_delta_s), "a");
  assert.equal(quickerSide(plot.rows[2].delta_s), "b");
  assert.equal(signedSeconds(plot.rows[0].delta_s), "0.000 s");
  assert.equal(signedSeconds(plot.rows[1].delta_s), "—");
});

test("discrete channels retain states, eligibility and the 2026 exclusion", () => {
  const { rows, channels } = prepareComparison(fixture, 2025);
  assert.deepEqual(channels.filter(channel => channel.step).map(channel => channel.key), ["brake", "gear", "drs"]);
  assert.deepEqual(rows.map(row => row.a_gear), [0, null, 3]);
  assert.deepEqual(rows.map(row => reading("brake", row.a_brake)), ["Released", "—", "Applied"]);
  assert.deepEqual(rows.map(row => reading("drs", row.a_drs, row.a_drsEligible)), ["Closed (eligible)", "—", "Open"]);
  assert.equal(prepareComparison(fixture, 2026).channels.some(({ key }) => key === "drs"), false);
});

test("cursor and range stay on supported coordinates and visibility is local", () => {
  const { rows, channels } = prepareComparison(fixture, 2025);
  assert.equal(nearestIndex(rows, 3, 0, 2), 1);
  assert.equal(nearestIndex(rows, 7, 0, 2), 2);
  assert.equal(nearestIndex(rows, 2.2, 1, 2), 1);
  assert.equal(nearestIndex(rows, null, 0, 2), null);
  assert.deepEqual(rangeWithBoundary([0, 2], "start", 2), [1, 2]);
  assert.deepEqual(rangeWithBoundary([1, 2], "end", 0), [1, 2]);
  assert.equal(visibleChannels(channels, ["speed"]).some(channel => channel.key === "speed"), false);
});

test("only one lap or a settled unavailable comparison uses individual traces", () => {
  const plot = prepareComparison(fixture, 2025);
  assert.deepEqual(traceFallback(a, b, true, plot), []);
  assert.deepEqual(traceFallback(a, b, false, null), []);
  assert.deepEqual(traceFallback(null, b, false, null), [["b", b]]);
  assert.deepEqual(traceFallback(a, b, true, null), [["a", a], ["b", b]]);
  assert.equal(prepareComparison({ available: false, reason: "pit_excursion" }), null);
  assert.equal(prepareComparison({ ...fixture, coordinate: "sample_progress_pct" }), null);
});

test("comparison 404 recovers locally and uses unavailable freshness", async t => {
  t.mock.method(globalThis, "fetch", async () => Response.json({ detail: "Not Found" }, { status: 404 }));
  const options = queries.telemetryComparison(2025, 2, "sprint", a, b, true);
  const data = await options.queryFn({ signal: new AbortController().signal });
  assert.deepEqual(data, { available: false, reason: "comparison_not_found" });
  assert.equal(options.staleTime({ state: { data } }), 15_000);
});

test("legacy and ordered pair URL selections survive the pending catalog and recover invalid laps", () => {
  const search = new URLSearchParams({ season: "2025", round: "2", speedDriver: a.driver, speedLap: "2",
    compareADriver: a.driver, compareBDriver: b.driver, compareBLap: b.lap });
  const selection = readSelection(search);
  assert.deepEqual(selection.telemetry, { speed: { ...a, lap: "2" }, compareA: a, compareB: b });
  const pending = validateTelemetry(selection.telemetry, { source: "unavailable" });
  assert.deepEqual(pending, { selections: selection.telemetry, ready: {} });
  assert.deepEqual(readSelection(writeSelection(search, selection)).telemetry, selection.telemetry);
  const ready = validateTelemetry(selection.telemetry, { drivers: [{ driver: a.driver, laps: [2] }, { driver: b.driver, laps: [3] }] }).ready;
  assert.equal(ready.speed.lap, "2");
  assert.equal(ready.compareB.lap, "fastest");
});
