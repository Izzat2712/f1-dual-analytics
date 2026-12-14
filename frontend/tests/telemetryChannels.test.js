import assert from "node:assert/strict";
import test from "node:test";
import { queries } from "../src/shared/queries.js";
import {
  channelPlan, channelsForSeason, compatibleCoverage, elapsedMarker, eventName, eventPoint, formatValue,
  gearLabel, linkedDistance,
} from "../src/features/telemetry/channelDisplay.js";

const a = { driver: "Lewis Hamilton", lap: "fastest" };
const b = { driver: "Oscar Piastri", lap: "4" };
const options = (selection, active = true) => queries.telemetryChannels(2025, 2, "sprint", selection, active);
const lap = { session_key: 8001, driver_number: 44, selected_lap: 2, pit_status: "unverified" };

test("channels subscribe only for the visible view and each ready selection", () => {
  assert.equal(options(null).enabled, false);
  assert.equal(options(a, false).subscribed, false);
  assert.deepEqual(channelPlan({ a, b }, false, () => assert.fail()).options, []);
  assert.deepEqual(channelPlan({ b }, true, options).indexes, { b: 0 });
  assert.deepEqual(channelPlan({ a, b }, true, options).indexes, { a: 0, b: 1 });
  const same = channelPlan({ a, b: { ...a } }, true, options);
  assert.deepEqual(same.indexes, { a: 0, b: 0 });
  assert.equal(same.options.length, 1);
  assert.deepEqual(options(a).queryKey, ["trace", 2025, 2, "sprint", a.driver, "fastest", "channels"]);
  assert.notDeepEqual(options(a).queryKey, queries.trace(2025, 2, "sprint", a.driver).queryKey);
  assert.equal(options(a).staleTime({ state: { data: { available: true } } }), 300_000);
  assert.equal(options(a).staleTime({ state: { data: { available: false } } }), 15_000);
});

test("channel request forwards cancellation and handles older servers locally", async t => {
  const { signal } = new AbortController();
  let payload = { representation: "channels", available: true, channels: { brake: { valid_s: 0 } } };
  let status = 200;
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(init.signal, signal);
    const endpoint = new URL(url);
    assert.equal(endpoint.pathname, "/api/engineering/telemetry/2/trace");
    assert.deepEqual(Object.fromEntries(endpoint.searchParams), {
      season: "2025", driver: a.driver, lap: a.lap, representation: "channels", session: "sprint",
    });
    return new Response(JSON.stringify(payload), { status });
  });
  const query = () => options(a).queryFn({ signal });
  assert.deepEqual(await query(), payload);
  payload = { representation: "analytical", samples: [] };
  assert.equal((await query()).reason, "channels_unavailable");
  status = 422;
  assert.equal((await query()).reason, "channels_unavailable");
  status = 503;
  await assert.rejects(query, error => error.status === 503);
});

test("native display keeps zero, nulls, partial intervals and observed gear jumps distinct", () => {
  assert.equal(formatValue(0, "%"), "0%");
  assert.equal(formatValue(null, "s"), "Unavailable");
  const start = { elapsed_s: 0, estimated_distance_m: 0 };
  assert.equal(eventPoint({ start }), start);
  assert.equal(eventName({ start, complete: false }, "brake"), "Partial brake application");
  assert.equal(eventName({ start, complete: true }, "drs"), "Complete DRS activation");
  assert.equal(gearLabel(0), "Neutral");
  assert.equal(eventName({ from: 0, to: 3, kind: "upshift" }, "gear"), "Upshift · Neutral → Gear 3 · multi-gear jump");
  assert.equal(eventName({ from: 3, to: 2, kind: "downshift" }, "gear"), "Downshift · Gear 3 → Gear 2");
});

test("whole-lap coverage comparisons require shared session and complete channel scope", () => {
  const data = { season: 2025, round: 2, session: "sprint", lap, channels: { brake: { complete: true } } };
  assert.equal(compatibleCoverage(data, data, "brake"), true);
  assert.equal(compatibleCoverage(data, { ...data, channels: { brake: { complete: false } } }, "brake"), false);
  assert.equal(compatibleCoverage(data, { ...data, lap: { ...lap, pit_status: "excursion" } }, "brake"), false);
  assert.equal(compatibleCoverage(data, { ...data, session: "race" }, "brake"), false);
  assert.equal(compatibleCoverage(data, { ...data, lap: { ...lap, session_key: 8010 } }, "brake"), false);
});

test("event linking checks identity, active range and supported comparison rows", () => {
  const plot = { rows: [
    { distance: 0, a_elapsed_s: 0, a_gear: 0 },
    { distance: 2, a_elapsed_s: .1, a_gear: 1 },
    { distance: 4, a_elapsed_s: .2, a_gear: null },
    { distance: 6, a_elapsed_s: .5, a_gear: 4 },
  ] };
  const link = (metres, bounds, profile = lap) =>
    linkedDistance(plot, bounds, profile, lap, "a", "gear", { estimated_distance_m: metres });
  assert.equal(link(0), 0);
  assert.equal(link(2.00000000001), 2);
  assert.equal(link(0, [1, 3]), null);
  assert.equal(link(7), null);
  assert.equal(link(3), null);
  assert.equal(link(null), null);
  assert.equal(link(2, undefined, { ...lap, selected_lap: 3 }), null);
});

test("elapsed fallback marks continuous support and hides DRS from 2026", () => {
  const points = [{ x: 0, value: 0 }, { x: .2, value: 1 }, { x: .6, value: null }, { x: 1, value: 5 }];
  assert.equal(elapsedMarker(points, 0), 0);
  assert.equal(elapsedMarker(points, .1), .1);
  assert.equal(elapsedMarker(points, .8), null);
  assert.equal(elapsedMarker(points, 1.1), null);
  assert.ok(channelsForSeason(2025).includes("drs"));
  assert.ok(!channelsForSeason(2026).includes("drs"));
})
