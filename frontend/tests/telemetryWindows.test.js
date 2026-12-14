import test from "node:test";
import assert from "node:assert/strict";
import { exposureRows, sectorCard, sectorEvents, sectorMarker } from "../src/features/telemetry/sectorDisplay.js";
import { linkedDistance } from "../src/features/telemetry/channelDisplay.js";
import { prepareReplay, eventCursor } from "../src/features/telemetry/replayDisplay.js";

const point = { elapsed_s: 4, utc: "2025-01-01T12:00:04Z", estimated_distance_m: 40 };
const lap = { selected_lap: 2, driver_number: 44, session_key: 88 };
function data(splits, identity = lap) {
  return { season: 2025, round: 2, session: "race", lap: identity,
    sector_timing: { sectors: splits.map(duration_s => ({ duration_s })) } };
}

test("selecting S1, S2 or S3 gives recorded B minus A including a tie", () => {
  const a = data([21, 31, 29]), b = data([20, 31, 29.5], { ...lap, driver_number: 16, selected_lap: 8 });
  assert.deepEqual(sectorCard(a, b, 0), { a: 21, b: 20, delta: -1, faster: "b" });
  assert.deepEqual(sectorCard(a, b, 1), { a: 31, b: 31, delta: 0, faster: null });
  assert.equal(sectorCard(a, b, 2).faster, "a");
});

test("missing splits and mismatched sessions keep independent observations", () => {
  const a = data([20, null, 29]), b = data([20, 31, 27]);
  assert.equal(sectorCard(a, b, 1).delta, null);
  assert.equal(sectorCard(a, b, 2).delta, -2);
  assert.equal(sectorCard(a, undefined, 0).delta, null);
  assert.equal(sectorCard(a, data([20], { ...lap, session_key: 89 }), 0).delta, null);
});

test("elapsed-only sector finds overlapping partial braking and local shifts without pairing", () => {
  const sector = { start: { elapsed_s: 2 }, end: { elapsed_s: 4 } };
  const partial = { id: "brake", complete: false, start: { elapsed_s: 1 }, end: { elapsed_s: 3 } };
  const lane = { channels: { brake: { events: [partial] }, throttle: { events: [point] },
    gear: { events: [{ id: "shift", elapsed_s: 2 }] } } };
  assert.deepEqual(sectorEvents(lane, sector).map(e => e.event.id), ["brake", "shift"]);
  assert.equal(sectorEvents(lane, sector)[0].event.complete, false);
  assert.deepEqual(sectorEvents(lane, {}), []);
  assert.equal(linkedDistance(null, null, lap, lap, "a", "speed", sector.start), null);
});

test("sector cursor needs distance support inside the current chart range", () => {
  const plot = { rows: [30, 40, 50].map(distance => ({ distance, a_elapsed_s: distance / 10, a_speed: 36 })) };
  const link = (p, range) => linkedDistance(plot, range, lap, lap, "a", "speed", p);
  assert.equal(link(point), 40);
  assert.equal(link({ ...point, estimated_distance_m: null }), null);
  assert.equal(link({ ...point, estimated_distance_m: 45 }, [0, 1]), null);
});

test("replay jump requires matching timed split, lap and supported native position", () => {
  const marker = { ...point, source: "timing_derived", after_sector: 1, position: { status: "interpolated", x: 0, y: 1 } };
  const trace = { lap, available: true, sectors: [marker], bounds: {}, samples: [point],
    coordinates: { frame: "openf1_native_xyz" } };
  const split = sectorMarker(trace, lap, point);
  const model = prepareReplay(trace, 2025);
  assert.equal(eventCursor(model.events, split.elapsed_s).active.id, "sector/1");
  assert.equal(sectorMarker(undefined, lap, point), null);
  assert.equal(sectorMarker(trace, { ...lap, selected_lap: 3 }, point), null);
  assert.equal(sectorMarker(trace, lap, { ...point, utc: "different" }), null);
  marker.position = { status: "unavailable" };
  assert.equal(sectorMarker(trace, lap, point), null);
});

test("channel exposure preserves covered zero and withholds unsupported values", () => {
  assert.deepEqual(exposureRows("brake", { off: .5 }), [{ state: "on", seconds: 0, total: .5, pct: 0 }]);
  assert.deepEqual(exposureRows("gear", null), []);
  assert.equal(exposureRows("throttle", { partial: .25, full: .75 })[0].pct, 75);
  assert.equal(exposureRows("gear", { 0: .1 })[0].state, "0");
});
