import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { createQueryClient, queries } from "../src/shared/queries.js";
import { readSelection, validateTelemetry } from "../src/app/selection.js";
import { linkedDistance } from "../src/features/telemetry/channelDisplay.js";
import { advanceClock, playbackClock, stepTime } from "../src/features/telemetry/playbackClock.js";
import {
  chartPath, eventCursor, hasPosition, hudValue, inspectTime, prepareReplay, replayMessage,
} from "../src/features/telemetry/replayDisplay.js";
import { mapChoices, missing, palettes, prepareTrack, projectXY, segmentColor, trackPaths } from "../src/features/telemetry/replayMap.js";

const driver = "Test Driver";
const options = (selection, active = true) => queries.telemetrySpatial(2025, 2, "sprint", selection, active);
const lap = { driver, lap: "3" };
const position = (x, y, z = null) => ({ status: "native", x, y, z });
const absent = { status: "unavailable", x: null, y: null, z: null };
const row = (elapsed_s, position, extra) => ({
  elapsed_s, position, break_before: false, car_status: "native", speed: 0, brake: 0,
  throttle: 0, rpm: null, gear: 0, drs: 0, estimated_distance_m: null, ...extra,
});
const trace = {
  representation: "spatial", available: true, lap: { driver, selected_lap: 3 },
  bounds: { min_x: -10, min_y: 0, max_x: 10, max_y: 5 },
  coordinates: { frame: "openf1_native_xyz", car_gap_s: .6, spatial_gap_s: .6 },
  provenance: { stepped: ["brake", "gear", "drs"], position: "openf1_location" },
  samples: [
    row(.1, position(-10, 0, 0), { break_before: true }),
    row(.5, position(0, 0, 2), { speed: 80, throttle: 100, gear: 2, brake: 100, rpm: 9000, drs: 1 }),
    row(.6, absent, { break_before: true, brake: 100 }),
    row(.8, position(0, 5), { break_before: true, speed: null }),
    row(1.1, position(10, 5), { car_status: "interpolated" }),
    row(2, position(10, 1), { break_before: true }),
  ],
};
const model = prepareReplay(trace, 2025);

test("spatial query activates for a ready URL selection and isolates each representation", async t => {
  const { telemetry } = readSelection("?season=2025&round=2&compareBDriver=Test+Driver&compareBLap=3");
  const pending = validateTelemetry(telemetry, { drivers: [{ driver, laps: [] }] });
  assert.deepEqual(pending.selections.compareB, lap);
  assert.equal(options(pending.ready.compareB).enabled, false);
  const ready = validateTelemetry(telemetry, { drivers: [{ driver, laps: [3] }] }).ready.compareB;
  assert.equal(options(ready, false).subscribed, false);
  const config = options(ready);
  assert.equal(config.enabled, true);
  assert.deepEqual(config.queryKey, ["trace", 2025, 2, "sprint", driver, "3", "spatial"]);
  assert.equal(config.staleTime({ state: { data: trace } }), 300000);
  assert.equal(config.staleTime({ state: { data: { available: false } } }), 15000);
  const { signal } = new AbortController();
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(init.signal, signal);
    const request = new URL(url);
    assert.equal(request.pathname, "/api/engineering/telemetry/2/trace");
    assert.deepEqual(Object.fromEntries(request.searchParams), { driver, lap: "3", season: "2025",
      session: "sprint", representation: "spatial" });
    return Response.json(trace);
  });
  assert.deepEqual(await config.queryFn({ signal }), trace);
});

test("spatial observers deduplicate, cancel and ignore stale lap responses", async t => {
  const pending = [];
  const client = createQueryClient();
  t.after(() => client.clear());
  t.mock.method(globalThis, "fetch", (url, { signal }) => new Promise(resolve => pending.push({ resolve, signal })));
  const observer = new QueryObserver(client, options(lap));
  const unsubscribe = observer.subscribe(() => {});
  t.after(unsubscribe);
  const second = new QueryObserver(client, options(lap));
  const stop = second.subscribe(() => {});
  assert.equal(pending.length, 1);
  stop();
  observer.setOptions(options({ driver, lap: "4" }));
  assert.equal(pending[0].signal.aborted, true);
  assert.equal(observer.getCurrentResult().data, undefined);
  pending[1].resolve(Response.json({ ...trace, lap: { driver, selected_lap: 4 } }));
  await observer.refetch();
  pending[0].resolve(Response.json(trace));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(observer.getCurrentResult().data.lap.selected_lap, 4);
});

test("explicitly disabled and older servers stay local without automatic retries", async t => {
  const config = options(lap);
  assert.equal(config.retry, false);
  assert.equal(config.refetchOnReconnect, false);
  let payload = { representation: "spatial", available: false, reason: "spatial_disabled" };
  let status = 200;
  t.mock.method(globalThis, "fetch", async () => Response.json(payload, { status }));
  const load = () => config.queryFn({ signal: new AbortController().signal });
  assert.match(replayMessage(await load()), /disabled/);
  payload = { samples: [{ distance_pct: 0 }] };
  for (status of [200, 404, 422]) assert.match(replayMessage(await load()), /does not support/);
  status = 503;
  await assert.rejects(load, { status: 503 });
  assert.equal(fetch.mock.callCount(), 5);
  assert.equal(replayMessage(trace), null);
});

test("clock advances in real seconds through rate changes and pauses without advancing by sample count", () => {
  let clock = playbackClock(.1, 10);
  const send = (type, now, value) => { clock = advanceClock(clock, { type, now, value }); };
  assert.equal(clock.playing, false);
  send("play", 1000);
  send("tick", 1100);
  assert.equal(clock.time, .2);
  send("rate", 1200, 5);
  send("tick", 1420);
  assert.ok(Math.abs(clock.time - 1.4) < 1e-9);
  send("pause", 1440);
  send("tick", 5000);
  assert.ok(Math.abs(clock.time - 1.5) < 1e-9);
  send("rate", 5001, .5);
  send("play", 6000);
  send("tick", 6500);
  assert.ok(Math.abs(clock.time - 1.75) < 1e-9);
});

test("seek clamps, endpoint stops, restart and a new lap restore the applicable start", () => {
  let clock = playbackClock(.1, 2);
  const send = (type, now, value) => { clock = advanceClock(clock, { type, now, value }); };
  send("play", 0);
  send("seek", 50, -3);
  assert.equal(clock.playing, false);
  assert.equal(clock.time, .1);
  send("seek", 55, 1.95);
  send("play", 60);
  send("tick", 600);
  assert.equal(clock.time, 2);
  assert.equal(clock.playing, false);
  send("play", 650);
  assert.equal(clock.time, .1);
  send("restart", 900);
  assert.equal(clock.time, .1);
  assert.equal(playbackClock(.3, 1).time, .3);
  assert.equal(advanceClock(playbackClock(1, 1), { type: "play", now: 0 }).playing, false);
});

test("observation navigation respects irregular timestamps and original elapsed origin", () => {
  assert.equal(model.start, .1);
  assert.equal(stepTime(model.rows, .2, 1), .5);
  assert.equal(stepTime(model.rows, .5, 1), .6);
  assert.equal(stepTime(model.rows, .5, -1), .1);
  assert.equal(stepTime(model.rows, .1, -1), null);
  assert.equal(stepTime(model.rows, 2, 1), null);
});

test("native fit preserves proportions, zero axes, and isolated fixes", () => {
  const fit = projectXY(trace.bounds, 300, 200, 50);
  assert.deepEqual(fit(position(-10, 0)), { x: 50, y: 125 });
  assert.deepEqual(fit(position(10, 5)), { x: 250, y: 75 });
  const flat = projectXY({ min_x: 0, max_x: 0, min_y: 1, max_y: 4 }, 300, 200, 10);
  assert.deepEqual(flat(position(0, 4)), { x: 150, y: 10 });
  const single = projectXY({ min_x: 0, max_x: 0, min_y: 0, max_y: 0 }, 300, 200);
  assert.deepEqual(single(position(0, 0)), { x: 150, y: 100 });
});

test("SVG batching preserves disconnected runs and never closes the lap", () => {
  const points = prepareTrack(model, p => p);
  assert.deepEqual(points.map(p => p?.joined), [false, true, undefined, false, true, false]);
  const paths = trackPaths(model, points, "neutral");
  assert.equal(paths.size, 1);
  assert.equal([...paths.values()][0], "M-10.00 0.00L0.00 0.00M0.00 5.00L10.00 5.00M10.00 1.00L10.00 1.00");
  assert.deepEqual(mapChoices(points, { x: 0, y: 3 }, .5), []);
  assert.deepEqual(mapChoices(points, { x: 10, y: 1 }, .5), [2]);
});

test("display tween needs no distance and keeps zeros, status and stepped values", () => {
  assert.equal(model.hasDistance, false);
  assert.equal(inspectTime(model, .5), trace.samples[1]);
  const frame = inspectTime(model, .3);
  assert.equal(frame.position.status, "interpolated");
  assert.equal(frame.car_status, "interpolated");
  assert.ok(Math.abs(frame.position.x + 5) < 1e-9);
  assert.ok(Math.abs(frame.position.z - 1) < 1e-9);
  assert.ok(Math.abs(frame.speed - 40) < 1e-9);
  assert.ok(Math.abs(frame.throttle - 50) < 1e-9);
  assert.deepEqual([frame.gear, frame.brake, frame.drs, frame.rpm, frame.estimated_distance_m], [0, 0, 0, null, null]);
  assert.equal(hudValue(model, frame, "rpm"), "—");
  assert.equal(hudValue(model, frame, "gear"), "N");
  assert.equal(hudValue(model, frame, "brake"), "Released");
});

test("car support and position support break independently without extrapolation", () => {
  for (const time of [0, .55, .6, .7, 1.2, 3]) assert.equal(hasPosition(inspectTime(model, time).position), false);
  assert.equal(inspectTime(model, .55).brake, 100);
  assert.equal(inspectTime(model, 1.2).car_status, "unavailable");
  assert.equal(inspectTime(model, 1).speed, null);
  assert.equal(hasPosition(inspectTime(model, 1).position), true);
  const independent = prepareReplay({ ...trace, samples: [row(0, position(0, 0)),
    row(.6, position(1, 1), { car_status: "unavailable" })] }, 2025);
  assert.equal(inspectTime(independent, .2).car_status, "unavailable");
  assert.ok(hasPosition(inspectTime(independent, .2).position));
  independent.rows[1].break_before = true;
  assert.equal(inspectTime(independent, .2).position, null);
});

test("estimated cursor links require backend distance and the same resolved lap", () => {
  const profile = { selected_lap: 3, session_key: 77, driver_number: 11 };
  const plot = { rows: [{ distance: 0, b_elapsed_s: 0, b_speed: 0 }, { distance: 10, b_elapsed_s: .5, b_speed: 60 }] };
  const link = (point, lap = profile) => linkedDistance(plot, null, profile, lap, "b", "speed", point);
  const view = prepareReplay({ ...trace, samples: [
    row(0, position(0, 0), { estimated_distance_m: 0 }),
    row(.5, position(3, 1), { estimated_distance_m: 10 }),
    row(.6, position(4, 1)),
  ] }, 2025);
  assert.equal(link(inspectTime(view, 0)), 0);
  assert.equal(link(inspectTime(view, .5)), 10);
  assert.equal(link(inspectTime(view, .5), { ...profile, selected_lap: 2 }), null);
  assert.equal(link(inspectTime(view, .55)), null);
  assert.equal(link(inspectTime(view, .6)), null);
});

test("speed and throttle bins, binary brake and missing data have distinct colours", () => {
  const [a, b, c] = trace.samples;
  const color = (left, right, mode) => segmentColor(left, right, mode, .6);
  assert.equal(color(a, a, "speed"), palettes.speed[0]);
  assert.equal(color(b, b, "throttle"), palettes.throttle.at(-1));
  assert.equal(color(a, b, "brake"), palettes.brake[0]);
  assert.equal(color(b, c, "brake"), palettes.brake[1]);
  for (const key of ["speed", "throttle", "brake"]) {
    assert.equal(color(a, { ...b, [key]: null }, key), missing);
    assert.notEqual(color(a, a, key), missing);
    assert.equal(color(a, trace.samples.at(-1), key), missing);
  }
});

test("nearby passages and crossings require choices, unique picks seek a recorded time", () => {
  const points = [[0, 0], [10, 10], [0, 10], [10, 0]].map(([x, y], time) => ({ x, y, time, joined: time > 0 }));
  assert.deepEqual(mapChoices(points, { x: 1, y: 1 }, 1), [0]);
  assert.deepEqual(mapChoices(points, { x: 4, y: 5 }, 1), [0, 2]);
  assert.deepEqual(mapChoices(points, { x: 5, y: 5 }, 1), [0, 1, 2, 3]);
  assert.deepEqual(mapChoices(points, { x: 10, y: 10 }, 1), [1]);
  assert.deepEqual(mapChoices(points, { x: 40, y: 10 }, 1), []);
});

test("event navigation retains backend IDs, simultaneous changes and unlocated elapsed events", () => {
  const start = { elapsed_s: .5, position: trace.samples[1].position };
  const end = { elapsed_s: .6, position: absent };
  const interval = { start, end, start_reason: "transition", end_reason: "transition" };
  const data = { ...trace, sectors: [{ after_sector: 1, elapsed_s: .9, source: "timing_derived", position: absent }],
    events: { brake: [{ ...interval, id: "B" }], gear: [{ ...start, id: "G", kind: "upshift", from: 0, to: 2 }],
      throttle: [{ ...end, id: "T", kind: "release" }],
      drs: [{ ...interval, start_reason: "gap", end_raw: 8, id: "D" }] } };
  const view = prepareReplay(data, 2025);
  assert.deepEqual(view.events.map(e => e.id), ["B/start", "G", "B/end", "T", "D/end", "sector/1"]);
  const { previous, active, next } = eventCursor(view.events, .5, view.events[1]);
  assert.equal(previous.id, "B/start");
  assert.equal(active.id, "G");
  assert.equal(next.label, "Brake released");
  assert.equal(hasPosition(next.position), false);
  assert.equal(inspectTime(view, next.elapsed_s), trace.samples[2]);
  assert.match(view.events.at(-1).label, /timing estimate/);
  assert.equal(hudValue(view, inspectTime(view, .6), "drs"), "Closed (eligible)");
  assert.equal(hudValue(view, inspectTime(view, .5), "drs"), "Open");
  const later = prepareReplay(data, 2026);
  assert.ok([...later.channels, ...later.events].every(item => item.key !== "drs"));
});

test("chart paths retain temporal gaps, missing values and binary steps separately from XY", () => {
  const draw = key => chartPath(model, model.channels.find(item => item.key === key)).path;
  assert.equal(draw("speed").match(/M/g).length, 3);
  assert.equal(draw("brake").match(/M/g).length, 2);
  assert.match(draw("brake"), /H[\d.]+V/);
  assert.match(draw("throttle"), /L/);
});
