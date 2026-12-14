import assert from "node:assert/strict";
import test from "node:test";
import { queries } from "../src/shared/queries.js";
import { coordinateLabel, telemetryPlot } from "../src/features/telemetry/telemetryDisplay.js";

const trace = {
  coordinates: { estimated_distance_m: true, elapsed_s: true, sample_progress_pct: true },
  samples: [
    { estimated_distance_m: 0, elapsed_s: 0, sample_progress_pct: 0, speed: 0, gear: null },
    { estimated_distance_m: 12, elapsed_s: .35, sample_progress_pct: 40, speed: 90, gear: 0 },
    { estimated_distance_m: null, elapsed_s: 2, sample_progress_pct: 80, speed: 100, gear: 2, break_before: true },
    { estimated_distance_m: null, elapsed_s: 2.2, sample_progress_pct: 100, speed: null, gear: 3 },
  ],
  coverage: { complete: false },
};

test("analytical query separates representation and forwards cancellation", async t => {
  const controller = new AbortController();
  t.mock.method(globalThis, "fetch", async (url, options) => {
    const request = new URL(url);
    assert.equal(request.searchParams.get("representation"), "analytical");
    assert.equal(request.searchParams.get("lap"), "4");
    assert.equal(options.signal, controller.signal);
    return Response.json(trace);
  });
  const options = queries.trace(2025, 1, "sprint", "A", 4);
  assert.deepEqual(options.queryKey, ["trace", 2025, 1, "sprint", "A", "4", "analytical"]);
  const result = await options.queryFn({ signal: controller.signal });
  telemetryPlot(result, "speed");
  telemetryPlot(result, "speed", "elapsed_s");
  assert.equal(fetch.mock.callCount(), 1);
});

test("estimated distance keeps genuine zeros and stops at missing distance", () => {
  const { axis, points, note } = telemetryPlot(trace, "speed");
  assert.equal(axis.label, "Estimated distance");
  assert.equal(coordinateLabel(axis, 0), "0 m");
  assert.deepEqual(points, [{ x: 0, value: 0 }, { x: 12, value: 90 }]);
  assert.match(note, /Partial/);
});

test("elapsed fallback preserves native spacing, temporal breaks and channel gaps", () => {
  const { axis, points } = telemetryPlot(trace, "gear");
  assert.equal(axis.label, "Elapsed time");
  assert.equal(coordinateLabel(axis, .35), "0.35 s");
  assert.deepEqual(points.map(p => p.value), [null, 0, null, 2, 3]);
  assert.equal(points[3].x, 2);
  assert.equal(telemetryPlot(trace, "speed", "elapsed_s").points.at(-1).value, null);
  assert.equal(telemetryPlot(trace, "speed", "sample_progress_pct").points[2].value, null);
});

test("legacy distance_pct is sample progress only", () => {
  const { axis, axes, points } = telemetryPlot({ samples: [{ distance_pct: 0, speed: 0 }] }, "speed");
  assert.equal(axes.length, 1);
  assert.equal(axis.label, "Sample progress");
  assert.equal(coordinateLabel(axis, points[0].x), "0%");
});
