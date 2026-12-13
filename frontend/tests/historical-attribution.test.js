import assert from "node:assert/strict";
import test from "node:test";
import { positionsAttribution, sectorAvailability, sourceLabel, tyreStintDetails } from "../src/shared/attribution.js";
import { formatObservation } from "../src/shared/observations.js";

// Illustrative offline Stage 2.4 response fragments.
test("provider labels preserve known names and identify unknown providers as supplied", () => {
  for (const [code, label] of Object.entries({
    openf1: "OpenF1", jolpica: "Jolpica", fastf1: "FastF1", unavailable: "Unavailable", "Example timing": "Example timing",
  })) assert.equal(sourceLabel(code), label);
  assert.equal(sourceLabel(undefined), "Source unspecified");
});

test("position labels follow reported, reconstructed and carried-forward metadata", () => {
  assert.match(positionsAttribution({
    source: "jolpica", quality: { positions_method: "reported", carried_forward_laps: [3] },
  }), /Jolpica.*Reported.*carried forward/);
  assert.match(positionsAttribution({
    source: "openf1", quality: { positions_method: "reconstructed_from_lap_times" },
  }), /OpenF1.*reconstructed from lap timing/);
  const local = positionsAttribution({
    source: "Example timing", historical_revision: "fixture-revision",
    quality: { positions_method: "reconstructed", position_source: "reconstructed by Example timing", carried_forward_laps: [] },
  });
  assert.match(local, /from Example timing.*reconstructed by Example timing/);
  assert.doesNotMatch(local, /carried forward/);
});

test("sector timing is independent of selected car metrics and missing metrics remain empty", () => {
  const sector = { time_s: 30, avg_speed_kph: null, avg_throttle_pct: null, avg_brake_pct: null };
  const selected = { driverA: sector, driverB: { ...sector, time_s: null } };
  assert.deepEqual(sectorAvailability({ sectors_available: true }, selected), { timing: true, carMetrics: false });
  assert.equal(formatObservation(selected.driverB.time_s), "-");
  assert.equal(formatObservation(sector.avg_speed_kph), "-");
  assert.equal(sectorAvailability({}, { driverA: { avg_brake_pct: 0 } }).carMetrics, true);
});

test("tyre details preserve recorded sources, derived bounds and optional metadata", () => {
  assert.deepEqual(tyreStintDetails({
    compound: "SOFT", compound_source: "fastf1", boundary_source: "derived",
    first_age_laps: 0, last_age_laps: null, fresh: false,
  }), {
    compound: "SOFT", compoundSource: "FastF1", boundary: "Bounds derived from lap observations",
    age: "0 laps at start · unknown at end", freshness: "Previously used",
  });
  assert.deepEqual(tyreStintDetails({ compound: "UNKNOWN", compound_source: "unknown", fresh: null }), {
    compound: "UNKNOWN", compoundSource: null, boundary: null, age: null, freshness: "Unknown",
  });
  const legacy = tyreStintDetails({ compound: "MEDIUM", compound_source: "openf1" });
  assert.equal(legacy.compoundSource, "OpenF1");
  assert.equal(legacy.freshness, null);
  assert.equal(tyreStintDetails({ fresh: true }).freshness, "Fresh");
});
