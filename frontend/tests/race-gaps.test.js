import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { createQueryClient, queries } from "../src/shared/queries.js";
import {
  clock, gapMessage, qualifies, snapshot, timing, trace, windowAt,
} from "../src/features/positions/raceGapsDisplay.js";

const samples = [[0, 0, null], [2, 1, .5], [3, null, 1], [4, "+1 LAP", 2], [7, 4, 3], [20, 5, null]];
const data = { source: "openf1", availability: "available", fresh_us: 8,
  drivers: [{ number: 4, samples }, { number: 44, samples: [[1, 8, 1.2, 2, 4, 4]] }] };

test("only the active tab requests the exact session and reuses it locally", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(data));
  const client = createQueryClient();
  t.after(() => client.clear());
  const query = active => queries.raceGaps(2025, 1, "race", active);
  const observer = new QueryObserver(client, query(false));
  t.after(observer.subscribe(() => {}));
  assert.equal(fetch.mock.callCount(), 0);
  assert.equal(query(false).subscribed, false);
  observer.setOptions(query(true));
  await client.fetchQuery(query(true));
  assert.match(fetch.mock.calls[0].arguments[0], /race-gaps\/1\?season=2025&session=race$/);
  assert.ok(fetch.mock.calls[0].arguments[1].signal instanceof AbortSignal);
  observer.setOptions(query(false));
  observer.setOptions(query(true));
  await client.fetchQuery(query(true));
  assert.equal(fetch.mock.callCount(), 1);
  assert.notDeepEqual(query(true).queryKey, queries.raceGaps(2025, 1, "sprint", true).queryKey);
});

test("cursor and selection preserve asynchronous ages, missing and expired values", () => {
  const selected = (time, car, metric) => snapshot(data, time, car, metric).find(row => row.selected);
  assert.equal(selected(0, 44, 1).sample, null);
  assert.equal(selected(2, 44, 1).value, 8);
  assert.equal(selected(2, 44, 2).value, 1.2);
  assert.equal(selected(2, 44, 2).sample[4], 4);
  assert.equal(selected(3, 4, 1).value, null);
  assert.equal(selected(10, 44, 2).sample, null);
  assert.equal(timing(selected(4, 4, 1).value), "+1 LAP");
  assert.equal(timing(0), "0.000 s");
  assert.equal(timing(null), "—");
});

test("UTC coordinates, zoom and breaks preserve sampling", () => {
  const plot = trace(samples, 1, 0, 20, 8, t => t * 10, v => v, 1);
  assert.match(plot.line, /L20.00,1.00M70.00,4.00.*M200.00/);
  assert.equal(plot.laps, "M40.00,305v6");
  assert.equal(clock(1234567, true), "00:00:01.234567");
  assert.deepEqual(windowAt({ first_us: 0, last_us: 120e6 }, 1, 110e6), [60e6, 120e6]);
});

test("inclusive thresholds highlight only timed intervals in either mode", () => {
  for (const [threshold, count] of [[.5, 1], [1, 2], [2, 3]]) {
    for (const metric of [1, 2]) {
      const plot = trace(samples, metric, 0, 20, 8, t => t, v => v, threshold);
      assert.equal(plot.highlights.split("M").length - 1, count);
    }
  }
  assert.equal(qualifies([0, 0, 0], .5), true);
  assert.equal(qualifies([0, 0, "+1 LAP"], 2), false);
});

test("unsupported sprint and older servers stay local", () => {
  assert.match(gapMessage({ availability: "unsupported" }), /races only/);
  assert.match(gapMessage(null, { status: 404 }), /this server/);
  assert.match(gapMessage({ availability: "empty" }), /no interval/);
});
