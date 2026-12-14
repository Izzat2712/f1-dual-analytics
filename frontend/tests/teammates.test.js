import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { workspaceActivity } from "../src/app/selection.js";
import {
  resolveTeammateSelection, teammatePairKey, teammatePoints, teammateResult,
} from "../src/features/driver-form/teammateDisplay.js";
import { formatSignedDelta } from "../src/shared/formatting.js";
import { createQueryClient, queries } from "../src/shared/queries.js";

// Fictional pairings for offline rendering and request tests.
const first = { constructor: "Example Racing", drivers: ["A", "B"] };
const substitute = { constructor: "Example Racing", drivers: ["A", "C"] };
const other = { constructor: "Example Works", drivers: ["B", "D"] };
const data = { constructors: ["Example Racing", "Example Works"], pairings: [first, substitute, other] };

test("season request activates only in the selected Casual tab and remains shared across pair choices", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json(data));
  const client = createQueryClient();
  t.after(() => client.clear());
  const options = (mode, workspace, tab, season = 2025) =>
    queries.teammates(season, workspaceActivity(mode, workspace, tab).teammates);

  const recent = options("casual", "driver-form", "recent");
  const ready = options("casual", "driver-form", "teammates");
  const observer = new QueryObserver(client, recent);
  t.after(observer.subscribe(() => {}));
  assert.equal(recent.subscribed, false);
  assert.equal(options("casual", "championship", "teammates").enabled, false);
  assert.equal(options("engineering", "h2h", "teammates").enabled, false);
  assert.equal(workspaceActivity("casual", "driver-form").overview, true);
  assert.equal(workspaceActivity("casual", "driver-form", "teammates").overview, false);
  assert.equal(fetch.mock.callCount(), 0);
  observer.setOptions(ready);
  await client.fetchQuery(ready);
  assert.match(fetch.mock.calls[0].arguments[0], /\/api\/casual\/teammates\?season=2025$/);
  assert.equal(resolveTeammateSelection(observer.getCurrentResult().data, other.constructor).pair.drivers[0], "B");
  assert.deepEqual(ready.queryKey, ["teammates", 2025]);
  observer.setOptions(recent);
  observer.setOptions(ready);
  assert.equal(fetch.mock.callCount(), 1);
  const nextSeason = options("casual", "driver-form", "teammates", 2026);
  observer.setOptions(nextSeason);
  await client.fetchQuery(nextSeason);
  assert.equal(fetch.mock.callCount(), 2);
});

test("constructor and pairing selections fall back when season data changes", () => {
  const selection = resolveTeammateSelection(data, substitute.constructor, teammatePairKey(substitute));
  assert.equal(selection.pair, substitute);
  assert.equal(resolveTeammateSelection(data, other.constructor, teammatePairKey(substitute)).pair, other);
  const nextSeason = { constructors: [first.constructor], pairings: [first] };
  assert.equal(resolveTeammateSelection(nextSeason, substitute.constructor, teammatePairKey(substitute)).pair, first);
  assert.equal(resolveTeammateSelection(nextSeason, other.constructor, teammatePairKey(other)).team, first.constructor);
  assert.equal(resolveTeammateSelection(undefined, other.constructor, teammatePairKey(other)).pair, undefined);
});

test("unconfirmed finishes and missing values remain visible separately from zero", () => {
  assert.equal(teammateResult({ position: 8, reason: "missing_finish_evidence" }), "P8 (finish unconfirmed)");
  assert.equal(teammateResult({ position: 12, reason: "disqualified" }), "DSQ");
  assert.equal(teammateResult({ position: null, reason: "unresolved_identity" }), "Unresolved teammate identity");
  assert.equal(teammateResult(null), "—");
  assert.equal(teammatePoints(null), "—");
  assert.equal(teammatePoints(0), "0");
  assert.equal(formatSignedDelta(null), "-");
  assert.equal(formatSignedDelta(0), "0.000s");
});

test("an older backend's 404 affects only the teammate request", async t => {
  const fetch = t.mock.method(globalThis, "fetch", async url => url.includes("/teammates?")
    ? Response.json({ detail: "Not Found" }, { status: 404 })
    : Response.json({ driver_standings: [{ driver: "A" }] }));
  const client = createQueryClient();
  t.after(() => client.clear());
  await assert.rejects(client.fetchQuery(queries.teammates(2025, true)), { status: 404 });
  const overview = await client.fetchQuery(queries.overview(2025, true));
  assert.equal(overview.driver_standings[0].driver, "A");
  assert.equal(fetch.mock.callCount(), 2);
});
