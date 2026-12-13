import assert from "node:assert/strict";
import test from "node:test";
import { QueryObserver } from "@tanstack/react-query";
import { createQueryClient, queries } from "../src/shared/queries.js";
import { readSelection, validateTelemetry, workspaceActivity, writeSelection } from "../src/app/selection.js";

function setup(t, fetch) {
  t.mock.method(globalThis, "fetch", fetch);
  const client = createQueryClient();
  t.after(() => client.clear());
  return client;
}

test("shell and countdown share in-flight and fresh schedules", async t => {
  const client = setup(t, async () => Response.json({ rounds: [{ round: 1 }] }));
  const load = () => client.fetchQuery(queries.schedule(2026));
  await Promise.all([load(), load()]);
  await load();
  assert.equal(fetch.mock.callCount(), 1);
});

test("selection changes abort unused requests and isolate late responses", async t => {
  const pending = [];
  const client = setup(t, (url, { signal }) => new Promise(resolve => {
    pending.push({ signal, resolve });
  }));
  const observer = new QueryObserver(client, queries.results(2025, 1));
  const stop = observer.subscribe(() => {});
  t.after(stop);
  pending[0].resolve(Response.json({ round: 1, results: [{}] }));
  await observer.refetch();
  assert.equal(observer.getCurrentResult().data.round, 1);
  observer.setOptions(queries.results(2025, 2));
  assert.equal(observer.getCurrentResult().data, undefined);
  observer.setOptions(queries.results(2025, 3));
  assert.equal(pending[1].signal.aborted, true);
  pending[2].resolve(Response.json({ round: 3, results: [{}] }));
  await observer.refetch();
  pending[1].resolve(Response.json({ round: 2, results: [{}] }));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(observer.getCurrentResult().data.round, 3);
});

test("trace identity includes every selection and ignores the chart channel", async t => {
  const client = setup(t, async () => Response.json({ samples: [{ speed: 0 }] }));
  const trace = (...args) => client.fetchQuery(queries.trace(...args));
  const selection = [2025, 2, "race", "A B", 4];
  await trace(...selection);
  await trace(2025, 2, "race", "A B", "4");
  assert.equal(fetch.mock.callCount(), 1);
  for (const [index, value] of [2026, 3, "sprint", "C D", "fastest"].entries()) {
    await trace(...selection.with(index, value));
  }
  assert.equal(fetch.mock.callCount(), 6);
  assert.notDeepEqual(queries.h2h(2025, 1, "race", "A", "B", true).queryKey,
    queries.h2h(2025, 1, "race", "B", "A", true).queryKey);
});

test("inactive analytics and simulator wait for activation or explicit execution", async t => {
  const client = setup(t, async () => Response.json({ expected_grid: [] }));
  const config = { simulations: 5000, chaos: 20, formBias: 10 };
  const options = queries.simulator(2026, 3, config, true);
  const observer = new QueryObserver(client, options);
  t.after(observer.subscribe(() => {}));
  assert.equal(queries.positions(2026, 3, "race", false).enabled, false);
  assert.equal(queries.h2h(2026, 3, "race", "A", "A", true).enabled, false);
  assert.equal(fetch.mock.callCount(), 0);
  await observer.refetch();
  assert.match(fetch.mock.calls[0].arguments[0], /chaos=0.2&form_bias=0.1/);
  observer.setOptions(queries.simulator(2026, 3, { ...config, chaos: 30 }, true));
  assert.equal(observer.getCurrentResult().data, undefined);
  assert.equal(fetch.mock.callCount(), 1);
});

test("validation failures retain detail and unavailable data expires quickly", async t => {
  const client = setup(t, async () => Response.json({ detail: "Unsupported season" }, { status: 422 }));
  await assert.rejects(client.fetchQuery(queries.rounds(2019)), { status: 422, message: "Unsupported season" });
  assert.equal(fetch.mock.callCount(), 1);
  const options = queries.catalog(2025, 2, "race", true);
  client.setQueryData(options.queryKey, { source: "unavailable", drivers: [] }, { updatedAt: Date.now() - 16000 });
  assert.equal(new QueryObserver(client, options).getCurrentResult().isStale, true);
});

test("workspace activation waits for a valid session and reuses a fresh response on return", async t => {
  const client = setup(t, async () => Response.json({ source: "openf1", drivers: [{ driver: "A", laps: [1] }] }));
  const catalogOptions = (mode, workspace, session) => queries.catalog(
    2025, 2, session, workspaceActivity(mode, workspace).telemetry
  );
  const catalog = new QueryObserver(client, catalogOptions("casual", "weekend", "sprint"));
  t.after(catalog.subscribe(() => {}));
  assert.equal(catalogOptions("casual", "weekend", "sprint").subscribed, false);
  catalog.setOptions(catalogOptions("engineering", "telemetry", null));
  assert.equal(fetch.mock.callCount(), 0);
  const ready = catalogOptions("engineering", "telemetry", "sprint");
  catalog.setOptions(ready);
  await client.fetchQuery(ready);
  assert.match(fetch.mock.calls[0].arguments[0], /session=sprint/);
  catalog.setOptions(catalogOptions("engineering", "positions", "sprint"));
  catalog.setOptions(ready);
  assert.equal(catalog.getCurrentResult().data.drivers[0].driver, "A");
  assert.equal(fetch.mock.callCount(), 1);
});

test("historical positions with no driver observations go stale after 15 seconds", t => {
  const client = setup(t, async () => Response.json({}));
  const options = queries.positions(2025, 1, "race", true);
  const payload = { source: "jolpica", drivers: [{ driver: "Lando Norris" }], laps: [
    { lap: 0, "Lando Norris": 1 }, { lap: 1 }, { lap: 2 },
  ] };
  const isStale = (data, age) => {
    client.setQueryData(options.queryKey, data, { updatedAt: Date.now() - age });
    return new QueryObserver(client, options).getCurrentResult().isStale;
  };
  assert.equal(isStale(payload, 1000), false);
  assert.equal(isStale(payload, 16000), true);
  assert.equal(isStale({ ...payload, laps: [...payload.laps, { lap: 3, "Lando Norris": 2 }] }, 16000), false);
});

test("past-season analytics revalidate on reopen and a discovered revision marks siblings stale", async t => {
  // Illustrative responses for the same session before and after local activation.
  let response = { source: "jolpica", drivers: [{ driver: "A" }], laps: [{ lap: 1, A: 2 }] };
  const client = setup(t, async () => Response.json(response));
  const options = queries.positions(2025, 1, "race", true);
  const observer = new QueryObserver(client, options);
  await client.fetchQuery(options);
  let stop = observer.subscribe(() => {});
  stop();
  assert.equal(fetch.mock.callCount(), 1);

  const types = { drivers: [{ stints: [{ compound: "SOFT" }] }], historical_revision: "fixture-old" };
  const sibling = queries.tyres(2025, 1, "race", true);
  const sprint = queries.tyres(2025, 1, "sprint", true);
  const trace = queries.trace(2025, 1, "race", "A", 1);
  client.setQueryData(sibling.queryKey, types);
  client.setQueryData(sprint.queryKey, types);
  client.setQueryData(trace.queryKey, { samples: [{ speed: 0 }] });
  client.setQueryData(options.queryKey, response, { updatedAt: Date.now() - 301_000 });
  response = { ...response, source: "fastf1", historical_revision: "fixture-new" };

  await new Promise(resolve => {
    stop = observer.subscribe(result => {
      if (result.data?.historical_revision === "fixture-new") resolve();
    });
  });
  stop();
  assert.equal(fetch.mock.callCount(), 2);
  assert.equal(client.getQueryState(sibling.queryKey).isInvalidated, true);
  assert.equal(client.getQueryState(sprint.queryKey).isInvalidated, false);
  assert.equal(client.getQueryState(trace.queryKey).isInvalidated, false);
  assert.equal(client.getQueryState(options.queryKey).isInvalidated, false);
});

test("unavailable tyres and H2H keep the 15-second stale window", t => {
  const client = setup(t, async () => Response.json({}));
  for (const options of [queries.tyres(2025, 1, "race", true), queries.h2h(2025, 1, "race", "A", "B", true)]) {
    const payload = { source: "unavailable" };
    client.setQueryData(options.queryKey, payload, { updatedAt: Date.now() - 14_000 });
    assert.equal(new QueryObserver(client, options).getCurrentResult().isStale, false);
    client.setQueryData(options.queryKey, payload, { updatedAt: Date.now() - 16_000 });
    assert.equal(new QueryObserver(client, options).getCurrentResult().isStale, true);
  }
});

test("linked telemetry waits for lap data and queries the original lap after recovery", async t => {
  const client = setup(t, async () => Response.json({ samples: [{ speed: 200 }] }));
  const url = "?mode=engineering&workspace=telemetry&season=2025&round=1&session=race&speedDriver=Lando+Norris&speedLap=12";
  const state = readSelection(url);
  const driver = "Lando Norris";
  const traceOptions = resolved => queries.trace(2025, 1, "race", resolved.ready.speed?.driver, resolved.ready.speed?.lap);
  const observer = new QueryObserver(client, traceOptions(validateTelemetry(state.telemetry)));
  t.after(observer.subscribe(() => {}));
  for (const catalog of [undefined, { source: "unavailable", drivers: [{ driver, laps: [] }] },
    { source: "jolpica", drivers: [{ driver, laps: [] }] }]) {
    const pending = validateTelemetry(state.telemetry, catalog);
    assert.equal(writeSelection(url, { ...state, telemetry: pending.selections }), url.slice(1));
    assert.equal(traceOptions(pending).enabled, false);
    observer.setOptions(traceOptions(pending));
  }
  assert.equal(fetch.mock.callCount(), 0);

  const catalog = { source: "jolpica", drivers: [{ driver, laps: [1, 12] }, { driver: "Max Verstappen", laps: [1] }] };
  const recovered = validateTelemetry(state.telemetry, catalog);
  assert.equal(recovered.ready.speed.lap, "12");
  observer.setOptions(traceOptions(recovered));
  await client.fetchQuery(traceOptions(recovered));
  assert.equal(new URL(fetch.mock.calls[0].arguments[0]).searchParams.get("lap"), "12");
  const changed = validateTelemetry({ speed: { driver: "Max Verstappen", lap: "1" } }, catalog);
  observer.setOptions(traceOptions(changed));
  await client.fetchQuery(traceOptions(changed));
  const changedUrl = new URL(fetch.mock.calls[1].arguments[0]);
  assert.equal(changedUrl.searchParams.get("driver"), "Max Verstappen");
  assert.equal(changedUrl.searchParams.get("lap"), "1");
});
