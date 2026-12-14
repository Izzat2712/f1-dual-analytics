import React, { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { useQueries, useQuery } from "@tanstack/react-query";
import { telemetryChannels, validateTelemetry } from "../../app/selection.js";
import { formatLapTimeSeconds } from "../../shared/formatting.js";
import { TeamLogo } from "../../shared/IdentityImages.jsx";
import { queries } from "../../shared/queries.js";
import SeasonDriverImage from "../driver-form/SeasonDriverImage.jsx";
import Telemetry, { TraceChart } from "./Telemetry.jsx";
import ComparisonCharts from "./ComparisonCharts.jsx";
import { channelPlan, linkedDistance } from "./channelDisplay.js";
import {
  CHANNELS, PAIR_COLORS, comparisonMessage, prepareComparison, quickerSide, signedSeconds, traceFallback,
} from "./comparisonDisplay.js";
import "./workstation.css";

const sides = [["a", "compareA"], ["b", "compareB"]];
const noHiddenChannels = [];
const DriverProfiles = lazy(() => import("./DriverProfiles.jsx"));
const ChannelAnalysis = lazy(() => import("./ChannelAnalysis.jsx"));
const SectorAnalysis = lazy(() => import("./SectorAnalysis.jsx"));
const CircuitReplay = lazy(() => import("./CircuitReplay.jsx"));
const individualChannels = CHANNELS.filter(({ key }) => key !== "delta_s")
  .map(channel => ({ ...channel, dataKey: channel.key }));

export default function TelemetryWorkstation({ season, roundNo, session, race, selections, setSelections }) {
  const catalog = useQuery(queries.catalog(season, roundNo, session, true));
  const drivers = catalog.data?.drivers ?? [];
  const { selections: resolved, ready } = useMemo(
    () => validateTelemetry(selections, catalog.data), [selections, catalog.data],
  );
  useEffect(() => {
    if (JSON.stringify(selections) !== JSON.stringify(resolved)) setSelections(resolved);
  }, [resolved, selections, setSelections]);

  const [samples, setSamples] = useState([]);
  const [view, setView] = useState("charts");
  const analysisOpen = view === "channels" || view === "sectors";
  const [jump, setJump] = useState(null);
  const [preferredSide, setPreferredSide] = useState("a");
  const replaySides = sides.filter(([, key]) => ready[key]);
  const [replaySide, replayKey] = replaySides.find(([side]) => side === preferredSide) ?? replaySides[0] ?? [];
  const spatialOptions = queries.telemetrySpatial(season, roundNo, session, ready[replayKey], view === "replay");
  const spatial = useQuery(spatialOptions);
  const [channelChoice, setChannel] = useState("brake");
  const channel = season >= 2026 && channelChoice === "drs" ? "brake" : channelChoice;
  const [chartState, setChartState] = useState(null);
  const comparisonOptions = queries.telemetryComparison(season, roundNo, session, ready.compareA, ready.compareB, view === "charts");
  const comparison = useQuery(comparisonOptions);
  const response = ready.compareA && ready.compareB ? comparison.data : undefined;
  const plot = useMemo(() => prepareComparison(response, season), [response, season]);
  const fallback = view !== "charts" ? [] : traceFallback(ready.compareA, ready.compareB, Boolean(response || comparison.isError), plot);
  const traceOptions = fallback.map(([, selection]) => queries.trace(season, roundNo, session, selection.driver, selection.lap));
  const uniqueTraces = new Map(traceOptions.map(options => [JSON.stringify(options.queryKey), options]));
  const traceKeys = [...uniqueTraces.keys()];
  const traces = useQueries({
    queries: [...uniqueTraces.values()],
  });
  const traceBySide = Object.fromEntries(fallback.map(([side], index) =>
    [side, traces[traceKeys.indexOf(JSON.stringify(traceOptions[index].queryKey))]]));
  const pairKey = JSON.stringify(comparisonOptions.queryKey);
  const { bounds, cursor, hidden = noHiddenChannels } = chartState?.key === pairKey ? chartState : {};
  function updateChart(patch) {
    setChartState(current => ({ ...(current?.key === pairKey ? current : {}), ...patch, key: pairKey }));
  }

  function openSpeedChart(distance) {
    updateChart({ cursor: distance, hidden: hidden.filter(key => key !== "speed") });
    setView("charts");
  }

  const plan = channelPlan({ a: ready.compareA, b: ready.compareB }, analysisOpen,
    selection => queries.telemetryChannels(season, roundNo, session, selection, analysisOpen));
  const channelQueries = useQueries({ queries: plan.options });
  const lanes = sides.flatMap(([side, key]) => plan.indexes[side] == null ? [] :
    [{ side, selection: ready[key], state: channelQueries[plan.indexes[side]] }]);
  const [legacyOpen, setLegacyOpen] = useState(() => !selections.compareA && !selections.compareB
    && telemetryChannels.some(key => selections[key]));

  function select(key, value) {
    const next = { ...resolved };
    if (value.driver) next[key] = value;
    else delete next[key];
    if (next.compareA && next.compareB) setLegacyOpen(false);
    setSamples(items => items.filter(item => sides.some(([, id]) => next[id]?.driver === item.driver)));
    setSelections(next);
  }

  const recorded = response?.recorded_delta_s;
  const recordedLeader = quickerSide(recorded);
  return <div className="telemetry-workstation">
    <h3>Telemetry</h3>
    {catalog.isPending && <p role="status">Loading telemetry catalog…</p>}
    {catalog.isError && <p role="alert">{catalog.error.message}</p>}
    {catalog.isSuccess && !drivers.length && <p>No telemetry drivers available for this session.</p>}
    <div className="telemetry-lineup">
      {sides.map(([side, key]) => <DriverProfile key={side} {...{ side, season, roundNo, drivers }}
        sampling={view === "profiles"} selection={resolved[key]} pending={Boolean(resolved[key] && !ready[key])}
        profile={(view === "replay" && side === replaySide ? spatial.data?.lap : null)
          ?? lanes.find(item => item.side === side)?.state.data?.lap ?? response?.[side]}
        trace={traceBySide[side]?.data} onChange={value => select(key, value)} />)}
    </div>
    <div className="telemetry-views" role="group" aria-label="Telemetry view">
      <button type="button" className="chip" aria-pressed={view === "charts"} onClick={() => setView("charts")}>Synchronized charts</button>
      <button type="button" className="chip" aria-pressed={view === "channels"} onClick={() => setView("channels")}>Channel Analysis</button>
      <button type="button" className="chip" aria-pressed={view === "sectors"} onClick={() => setView("sectors")}>Sectors</button>
      <button type="button" className="chip" aria-pressed={view === "replay"} onClick={() => { setJump(null); setView("replay"); }}>Circuit Replay</button>
      <button type="button" className="chip" aria-pressed={view === "profiles"} onClick={() => setView("profiles")}>Driver Profiles</button>
    </div>
    {view === "profiles" ? <Suspense fallback={<p role="status">Loading profiles…</p>}>
      <DriverProfiles {...{ season, roundNo, session, samples, setSamples }}
        entries={sides.map(([, key]) => drivers.find(row => row.driver === ready[key]?.driver))}
        inspect={(side, driver, lap, target) => {
          select(side === "a" ? "compareA" : "compareB", { driver, lap: String(lap) });
          setPreferredSide(side);
          setJump(null);
          setView(target);
        }} />
    </Suspense> : view === "sectors" ? <Suspense fallback={<p role="status">Loading sectors…</p>}>
      <SectorAnalysis key={pairKey} {...{ lanes, season, roundNo, session }}
        distanceFor={(side, lap, point) => linkedDistance(plot, bounds, response?.[side], lap, side, "speed", point)}
        openCharts={openSpeedChart}
        openReplay={(side, marker) => {
          setPreferredSide(side);
          setJump({ side, marker, pairKey });
          setView("replay");
        }} />
    </Suspense> : view === "replay" ? <Suspense fallback={<p role="status">Loading Circuit Replay…</p>}>
      <CircuitReplay key={JSON.stringify([replaySide, spatialOptions.queryKey])}
        season={season} side={replaySide} state={spatial}
        initialMarker={jump?.pairKey === pairKey && jump.side === replaySide ? jump.marker : null}
        setSide={side => { setJump(null); setPreferredSide(side); }}
        choices={replaySides.map(([side, key]) => ({ side, ...ready[key] }))}
        distanceFor={(lap, point) => linkedDistance(plot, bounds, response?.[replaySide], lap, replaySide, "speed", point)}
        openCharts={openSpeedChart} />
    </Suspense> : analysisOpen ? <Suspense fallback={<p role="status">Loading Channel Analysis…</p>}>
      <ChannelAnalysis key={pairKey} {...{ season, roundNo, session, lanes, channel, setChannel }}
        distanceFor={(side, key, lap, point) => linkedDistance(plot, bounds, response?.[side], lap, side, key, point)}
        openCharts={distance => {
          updateChart({ cursor: distance, hidden: hidden.filter(key => key !== channel) });
          setView("charts");
        }} />
    </Suspense> : <>
    <div className="card telemetry-recorded">
      <span>Recorded lap-time difference · B − A</span>
      <strong>{signedSeconds(recorded)}</strong>
      {recordedLeader && <span>{response[recordedLeader]?.driver} recorded the quicker lap</span>}
      {recorded === 0 && <span>Equal recorded lap times</span>}
    </div>
    {comparisonOptions.enabled && !response && !comparison.isError && <p role="status">Aligning selected laps…</p>}
    {comparisonOptions.enabled && (response || comparison.isError) && !plot && (
      <p role="status">{comparison.isError ? "Could not load the comparison." : comparisonMessage(response?.reason)}
        {" "}Individual traces are shown where available.</p>
    )}
    {plot && <ComparisonCharts key={pairKey} plot={plot} overlap={response.overlap}
      limitations={response.limitations} profiles={response} bounds={bounds} initialCursor={cursor}
      setBounds={value => updateChart({ bounds: value })}
      hidden={hidden} setHidden={updater => updateChart({ hidden: updater(hidden) })} />}
    {!comparisonOptions.enabled && catalog.isSuccess && <p className="small">Choose two laps to compare, or one to inspect individually.</p>}
    {fallback.map(([side, selection]) => <IndividualTrace key={JSON.stringify([side, selection])}
      side={side} selection={selection} state={traceBySide[side]} season={season} />)}
    <button type="button" className="chip" aria-expanded={legacyOpen}
      onClick={() => setLegacyOpen(open => !open)}>
      {legacyOpen ? "Hide individual channel selectors" : "Open individual channel selectors"}
    </button>
    {legacyOpen && <Telemetry {...{ season, roundNo, session, race, catalog, setSelections }}
      selections={resolved} readySelections={ready} />}
    </>}
  </div>;
}

function DriverProfile({ sampling, side, season, roundNo, drivers, selection, pending, profile, trace, onChange }) {
  const name = selection?.driver ?? "";
  const entry = drivers.find(row => row.driver === name);
  const team = profile?.team || trace?.driver?.team || entry?.team;
  const selectedLap = profile?.selected_lap ?? trace?.lap?.selected;
  const lap = selection?.lap ?? "fastest";
  const number = profile?.driver_number ?? trace?.driver_number;
  const timedLap = entry?.fastest_lap;
  const recorded = profile?.recorded_lap_s
    ?? ((selectedLap ?? (lap === "fastest" ? timedLap?.lap : Number(lap))) === timedLap?.lap ? timedLap?.lap_time_s : null);
  const sideLabel = side.toUpperCase();
  return <section className="card telemetry-profile" style={{ "--trace-color": PAIR_COLORS[side] }}>
    <div className="telemetry-profile-image">
      {name && <SeasonDriverImage key={JSON.stringify([season, team, name])} driver={name} constructor={team} season={season} />}
    </div>
    <div className="telemetry-profile-info">
      <div className="telemetry-profile-side">Driver {sideLabel}{number != null && ` · #${number}`}</div>
      <h4>{name || "Choose driver"}</h4>
      {team && <div className="telemetry-team"><TeamLogo teamName={team} season={season} roundNo={roundNo} />{team}</div>}
      {!sampling && <>
      <div className="telemetry-profile-time">{Number.isFinite(recorded) ? formatLapTimeSeconds(recorded) : "—"}</div>
      <div className="small">Recorded lap time{selectedLap != null && ` · Lap ${selectedLap}`}</div></>}
      <div className="telemetry-selectors">
        <label>Driver
          <select aria-label={`Driver ${sideLabel}`} value={name}
            onChange={event => onChange({ driver: event.target.value, lap: "fastest" })}>
            <option value="">Choose driver</option>
            {name && !entry && <option value={name}>{name}</option>}
            {drivers.map(row => <option key={row.driver} value={row.driver}>{row.driver}</option>)}
          </select>
        </label>
        {!sampling && <label>Lap
          <select aria-label={`Driver ${sideLabel} lap`} value={lap} disabled={!name}
            onChange={event => onChange({ driver: name, lap: event.target.value })}>
            <option value="fastest">Fastest lap{timedLap?.lap && ` (L${timedLap.lap})`}</option>
            {pending && lap !== "fastest" && <option value={lap}>Lap {lap} (pending)</option>}
            {entry?.laps?.map(lapNo => <option key={lapNo} value={lapNo}>Lap {lapNo}</option>)}
          </select>
        </label>}
      </div>
      {pending ? <span className="small">Waiting for lap availability.</span>
        : entry?.laps?.length ? <span className="small">{entry.laps.length} available laps</span> : null}
    </div>
  </section>;
}

function IndividualTrace({ side, selection, state, season }) {
  const trace = state?.data;
  const channels = individualChannels.filter(({ key }) => (key !== "drs" || season < 2026)
    && trace?.samples?.some(row => Number.isFinite(row[key])));
  return <section className="card telemetry-individual">
    <h4>Individual trace · {side.toUpperCase()} · {selection.driver}
      {trace?.lap?.selected != null && ` · Lap ${trace.lap.selected}`}</h4>
    {state?.isError ? <p role="alert">Could not load this trace.</p>
      : state?.isPending ? <p role="status">Loading trace…</p>
        : !channels.length && <p>Telemetry unavailable for this lap.</p>}
    {channels.length > 0 && <div className="telemetry-supporting">
      {channels.map(card => <div key={card.key}>
        <h5>{card.title}</h5>
        <TraceChart trace={trace} card={{ ...card, key: `${side}-${card.key}` }}
          selectedDriverColor={PAIR_COLORS[side]} isCardLoading={state.isFetching} />
      </div>)}
    </div>}
  </section>;
}
