import React, { useState } from "react";
import { useIsFetching, useQueryClient } from "@tanstack/react-query";
import { channelNames, channelsForSeason, formatValue, gearLabel } from "./channelDisplay.js";
import { PAIR_COLORS } from "./comparisonDisplay.js";
import { LIMIT, cachedContext, candidates, comparable, distribution, loadSample, sampleRows, summarize } from "./driverProfile.js";
import "./driverProfiles.css";

const seconds = value => formatValue(value, "s");
const targets = { charts: "Charts", channels: "Channels", sectors: "Sectors", replay: "Replay" };
const bands = { brake: ["on"], throttle: ["full", "partial", "off"], drs: ["active"] };

export default function DriverProfiles({ season, roundNo, session, entries, samples, setSamples, inspect }) {
  const client = useQueryClient();
  const busy = useIsFetching({ queryKey: ["trace", season, roundNo, session],
    predicate: query => query.queryKey.at(-1) === "channels" }) > 0;
  const [metric, setMetric] = useState("brake");
  const [focus, setFocus] = useState({});
  const lanes = entries.map((entry, index) => {
    const side = index ? "b" : "a";
    const driver = entry?.driver;
    const context = cachedContext(client, [season, roundNo, session], driver);
    const rows = sampleRows(samples, driver, context);
    const loaded = rows.filter(row => row.data);
    const selected = loaded.find(row => row.data === focus[side]);
    const data = (selected ? [selected] : loaded).map(row => row.data);
    return { entry, side, driver, rows, loaded, selected, data, options: candidates(entry, samples, context),
      choose: value => setFocus(current => ({ ...current, [side]: value })) };
  });

  async function add(lane, lap) {
    if (busy || !lane.options.includes(lap)) return;
    const item = { driver: lane.driver, lap, pending: true };
    lane.choose(null);
    setSamples(items => [...items.filter(row => entries.some(e => e?.driver === row.driver)), item]);
    const data = await loadSample(client, [season, roundNo, session], { driver: lane.driver, lap }).catch(() => null);
    setSamples(items => items.map(row => row === item ? { ...item, data, pending: false } : row));
  }

  const [a, b] = lanes;
  const paired = comparable(a.data, b.data, metric);
  const sameTeam = a.entry?.team && a.entry.team === b.entry?.team && a.driver !== b.driver;
  const both = Boolean(a.data.length && b.data.length);
  const sameKey = both && a.data[0].lap.session_key === b.data[0].lap.session_key;
  return <div className="driver-samples">
    <div className="small">Manual sample · {season} {session} · Up to {LIMIT} laps per driver, in catalog order.
      Opening laps and cached exclusions are omitted. Each load checks timing and pit evidence.</div>
    <div className="telemetry-lineup">
      {lanes.map(lane => <section className="card sample-lane" key={lane.side} style={{ "--ink": PAIR_COLORS[lane.side] }}>
        <strong>{lane.side.toUpperCase()} · {lane.driver || "Choose a driver above"}</strong>
        {lane.driver && <>
          <div className="sample-actions">
            <LapPicker key={lane.driver} lane={lane} add={add} pending={busy || samples.some(row => row.pending)} />
            <button className="chip" aria-pressed={!lane.selected} onClick={() => lane.choose(null)}>
              All · {lane.loaded.length}/{lane.rows.length} loaded
            </button>
          </div>
          {lane.rows.map(row => <div className="sample-actions" key={row.lap}>
            <button className="chip" disabled={!row.data} aria-pressed={lane.selected === row}
              onClick={() => lane.choose(row.data)}>L{row.lap}</button>
            <span className="small" role="status">{row.pending ? "Loading…" : row.data ?
              [seconds(row.data.lap.recorded_lap_s), row.info.compound, row.info.stint != null && `Stint ${row.info.stint}`,
                row.info.age != null && `Age ${row.info.age} laps`, row.data.lap.eligibility.conditions,
                row.data.lap.eligibility.representative ? "Representative" : "Timing only"].filter(Boolean).join(" · ")
              : "Unavailable or excluded"}</span>
            {!row.pending && <button className="chip" aria-label={`Remove ${lane.driver} lap ${row.lap}`}
              onClick={() => setSamples(items => items.filter(item => item.driver !== lane.driver || item.lap !== row.lap))}>×</button>}
          </div>)}
          {lane.selected && <div className="sample-actions">Open L{lane.selected.lap}
            {Object.entries(targets).map(([key, label]) => <button key={key} className="chip"
              onClick={() => inspect(lane.side, lane.driver, lane.selected.lap, key)}>{label}</button>)}
          </div>}
        </>}
      </section>)}
    </div>
    <div className="small">Timing only can include unknown pit, track or weather conditions. Representative requires positive evidence.
      Tyres shown when cached. Fuel, traffic and tyre effects remain unadjusted.</div>
    {lanes.some(lane => lane.data.length) && <>
      <div className="telemetry-views" role="group" aria-label="Profile measurement">
        {channelsForSeason(season).map(key => <button key={key} className="chip" aria-pressed={metric === key}
          onClick={() => setMetric(key)}>{channelNames[key]}</button>)}
      </div>
      <div className="small">{sameKey ? "Same session · " : both ? "Session mismatch · " : ""}
        {sameTeam && "Same constructor · "}{paired ? "Matched channel coverage" : "Independent summaries only"}
        {" · "}Select a lap to inspect it. Exposure and counts are descriptive.</div>
      <div className="telemetry-lineup">
        {lanes.map(({ side, driver, data, selected }) => <section key={side} className="card sample-lane" style={{ "--ink": PAIR_COLORS[side] }}>
          <strong>{side.toUpperCase()} · {driver} {selected ? `· L${selected.lap}` : `· ${data.length} laps`}</strong>
          {!!data.length && <>
            <Exposure {...{ metric, data }} showBars={paired || !both} />
            <Timing data={data} />
          </>}
        </section>)}
      </div>
    </>}
  </div>;
}

function LapPicker({ lane, add, pending }) {
  const [choice, setChoice] = useState(null);
  const lap = lane.options.includes(choice) ? choice : "";
  return <>
    <select aria-label={`Sample lap for ${lane.driver} ${lane.side}`} value={lap} disabled={!lane.options.length}
      onChange={event => setChoice(Number(event.target.value))}>
      <option value="">{lane.options.length ? "Choose lap" : pending
        ? "Loading…" : lane.rows.length === LIMIT ? "Sample full" : "No candidates"}</option>
      {lane.options.map(value => <option key={value} value={value}>Lap {value}</option>)}
    </select>
    <button className="chip" disabled={pending || !lap} onClick={() => {
      setChoice(null);
      add(lane, lap);
    }}>Load</button>
  </>;
}

function Exposure({ metric, data, showBars }) {
  const summary = summarize(data, metric);
  if (!summary) return <p>{channelNames[metric]} unavailable or incompatible</p>;
  const { valid, n, count, pct } = summary;
  const states = bands[metric] ?? Array.from({ length: 9 }, (_, i) => i);
  return <>
    <div className="telemetry-profile-time">{metric === "gear" ? `${formatValue(count)} shifts`
      : `${pct(states[0]).toFixed(1)}% ${metric === "throttle" ? "full" : metric === "brake" ? "applied" : "open"}`}</div>
    <div className="small">{n}/{data.length} laps · {seconds(valid)} covered
      {data.some(row => !row.channels[metric]?.complete) && " · Partial coverage"}
      {metric === "brake" && ` · ${formatValue(count)} observed applications`}</div>
    {states.map(state => <div key={state} className="sample-band">
      <span>{metric === "gear" ? gearLabel(state) : state}</span>
      <span>{seconds(summary.seconds[state] ?? 0)} · {pct(state).toFixed(1)}%</span>
      {(showBars || metric === "gear") && <i><b style={{ width: `${Math.min(100, pct(state))}%` }} /></i>}
    </div>)}
  </>;
}

function Timing({ data }) {
  const readings = data.reduce((sum, row) => sum + (row.lap.coverage?.channel_counts?.speed ?? 0), 0);
  const speed = ["min", "avg", "max"].map(key => distribution(data.map(row => row.lap.speed_kmh?.[key])));
  return <>
    <h4>Speed · km/h</h4>
    <div>{speed[1] ? speed.map(stat => formatValue(stat?.median)).join(" / ") : "Unavailable"}</div>
    <div className="small">Median lap min / sample mean / max · {speed[1]?.n ?? 0}/{data.length} laps · {readings} readings</div>
    <h4>Recorded timing · seconds</h4>
    {["Lap", "S1", "S2", "S3"].map((label, index) => {
      const values = data.map(row => index ? row.sectors[index - 1] : row.lap.recorded_lap_s);
      const stats = distribution(values);
      if (!stats) return <div key={label} className="small">{label} unavailable</div>;
      const { median, min, max, n, iqr } = stats;
      return <div key={label} className="sample-timing">
        <b>{label} · {seconds(median)}</b>
        {n > 1 && <>
          <div className="sample-strip">{values.map((v, i) => Number.isFinite(v) &&
            <i key={i} title={`L${data[i].lap.selected_lap} · ${seconds(v)}`}
              style={{ left: `${max === min ? 50 : (v - min) * 100 / (max - min)}%` }} />)}</div>
          <span className="small">{min}–{max} s · {n} laps {iqr != null && `· IQR ${seconds(iqr)}`}</span>
        </>}
        {n === 1 && " · 1 lap"}
      </div>;
    })}
    <div className="small">Median and local range · IQR requires five timings.</div>
  </>;
}
