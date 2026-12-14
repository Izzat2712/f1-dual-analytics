import React, { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { CartesianGrid, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis } from "recharts";
import { DriverAvatar, TeamLogo } from "../../shared/IdentityImages.jsx";
import InfoHint from "../../shared/InfoHint.jsx";
import { sourceLabel } from "../../shared/attribution.js";
import { colorForTeam } from "../../shared/chartColors.js";
import { driverCode } from "../../shared/formatting.js";
import { queries } from "../../shared/queries.js";
import SeasonDriverImage from "../driver-form/SeasonDriverImage.jsx";
import {
  compareStops, defaultPitMetric, filterStops, laneBreakdown, leaderboard, measured, metricLabels,
  pitSeconds, pitStopsError, selectedStop, timelineLaps,
} from "./pitStopsDisplay.js";
import { colorForCompound } from "./tyreStrategyDisplay.js";
import "./pitStops.css";

const views = { stops: "Individual stops", drivers: "Drivers", constructors: "Constructors" };
const sorts = { fastest: "Fastest individual stop", median: "Median recorded stop", iqr: "Consistency (IQR)" };
const stopSorts = { fastest: sorts.fastest, slowest: "Slowest recorded stop", lap: "Recorded lap" };
const interruptionLabels = { safety_car: "Safety car", virtual_safety_car: "Virtual safety car", red_flag: "Red flag" };

function stopLabel(stop) {
  return `${stop.driver} · ${stop.lap ? `Lap ${stop.lap}` : "Lap unavailable"}${stop.sequence ? ` · Stop ${stop.sequence}` : stop.timestamp ? ` · ${stop.timestamp}` : ""}`;
}

function StopOptions({ stops, metric }) {
  return stops.map(stop => <option key={stop.id} value={stop.id}>{stopLabel(stop)} · {measured(stop[metric])}</option>);
}

function Stopwatch({ stop, stops, metric, season, roundNo, onSelect }) {
  const value = stop[metric];
  return <section className="pits-panel pits-feature" aria-label="Featured pit stop" style={{ "--team": colorForTeam(stop.team, "#64748b", season) }}>
    <div className="pits-feature-head">
      <TeamLogo teamName={stop.team} season={season} roundNo={roundNo} />
      <div><h3>{stop.driver}</h3><span>{stop.team || "Constructor unavailable"}</span></div>
      {stop.driver_number && <strong className="pits-number">#{stop.driver_number}</strong>}
    </div>
    <div className="pits-feature-track">
      <SeasonDriverImage key={stop.driver} driver={stop.driver} constructor={stop.team} season={season} />
      <div className="pits-dial" aria-live="polite">
        <div className="pits-dial-readout" key={stop.id + metric}>
          <span>{metricLabels[metric]} · {stop.lap ? `Lap ${stop.lap}` : "Lap unavailable"}</span>
          <strong>{measured(value)}</strong>
          <small>{value ? `${pitSeconds(value.delta_to_fastest_s, value.delta_digits, true)} to session fastest`
            : "Timing unavailable"}</small>
        </div>
      </div>
    </div>
    <label>Featured stop<select value={stop.id} onChange={event => onSelect(event.target.value)}>
      <StopOptions stops={stops} metric={metric} />
    </select></label>
  </section>;
}

function Leaderboard({ data, stops, stop, metric, view, sort, onView, onSort, onSelect, season, roundNo }) {
  const rows = leaderboard(data, stops, metric, view, sort);
  return <section className="pits-panel">
    <h3>Leaderboard</h3>
    <div className="pits-controls">
      <label>Rank by<select value={view} onChange={e => onView(e.target.value)}>
        {Object.entries(views).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
      </select></label>
      <label>Sort by<select value={sort} onChange={e => onSort(e.target.value)}>
        {Object.entries(view === "stops" ? stopSorts : sorts).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
      </select></label>
    </div>
    <p className="pits-note">Session ranks · {view === "stops" ? sorts.fastest : sorts[sort]}</p>
    {view !== "stops" && sort === "iqr" && <p className="pits-note">Consistency needs {data.consistency_min_samples} timed stops.</p>}
    <ul className="pits-leaders">
      {rows.map(({ row, value, digits, rank, stopId }) => {
        const current = view === "stops" ? row.id === stop.id : view === "drivers" ? row.driver === stop.driver : row.team === stop.team;
        return <li key={row.id || row.driver || row.team}>
          <button type="button" aria-pressed={current} onClick={() => onSelect(stopId)}
            style={{ "--team": colorForTeam(row.team, "#64748b", season) }}>
            <span className="pits-rank">{rank ?? "—"}</span>
            <span className="pits-row-image">{view === "constructors"
              ? <TeamLogo teamName={row.team} season={season} roundNo={roundNo} />
              : <DriverAvatar driverName={row.driver} season={season} roundNo={roundNo} />}</span>
            <span><strong>{row.driver || row.team}</strong>
              <small>{view === "stops" ? `${row.lap ? `Lap ${row.lap}` : "Lap unavailable"} · ${row.team || "Unknown constructor"}`
                : `${row[metric].valid_count} / ${row[metric].recorded_count} timed`}</small></span>
            <strong className="pits-time">{pitSeconds(value, digits)}</strong>
          </button>
        </li>;
      })}
    </ul>
    {!rows.length && <p className="pits-note">No constructors match these filters.</p>}
  </section>;
}

function Distribution({ data, stops, metric, view }) {
  const group = view === "drivers" ? "driver" : "team";
  const entities = data[view === "drivers" ? "drivers" : "constructors"].filter(row => stops.some(stop => stop[group] === row[group]));
  const timed = entities.filter(row => row[metric].valid_count);
  const points = timed.flatMap((row, y) => data.stops
    .filter(stop => stop[group] === row[group] && stop[metric])
    .map(stop => ({ y, x: stop[metric].seconds, text: `${stopLabel(stop)} · ${measured(stop[metric])}` })));
  const markers = (stat, label) => timed.map((row, y) => ({
    y, x: row[metric][stat], text: `${row[group]} · ${label} ${pitSeconds(row[metric][stat], row[metric].digits)}`,
  }));
  return <section className="pits-panel pits-distribution">
    <h3>{view === "drivers" ? "Driver" : "Constructor"} stop distribution
      <InfoHint label="About consistency"
        content={`A smaller interquartile range means the middle half of the timed stops is closer together. Rankings require ${data.consistency_min_samples} timed stops.`} />
    </h3>
    {timed.length ? <>
      <p className="pits-note">● Recorded stop · △ Fastest · ◆ Median · Session samples in seconds</p>
      <div className="pits-chart-scroll">
        <ResponsiveContainer width="100%" height={Math.max(150, timed.length * 34 + 40)}>
          <ScatterChart margin={{ left: 1, right: 24, top: 12, bottom: 4 }}>
            <CartesianGrid horizontal={false} stroke="#475569" strokeDasharray="3 5" />
            <XAxis dataKey="x" type="number" domain={[0, "auto"]} tick={{ fill: "currentColor", fontSize: 11 }} />
            <YAxis dataKey="y" type="number" domain={[-0.5, timed.length - 0.5]} ticks={timed.map((_, index) => index)}
              tickFormatter={index => group === "driver" ? driverCode(timed[index][group]) : timed[index][group]}
              width={group === "driver" ? 38 : 90} tick={{ fill: "currentColor", fontSize: 11 }} />
            <Tooltip content={({ payload }) => payload?.[0]?.payload?.text
              ? <span className="pits-tooltip">{payload[0].payload.text}</span> : null} />
            <Scatter data={points} fill="#94a3b8" isAnimationActive={false} />
            <Scatter data={markers("fastest_s", "Fastest")} fill="#6ee7b7" shape="triangle" isAnimationActive={false} />
            <Scatter data={markers("median_s", "Median")} fill="#facc15" shape="diamond" isAnimationActive={false} />
          </ScatterChart>
        </ResponsiveContainer>
      </div>
      <ul className="pits-samples">{timed.map(row => <li key={row[group]}>
        {row[group]} · {row[metric].valid_count}/{row[metric].recorded_count} timed
        {row[metric].iqr_s == null ? " · Too few for consistency" : ` · IQR ${pitSeconds(row[metric].iqr_s, row[metric].digits)}`}
      </li>)}</ul>
    </> : <p className="pits-note">No comparable timings match these filters.</p>}
  </section>;
}

function Compounds({ tyres }) {
  if (!tyres) return null;
  return <span className="pits-tyres">{[tyres.before, tyres.after].map((compound, index) =>
    <span key={index} title={compound} className="pits-compound" style={{ "--compound": colorForCompound(compound) }}>{compound}</span>)}</span>;
}

function Timeline({ stops, stop, metric, lastLap, season, onSelect }) {
  const laps = timelineLaps(stops);
  return <section className="pits-panel">
    <h3>Recorded stop timeline</h3>
    {laps.length ? <><div className="pits-track-overview" aria-hidden="true">
      {laps.map(([lap]) => <i key={lap} data-current={lap === stop.lap}
        style={{ left: `${100 * (lap - 0.5) / lastLap}%` }} />)}
    </div>
    <div className="pits-track-axis"><span>Lap 1</span><span>Last recorded visit · Lap {lastLap}</span></div>
    <div className="pits-laps">
      {laps.map(([lap, visits]) => <div key={lap} className="pits-lap">
        <h4>Lap {lap}</h4>
        {visits.map(visit => <button type="button" key={visit.id} aria-pressed={visit.id === stop.id}
          onClick={() => onSelect(visit.id)} aria-label={`${stopLabel(visit)}, ${measured(visit[metric])}`}
          style={{ "--team": colorForTeam(visit.team, "#64748b", season) }}>
          <strong>{driverCode(visit.driver)}</strong><span>{measured(visit[metric])}</span><Compounds tyres={visit.tyres} />
        </button>)}
      </div>)}
    </div></> : <p className="pits-note">No recorded lap references match these filters.</p>}
  </section>;
}

function Inspector({ stop, allStops, metric, comparison, onCompare }) {
  const breakdown = laneBreakdown(stop);
  const other = allStops.find(row => row.id === comparison);
  const delta = compareStops(stop, other, metric);
  return <section className="pits-panel">
    <h3>Selected stop</h3>
    <dl className="pits-details" aria-live="polite">
      <div><dt>Driver</dt><dd>{stop.driver}</dd></div>
      <div><dt>Constructor</dt><dd>{stop.team || "Unavailable"}</dd></div>
      <div><dt>Lap and stop</dt><dd>{stop.lap ? `Lap ${stop.lap}` : "Lap unavailable"}{stop.sequence ? ` · Stop ${stop.sequence}` : ""}</dd></div>
      <div><dt>Stationary</dt><dd>{measured(stop.stationary)}</dd></div>
      <div><dt>Pit lane</dt><dd>{measured(stop.lane)}</dd></div>
      <div><dt>Recorded time</dt><dd>{stop.timestamp_kind === "utc"
        ? `${stop.timestamp.replace("T", " ").replace("+00:00", "")} UTC`
        : stop.timestamp || "Unavailable"}</dd></div>
      <div><dt>Adjacent stints</dt><dd>{stop.tyres
        ? <><Compounds tyres={stop.tyres} /> Laps {stop.tyres.stint_end_lap} / {stop.tyres.next_stint_start_lap}</>
        : "Context unavailable"}</dd></div>
      <div><dt>Recorded interruption</dt><dd>{stop.interruptions?.map(row => interruptionLabels[row.kind]).join(", ")
        || "Context unavailable"}</dd></div>
    </dl>
    {breakdown && <div className="pits-breakdown">
      <div className="pits-breakdown-bar" aria-hidden="true"><span style={{ width: `${breakdown.stationaryPercent}%` }} /></div>
      <div><span>Stationary {measured(stop.stationary)}</span><span>Remaining lane time {breakdown.remainder}</span></div>
    </div>}
    <label>Compare with another stop<select value={other?.id !== stop.id && other?.[metric] ? comparison : ""} onChange={e => onCompare(e.target.value)}>
      <option value="">Select a stop</option><StopOptions stops={allStops.filter(row => row.id !== stop.id && row[metric])} metric={metric} />
    </select></label>
    {other && other.id !== stop.id && <p className="pits-note" aria-live="polite">
      Selected minus comparison · {delta ? pitSeconds(delta.seconds, delta.digits, true) : "Comparable timing unavailable"}
    </p>}
  </section>;
}

function Dashboard({ data, season, roundNo }) {
  const [metricChoice, setMetric] = useState(null);
  const [view, setView] = useState("stops");
  const [summarySort, setSummarySort] = useState("median");
  const [stopSort, setStopSort] = useState("fastest");
  const [driver, setDriver] = useState("");
  const [team, setTeam] = useState("");
  const [id, setId] = useState(null);
  const [comparison, setComparison] = useState("");
  const metric = metricChoice || defaultPitMetric(data.availability);
  const stops = filterStops(data.stops, driver, team);
  const stop = selectedStop(stops, id, metric);
  const officialResults = Number(season) >= 2021 && Number(season) <= 2026
    ? `https://www.formula1.com/en/results/${season}/awards/fastest-pit-stops`
    : "https://inmotion.dhl/en/formula-1/fastest-pit-stop-award/overview";

  return <div className="pits-workspace">
    <header className="pits-panel">
      <h2>Pit Stops</h2>
      <p className="pits-note">
        {sourceLabel(data.source)} · {data.recorded_stop_count} recorded stops ·{" "}
        <a href={officialResults} target="_blank" rel="noopener noreferrer">Official DHL results</a>
      </p>
      <div className="pits-controls">
        <div className="session-tabbar" role="group" aria-label="Pit stop measurement">
          {Object.entries(metricLabels).map(([key, label]) => <button type="button" key={key}
            className={metric === key ? "active" : ""} aria-pressed={metric === key} onClick={() => setMetric(key)}>{label}</button>)}
          <InfoHint label="About pit timing" content="Stationary times are recorded by the listed provider and may differ from official DHL tyre-change times. Pit-lane duration measures elapsed time through the lane. Total race-time loss requires a separate comparison." />
        </div>
        <label>Driver<select value={driver} onChange={e => { setDriver(e.target.value); setTeam(""); }}>
          <option value="">All drivers</option>
          {data.drivers.map(row => <option key={row.driver}>{row.driver}</option>)}
        </select></label>
        <label>Constructor<select value={team} onChange={e => { setTeam(e.target.value); setDriver(""); }}>
          <option value="">All constructors</option>
          {data.constructors.map(row => <option key={row.team}>{row.team}</option>)}
        </select></label>
      </div>
      <p className="pits-note">
        {stops.filter(row => row[metric]).length} / {stops.length} timed for {metricLabels[metric].toLowerCase()}
        {!data.availability[metric] && " · Timing unavailable for this session"}
      </p>
      {data.limitations.map(message => <p key={message} className="pits-note">{message}</p>)}
    </header>
    {stop && <>
      <div className="pits-grid">
        <Stopwatch {...{ stop, stops, metric, season, roundNo }} onSelect={setId} />
        <Leaderboard {...{ data, stops, stop, metric, view, season, roundNo }}
          sort={view === "stops" ? stopSort : summarySort} onView={setView}
          onSort={view === "stops" ? setStopSort : setSummarySort} onSelect={setId} />
      </div>
      <Distribution {...{ data, stops, metric, view }} />
      <Timeline {...{ stops, stop, metric, season }} lastLap={Math.max(...data.stops.map(row => row.lap))} onSelect={setId} />
      <Inspector {...{ stop, metric, comparison }} allStops={data.stops} onCompare={setComparison} />
      <details className="pits-panel">
        <summary>Recorded stop details</summary>
        <div className="pits-table-scroll"><table>
          <thead><tr><th>Lap</th><th>Driver</th><th>Constructor</th><th>Stationary</th><th>Pit lane</th></tr></thead>
          <tbody>{stops.map(row => <tr key={row.id}>
            <td>{row.lap ?? "—"}</td><td><button type="button" aria-pressed={row.id === stop.id} onClick={() => setId(row.id)}>{row.driver}</button></td>
            <td>{row.team || "—"}</td><td>{measured(row.stationary)}</td><td>{measured(row.lane)}</td>
          </tr>)}</tbody>
        </table></div>
      </details>
    </>}
  </div>;
}

export default function PitStops({ season, roundNo, session, active }) {
  const result = useQuery(queries.pitStops(season, roundNo, session, active));
  if (result.isPending) return <p role="status">Loading Pit Stops…</p>;
  if (!result.data) return <p role="status">{pitStopsError(result.error)}</p>;
  return <Dashboard data={result.data} season={season} roundNo={roundNo} />;
}
