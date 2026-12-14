import React, { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { CartesianGrid, Cell, Line, LineChart, Pie, PieChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { driverPhotoSlug, TeamLogo } from "../../shared/IdentityImages.jsx";
import { colorForPowerUnit, colorForTeam } from "../../shared/chartColors.js";
import { queries } from "../../shared/queries.js";
import { sourceLabel } from "../../shared/attribution.js";
import SeasonDriverImage from "../driver-form/SeasonDriverImage.jsx";
import { teammateRaceNumber } from "../driver-form/teammateIdentity.js";
import {
  OUTCOMES, buildProgression, entityName, filterObservations, formatRate, prepareTimeline,
  reliabilityError, selectEntity, sortLeaderboard,
} from "./reliabilityDisplay.js";
import "./reliability.css";

const VIEWS = { constructors: "Constructors", drivers: "Drivers", power_units: "Power units" };
const METRICS = {
  finish_rate: "Supported finish rate", retirements: "Reported retirements",
  mechanical_retirements: "Recorded mechanical retirements", observed_mechanical_rate: "Observed mechanical rate",
};

function distribution(summary) {
  return Object.entries(OUTCOMES).flatMap(([key, style]) => {
    const count = summary.outcomes[key];
    return count ? [{ key, count, ...style }] : [];
  });
}

function FinishCoverage({ summary }) {
  const { finish_rate_starts: counted, unknown_starts: unknown } = summary.coverage;
  return <span>{summary.finishes} finishes / {counted} starts with known outcomes
    {(unknown > 0 || counted !== summary.starts) && (
      <> · partial coverage ({summary.starts} supported starts, {unknown} uncertain)</>
    )}</span>;
}

function CauseCoverage({ summary }) {
  return <span>{summary.retirements
    ? `${summary.coverage.known_retirement_causes} of ${summary.retirements} causes reported (${formatRate(summary.coverage.cause_coverage)})`
    : "No reported retirements"}</span>;
}

function SeasonOverview({ data }) {
  const { overall } = data;
  const indicators = [
    ["Supported finish rate", formatRate(overall.finish_rate), <FinishCoverage summary={overall} />],
    ["Reported retirements", overall.retirements, `Across ${overall.starts} supported starts`],
    ["Recorded mechanical", overall.mechanical_retirements, "Based on explicit causes"],
    ["Unknown retirement causes", overall.outcomes.unknown_retirement, <CauseCoverage summary={overall} />],
  ];
  return (
    <section className="card reliability-hero" aria-labelledby="reliability-title">
      <p className="reliability-kicker">{data.season} season · Race only</p>
      <h2 id="reliability-title">Season reliability</h2>
      <div className="reliability-indicators">
        {indicators.map(([label, value, detail]) => (
          <div key={label}>
            <span>{label}</span><strong>{value}</strong><small>{detail}</small>
          </div>
        ))}
      </div>
      <p className="small">{overall.entries} recorded entries · {sourceLabel(data.source)}
        {data.generated_from && <> · {sourceLabel(data.generated_from === "https://api.jolpi.ca/ergast/f1" ? "jolpica" : data.generated_from)}</>}
      </p>
    </section>
  );
}

function Identity({ name, view, season, constructor, round, large = false }) {
  const team = view === "constructors" ? name : constructor;
  const label = entityName(name, view);
  const color = view === "power_units" ? colorForPowerUnit(name, 0) : colorForTeam(team, "#8190ad", season);
  const number = view === "drivers" && name ? teammateRaceNumber(driverPhotoSlug(name), season, team) : null;
  return (
    <span className={`reliability-identity${large ? " reliability-identity-large" : ""}`} style={{ "--entity-color": color }}>
      <span className="reliability-emblem" aria-hidden="true">
        {view === "drivers" && name && team
          ? <SeasonDriverImage key={`${season}/${team}/${name}`} driver={name} season={season} constructor={team} portraitOnly={!large} />
          : view === "constructors" && name ? <TeamLogo key={`${name}/${round}`} teamName={name} season={season} roundNo={round} />
            : <span>{view === "power_units" && name ? name.slice(0, 3).toUpperCase() : "—"}</span>}
      </span>
      <span className="reliability-name">
        <strong>{label}</strong>
        {view === "drivers" && <small>{[number && `#${number}`, team].filter(Boolean).join(" · ") || "Constructor unresolved"}</small>}
        {view === "power_units" && <small>Power unit</small>}
      </span>
    </span>
  );
}

function Leaderboard({ data, view, setView, metric, setMetric, rows, selected, select, category, latestEntries }) {
  return (
    <section className="card reliability-section" aria-labelledby="reliability-leaderboard">
      <h3 id="reliability-leaderboard">Reliability leaderboard</h3>
      <div className="reliability-controls">
        <div className="reliability-controls" role="group" aria-label="Analysis view">
          {Object.entries(VIEWS).map(([key, label]) => (
            <button type="button" key={key} aria-pressed={view === key} onClick={() => setView(key)}>{label}</button>
          ))}
        </div>
        <label>Sort by <select value={metric} onChange={event => setMetric(event.target.value)}>
          {Object.entries(METRICS).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
        </select></label>
      </div>
      <ul className="reliability-board" aria-label={VIEWS[view]}>
        {rows.map(row => {
          const entry = latestEntries.get(row.name);
          const outcomes = distribution(row);
          const metricValue = metric.endsWith("_rate") ? formatRate(row[metric]) : row[metric];
          const partial = row.coverage.unknown_starts > 0 || row.coverage.finish_rate_starts !== row.starts;
          return (
            <li key={JSON.stringify(row.name)}>
              <button type="button" aria-pressed={selected === row} onClick={() => select(row.name)}>
                <Identity name={row.name} view={view} season={data.season} constructor={entry?.constructor} round={entry?.round} />
                <span className="reliability-board-outcomes">
                  <span className="reliability-stack" role="img" aria-label={outcomes.map(item => `${item.count} ${item.label}`).join(", ")}>
                    {outcomes.map(item => (
                      <span key={item.key} title={`${item.label} · ${item.count}`}
                        style={{ flexGrow: item.count, backgroundColor: item.color, opacity: category && category !== item.key ? 0.27 : 1 }} />
                    ))}
                  </span>
                  <small>{row.entries} entries · {row.starts} starts · {row.coverage.known_retirement_causes}/{row.retirements} causes</small>
                </span>
                <span className="reliability-board-metric">
                  <strong>{metricValue}</strong>
                  <small>{metric === "finish_rate" ? `${row.finishes}/${row.coverage.finish_rate_starts} known${partial ? " · partial" : ""}`
                    : metric === "observed_mechanical_rate" ? `${row.mechanical_retirements}/${row.starts} starts` : METRICS[metric]}</small>
                </span>
              </button>
            </li>
          );
        })}
      </ul>
    </section>
  );
}

function Profile({ selected, view, season, identity, category, onCategory }) {
  const outcomes = distribution(selected);
  return (
    <section className="card reliability-section reliability-profile" aria-label="Selected reliability profile">
      <div>
        <Identity name={selected.name} view={view} season={season} constructor={identity?.constructor} round={identity?.round} large />
        <p><strong>{formatRate(selected.finish_rate)}</strong> supported finish rate<br />
          <small><FinishCoverage summary={selected} /></small></p>
        <p><strong>{formatRate(selected.observed_mechanical_rate)}</strong> observed mechanical rate<br />
          <small>{selected.mechanical_retirements} recorded mechanical retirements / {selected.starts} supported starts<br />
            <CauseCoverage summary={selected} /></small></p>
        {view === "power_units" && (
          <p><strong>{selected.power_unit_failures}</strong> reported engine, turbo or power-unit failures<br />
            <small>{selected.electrical_retirements} electrical retirements with subsystem unresolved</small></p>
        )}
      </div>
      <div className="reliability-donut">
        <ResponsiveContainer width="100%" height={185}>
          <PieChart>
            <Pie data={outcomes} dataKey="count" nameKey="label" innerRadius={55} outerRadius={82}
              isAnimationActive={false} stroke="#111725" onClick={item => onCategory(item.key)}>
              {outcomes.map(item => (
                <Cell key={item.key} fill={item.color} opacity={category && category !== item.key ? 0.25 : 1} />
              ))}
            </Pie>
            <Tooltip contentStyle={{ backgroundColor: "#172031", borderColor: "#65718a" }}
              itemStyle={{ color: "#f5f7ff" }} />
          </PieChart>
        </ResponsiveContainer>
        <span className="reliability-donut-total"><strong>{selected.entries}</strong><small>entries</small></span>
      </div>
      <div className="reliability-categories" role="group" aria-label="Filter by race outcome">
        <button type="button" aria-pressed={!category} onClick={() => onCategory(null)}>All outcomes</button>
        {Object.entries(OUTCOMES).map(([key, item]) => (
          <button type="button" key={key} aria-pressed={category === key} onClick={() => onCategory(key)}
            style={{ "--outcome-color": item.color }}>
            <span className="reliability-code">{item.code}</span><span>{item.label}</span><strong>{selected.outcomes[key]}</strong>
          </button>
        ))}
      </div>
    </section>
  );
}

function RaceEvidence({ entry }) {
  return (
    <>
      <strong>{entry.driver ?? "Unresolved driver"}</strong> · {entry.constructor ?? "Unresolved constructor"}
      <span>{OUTCOMES[entry.outcome].label} · {entry.status || "No recorded status"}
        {entry.time && !["+-", "-", entry.status].includes(entry.time) && <> · Result time field {entry.time}</>}
        {entry.started === null && " · Start uncertain"}</span>
    </>
  );
}

function Timeline({ timeline, category, focus, onFocus }) {
  const active = timeline.events.find(event => event.round === focus.round);
  const selectedEntry = active?.byLane.get(focus.lane);
  const details = selectedEntry ? [selectedEntry] : filterObservations(active?.entries ?? [], category);
  return (
    <section className="card reliability-section" aria-labelledby="reliability-timeline">
      <div className="reliability-controls">
        <h3 id="reliability-timeline">Race outcome timeline</h3>
        <button type="button" disabled={!active} onClick={() => onFocus({})}>Clear round selection</button>
      </div>
      <p className="small">Choose a round or result to inspect the race record. A dash marks an absent entry.</p>
      <div className="reliability-matrix-scroll" tabIndex={0} role="region" aria-label="Race outcome matrix">
        <table className="reliability-matrix">
          <thead>
            <tr><th scope="col">Driver / constructor</th>
              {timeline.events.map(event => (
                <th scope="col" key={event.round}>
                  <button type="button" title={event.race} aria-label={`Round ${event.round}, ${event.race}`}
                    aria-pressed={focus.round === event.round && !focus.lane}
                    onClick={() => onFocus({ round: event.round })}>R{event.round}</button>
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {timeline.lanes.map(lane => (
              <tr key={lane.key}>
                <th scope="row">{lane.driver ?? "Unresolved driver"}<small>{lane.constructor ?? "Unresolved constructor"}</small></th>
                {timeline.events.map(event => {
                  const entry = event.byLane.get(lane.key);
                  if (!entry) return <td key={event.round}><span title="No recorded entry">—</span></td>;
                  const outcome = OUTCOMES[entry.outcome];
                  return (
                    <td key={event.round}>
                      <button type="button" className="reliability-code" style={{ "--outcome-color": outcome.color }}
                        data-muted={Boolean(category && category !== entry.outcome)}
                        title={entry.status || outcome.label}
                        aria-label={`Round ${event.round}, ${lane.driver ?? "unresolved driver"}, ${outcome.label}`}
                        aria-pressed={focus.round === event.round && focus.lane === lane.key}
                        onClick={() => onFocus({ round: event.round, lane: lane.key }, entry.outcome)}>{outcome.code}</button>
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {active && (
        <div className="reliability-round-note" aria-live="polite">
          <h4>Round {active.round} · {active.race}</h4>
          <p className="small">{[active.track?.name, active.track?.country, active.date].filter(Boolean).join(" · ")}</p>
          {details.length
            ? <ul>{details.map((entry, index) => <li key={index}><RaceEvidence entry={entry} /></li>)}</ul>
            : <p>{active.entries.length ? "No results match this outcome in the selected round." : "No recorded entries for this selection in the round."}</p>}
        </div>
      )}
    </section>
  );
}

function Progression({ timeline, selected, category, focus }) {
  const points = buildProgression(timeline.events, category);
  const label = category ? OUTCOMES[category].label : "Reported retirements";
  const details = timeline.events
    .filter(event => !focus.round || focus.round === event.round)
    .flatMap(event => filterObservations(event.entries, category).map(entry => ({ event, entry })));
  return (
    <section className="card reliability-section" aria-labelledby="reliability-progression">
      <h3 id="reliability-progression">Season progression</h3>
      <p>{label} · cumulative race count</p>
      <p className="small"><FinishCoverage summary={selected} /> · <CauseCoverage summary={selected} /></p>
      <ResponsiveContainer width="100%" height={228}>
        <LineChart data={points} accessibilityLayer margin={{ left: 0, right: 16, top: 8 }}>
          <CartesianGrid stroke="#344057" vertical={false} />
          <XAxis dataKey="round" tickFormatter={round => `R${round}`} stroke="#b6c3da" minTickGap={16} />
          <YAxis allowDecimals={false} width={36} stroke="#b6c3da" />
          <Tooltip content={({ active, payload }) => {
            const point = payload?.[0]?.payload;
            return active && point && (
              <div className="reliability-tooltip">
                <strong>R{point.round} · {point.race}</strong>
                <span>{label} to date · {point.total}</span>
                <span>{point.starts} supported starts to date · {point.observed} entries this round</span>
              </div>
            );
          }} />
          {focus.round && <ReferenceLine x={focus.round} stroke="#e9eef9" strokeDasharray="4 4" />}
          <Line type="stepAfter" dataKey="total" dot={false} stroke={OUTCOMES[category]?.color ?? "#ff797d"}
            strokeWidth={3} isAnimationActive={false} />
        </LineChart>
      </ResponsiveContainer>
      <details className="reliability-details">
        <summary>Recorded race results ({details.length})</summary>
        <div className="table-scroll" tabIndex={0} role="region" aria-label="Recorded race results">
          <table>
            <thead><tr><th>Round / circuit</th><th>Driver / constructor</th><th>Outcome</th><th>Original status</th><th>Start</th></tr></thead>
            <tbody>
              {details.map(({ event, entry }, index) => (
                <tr key={index}>
                  <td>R{event.round} · {event.race}<br /><small>{event.track?.name}</small></td>
                  <td>{entry.driver ?? "Unresolved driver"}<br /><small>{entry.constructor ?? "Unresolved constructor"}</small></td>
                  <td>{OUTCOMES[entry.outcome].label}</td>
                  <td>{entry.status || "—"}</td>
                  <td>{entry.started === null ? "Uncertain" : entry.started ? "Supported" : "No start"}</td>
                </tr>
              ))}
              {!details.length && <tr><td colSpan={5}>No matching race results.</td></tr>}
            </tbody>
          </table>
        </div>
      </details>
    </section>
  );
}

function Dashboard({ data }) {
  const [view, setView] = useState("constructors");
  const [metric, setMetric] = useState("finish_rate");
  const [choices, setChoices] = useState({});
  const [category, setCategory] = useState(null);
  const [focus, setFocus] = useState({});
  const rows = useMemo(() => sortLeaderboard(data[view], view, metric), [data, view, metric]);
  const selected = selectEntity(rows, choices[view]);
  const latestEntries = useMemo(() => {
    const entries = new Map();
    const field = { drivers: "driver", constructors: "constructor", power_units: "power_unit" }[view];
    for (const event of data.rounds) {
      for (const entry of event.entries) entries.set(entry[field], { ...entry, round: event.round });
    }
    return entries;
  }, [data, view]);
  const timeline = useMemo(() => prepareTimeline(data.rounds, view, selected?.name), [data, view, selected?.name]);
  const activeRound = timeline.events.find(event => event.round === focus.round);
  const roundIdentity = activeRound?.byLane.get(focus.lane) ?? activeRound?.entries[0];
  const identity = roundIdentity ? { ...roundIdentity, round: activeRound.round } : latestEntries.get(selected?.name);

  function highlight(next) {
    setCategory(current => current === next ? null : next);
    setFocus(current => ({ round: current.round }));
  }

  return (
    <div className="reliability-dashboard">
      <SeasonOverview data={data} />
      <Leaderboard data={data} view={view} setView={next => { setView(next); setFocus({}); }}
        metric={metric} setMetric={next => { if (selected) setChoices({ ...choices, [view]: selected.name }); setMetric(next); }}
        rows={rows} selected={selected} select={name => { setChoices({ ...choices, [view]: name }); setFocus({}); }}
        category={category} latestEntries={latestEntries} />
      {selected && <>
        <Profile selected={selected} view={view} season={data.season} identity={identity} category={category} onCategory={highlight} />
        <Timeline timeline={timeline} category={category} focus={focus} onFocus={(next, outcome) => {
          setFocus(next);
          if (category && outcome && category !== outcome) setCategory(outcome);
        }} />
        <Progression timeline={timeline} selected={selected} category={category} focus={focus} />
      </>}
      <details className="card reliability-section reliability-method">
        <summary>Methodology and coverage</summary>
        <ul>{data.warnings.map(warning => <li key={warning}>{warning}</li>)}</ul>
        <p>Stacked bars show shares of recorded entries. The observed mechanical rate divides recorded mechanical retirements by supported starts.
          It is unavailable when there are no starts with known outcomes or when every reported retirement lacks a cause.</p>
      </details>
    </div>
  );
}

export default function Reliability({ active, season }) {
  const { data, error, isPending } = useQuery(queries.reliability(season, active));
  if (!active) return null;
  if (isPending) return <div className="card" role="status">Loading season reliability…</div>;
  if (!data && error) return <div className="card" role="status">{reliabilityError(error)}</div>;
  if (!data?.overall.entries) return <div className="card" role="status">No race results are published for this season.</div>;
  return <>
    {error && <p className="small" role="status">Refresh failed. Showing the saved season results.</p>}
    <Dashboard key={season} data={data} />
  </>;
}
