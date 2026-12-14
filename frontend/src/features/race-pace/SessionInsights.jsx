
import React, { useState } from "react";
import { CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { sourceLabel } from "../../shared/attribution.js";
import { colorForTeam } from "../../shared/chartColors.js";
import { driverPhotoSlug, TeamLogo } from "../../shared/IdentityImages.jsx";
import InfoHint from "../../shared/InfoHint.jsx";
import SeasonDriverImage from "../driver-form/SeasonDriverImage.jsx";
import { teammateRaceNumber } from "../driver-form/teammateIdentity.js";
import { formatSeconds as seconds } from "./racePaceDisplay.js";
import { idealComparison, rankedInsights, sectorProgression, selectedRow, SPEED_POINTS, speedPoint } from "./sessionInsightsDisplay.js";
import "./sessionInsights.css";

const SECTORS = [0, 1, 2];
const SERIES_COLORS = ["#c9a4ff", "#65e2d2"];
const teamColor = (row, season) => colorForTeam(row.team, "#9ca8bf", season);
const speed = value => Number.isFinite(value) ? `${Number(value.toFixed(2))} km/h` : "—";
const lapRef = lap => lap == null ? "Lap unavailable" : `Lap ${lap}`;
const lapTime = value => {
  if (!Number.isFinite(value)) return "—";
  const ms = Math.round(value * 1000);
  return `${Math.floor(ms / 60000)}:${(ms % 60000 / 1000).toFixed(3).padStart(6, "0")}`;
};

function Portrait({ row, season, large = false }) {
  return <SeasonDriverImage key={`${season}/${row.team}/${row.driver}`} driver={row.driver}
    constructor={row.team} season={season} portraitOnly={!large} />;
}

function DriverName({ row, season }) {
  const number = teammateRaceNumber(driverPhotoSlug(row.driver), season, row.team);
  return <span className="si-name"><strong>{row.driver}</strong>
    <small>{row.team ?? "Team unknown"}{number != null && ` · #${number}`}</small></span>;
}

function Choices({ label, options, value, onChange, unavailable = () => false }) {
  return <div className="rp-controls si-choices" role="group" aria-label={label}>
    {Object.entries(options).map(([key, name]) => <button type="button" key={key}
      aria-pressed={String(value) === key} onClick={() => onChange(key)}>
      {name}{unavailable(key) && <small>Unavailable</small>}
    </button>)}
  </div>;
}

function Ranking({ rows, measurement, season, active, choose, isSpeed = false, teams = false }) {
  const rankBy = isSpeed ? speed : seconds;
  return <ul className="rp-grid-list">
    {rows.map(row => {
      const value = measurement(row);
      const name = teams ? row.team : row.driver;
      const gap = isSpeed ? value.gap_kmh : value.gap_s;
      const gapLabel = gap == null ? "" : `${gap > 0 ? (isSpeed ? "−" : "+") : ""}${rankBy(gap)} · `;
      const fastest = !isSpeed && value.rank === 1 ? "si-purple" : undefined;
      return <li key={name}><button type="button" className="rp-driver-row"
        aria-pressed={active.includes(name)} onClick={() => choose(name)}
        style={{ "--rp-team": teamColor(row, season) }}>
        <strong className={fastest}
          aria-label={value.rank == null ? "Unranked" : `Rank ${value.rank}`}>{value.rank ?? "—"}</strong>
        {teams ? <TeamLogo teamName={row.team} season={season} /> : <Portrait row={row} season={season} />}
        {teams ? <span className="si-name"><strong>{row.team}</strong><small>{value.driver}</small></span> :
          <DriverName row={row} season={season} />}
        <span className="rp-row-time">
          <strong className={fastest}>
            {rankBy(isSpeed ? value.max_kmh : value.best_s)}
          </strong>
          <small>{gapLabel}{value.count} readings</small>
          {value.lap != null && <small>{lapRef(value.lap)}</small>}
        </span>
      </button></li>;
    })}
  </ul>;
}

function SectorChart({ drivers, sector }) {
  const [cursor, setCursor] = useState(null);
  const rows = sectorProgression(drivers, sector);
  if (!rows.some(row => row.values.some(v => v != null))) return <p>No sector times for this selection.</p>;
  const first = rows[0].lap;
  const last = rows.at(-1).lap;
  const current = Math.max(first, Math.min(last, cursor ?? first));
  return <>
    <ul className="rp-legend">{drivers.map((row, i) =>
      <li key={row.driver} style={{ borderColor: SERIES_COLORS[i] }}>{row.driver}</li>)}</ul>
    <div className="rp-chart"><ResponsiveContainer width="100%" height="100%">
      <LineChart data={rows} onClick={event => {
        if (event?.activeLabel != null) setCursor(Number(event.activeLabel));
      }}>
        <CartesianGrid stroke="#383e51" strokeDasharray="2 5" vertical={false} />
        <XAxis dataKey="lap" tick={{ fill: "#c6cada" }} />
        <YAxis width={58} domain={["dataMin - 0.1", "dataMax + 0.1"]}
          tickFormatter={n => `${Number(n.toFixed(2))} s`} tick={{ fill: "#c6cada" }} />
        <Tooltip labelFormatter={lapRef} formatter={seconds} isAnimationActive={false}
          contentStyle={{ background: "#171c29", borderColor: "#484f61" }} />
        <ReferenceLine x={current} stroke="#e0e3f0" strokeDasharray="4 4" />
        {drivers.map((row, i) => <Line key={row.driver} name={row.driver} dataKey={p => p.values[i]}
          stroke={SERIES_COLORS[i]} strokeDasharray={i === 1 ? "5 3" : undefined} strokeWidth={2}
          dot={{ r: 2 }} isAnimationActive={false} connectNulls={false} />)}
      </LineChart>
    </ResponsiveContainer></div>
    <label className="rp-cursor">Inspect lap {current}<input type="range" min={first} max={last}
      value={current} onChange={event => setCursor(Number(event.target.value))} /></label>
    <div className="rp-readout">{drivers.map((row, i) => <div key={row.driver}
      style={{ borderInlineStartColor: SERIES_COLORS[i] }}>{row.driver} · {seconds(rows[current - first].values[i])}</div>)}</div>
  </>;
}

function Sectors({ data, season, state, setState }) {
  const { sector = 0, team = "", sectorDrivers } = state;
  const measurement = row => row.sectors[sector];
  const ranked = rankedInsights(data.drivers, measurement, team);
  const selected = sectorDrivers ?? ranked.filter(row => measurement(row).rank != null).slice(0, 2).map(row => row.driver);
  const visible = selected.map(name => ranked.find(row => row.driver === name)).filter(Boolean);
  function choose(name) {
    setState({ sectorDrivers: selected.includes(name) ? selected.filter(d => d !== name) : [...selected.slice(-1), name] });
  }
  return <>
    <div className="si-sectors" role="group" aria-label="Sector selection">
      {SECTORS.map(i => {
        const leaders = data.drivers.filter(row => row.sectors[i].rank === 1);
        return <button type="button" key={i} aria-pressed={sector === i} onClick={() => setState({ sector: i })}>
          <span>Sector {i + 1}</span><strong className={leaders.length ? "si-purple" : undefined}>
            {seconds(leaders[0]?.sectors[i].best_s)}</strong>
          <small>{leaders.length ? leaders.map(d => d.driver).join(" / ") : "Timing unavailable"}</small>
        </button>;
      })}
    </div>
    {data.availability.sectors && <div className="rp-workstation">
      <section className="rp-board">
        <h3>Sector {sector + 1} leaderboard</h3>
        <div className="rp-controls"><label>Team <select value={team} onChange={e =>
          setState({ team: e.target.value, sectorDrivers: undefined })}>
          <option value="">All teams</option>
          {[...new Set(data.drivers.map(row => row.team).filter(Boolean))].sort().map(name =>
            <option key={name}>{name}</option>)}
        </select></label></div>
        <p className="small">Select up to two drivers to compare.</p>
        <Ranking rows={ranked} measurement={measurement} active={selected} choose={choose} season={season} />
      </section>
      <section className="rp-progression">
        <h3>Sector {sector + 1} progression</h3>
        <SectorChart drivers={visible} sector={sector} />
        {visible.length > 0 && <SectorMatrix rows={visible} />}
      </section>
    </div>}
  </>;
}

function SectorMatrix({ rows }) {
  return <table className="si-matrix"><caption>Best sectors for selected drivers</caption>
    <thead><tr><th scope="col">Driver</th>{SECTORS.map(i => <th key={i} scope="col">S{i + 1}</th>)}</tr></thead>
    <tbody>{rows.map(row => <tr key={row.driver}><th scope="row">{row.driver}</th>
      {row.sectors.map((item, i) => <td key={i} className={item.rank === 1 ? "si-purple" : undefined}>
        {seconds(item.best_s)}{item.rank === 1 && <span aria-label="Fastest"> ★</span>}
        {item.lap != null && <small>{lapRef(item.lap)} · {item.count} readings</small>}
      </td>)}</tr>)}</tbody>
  </table>;
}

function DriverSelect({ label, row, rows, onChange, optional = false }) {
  return <label>{label} <select value={row?.driver ?? ""} onChange={e => onChange(e.target.value)}>
    {optional && <option value="">None</option>}
    {rows.map(item => <option key={item.driver}>{item.driver}</option>)}
  </select></label>;
}

function IdealLap({ data, season, state, setState }) {
  if (!data.availability.sectors) return null;
  const drivers = [...data.drivers].sort((a, b) =>
    (a.ideal.ideal_s ?? Infinity) - (b.ideal.ideal_s ?? Infinity) || a.driver.localeCompare(b.driver));
  const driver = selectedRow(drivers, state.idealDriver);
  if (!driver) return null;
  const others = drivers.filter(row => row !== driver);
  const rival = others.find(row => row.driver === state.rival);
  const { ideal } = driver;
  const comparison = idealComparison(ideal);
  return <>
    <div className="rp-controls">
      <DriverSelect label="Driver" row={driver} rows={drivers}
        onChange={name => setState({ idealDriver: name, rival: name === state.rival ? "" : state.rival })} />
      <DriverSelect label="Compare with" row={rival} rows={others} optional onChange={rival => setState({ rival })} />
    </div>
    <article className="si-hero" style={{ "--si-team": teamColor(driver, season) }}>
      <Portrait row={driver} season={season} large />
      <div className="si-hero-content">
        <span className="rp-team-name"><TeamLogo teamName={driver.team} season={season} /><DriverName row={driver} season={season} /></span>
        <p>Theoretical ideal <InfoHint label="About the theoretical ideal"
          content="The sum of the best eligible sectors, potentially from different laps. It describes a theoretical combination of recorded performances." /></p>
        <strong className="si-headline">{lapTime(ideal.ideal_s)}</strong>
      </div>
    </article>
    <div className="si-splits">{driver.sectors.map((item, i) => <div key={i}>
      <span>S{i + 1}</span><strong className={item.rank === 1 ? "si-purple" : undefined}>{seconds(item.best_s)}</strong>
      <small>{lapRef(ideal.sector_laps[i])} · {item.count} readings</small>
    </div>)}</div>
    <section className="rp-board si-comparable">
      <h3>Complete-lap comparison</h3>
      <dl>
        <div><dt>Best comparable actual</dt><dd>{lapTime(comparison.actual)}</dd><small>{lapRef(comparison.actualLap)}</small></div>
        <div><dt>Comparable ideal</dt><dd>{lapTime(comparison.ideal)}</dd>
          {comparison.sectorLaps && <small>{comparison.sectorLaps.map((lap, i) => `S${i + 1} · ${lapRef(lap)}`).join(" / ")}</small>}</div>
        <div><dt>Actual minus comparable ideal</dt><dd>{seconds(comparison.difference, true)}</dd>
          <small>{comparison.count} complete laps</small></div>
      </dl>
      {comparison.limitation && <p className="small" role="status">{comparison.limitation}</p>}
    </section>
    {rival && <section className="rp-board si-comparable">
      <SectorMatrix rows={[driver, rival]} />
      <div className="si-rivals">{[driver, rival].map(row => <div key={row.driver}>
        <DriverName row={row} season={season} />
        <small>Theoretical ideal</small><strong>{lapTime(row.ideal.ideal_s)}</strong>
        <small>Actual minus comparable ideal · {seconds(row.ideal.difference_s, true)}</small>
      </div>)}</div>
    </section>}
  </>;
}

function Speedometer({ value, maximum }) {
  const end = Math.max(100, Math.ceil((maximum ?? 0) / 50) * 50);
  const path = "M 27 144 A 123 123 0 0 1 273 144";
  return <div className="si-gauge">
    <svg viewBox="0 0 300 170" aria-hidden="true">
      <path d={path} pathLength="100" className="si-gauge-track" />
      <path d={path} pathLength="100" className="si-gauge-value"
        strokeDasharray={`${(value ?? 0) * 100 / end} 100`} />
      <path d="M 46 144 A 104 104 0 0 1 254 144" pathLength="100" className="si-gauge-ticks" />
      <text x="27" y="165" textAnchor="middle">0</text>
      <text x="273" y="165" textAnchor="middle">{end}</text>
    </svg>
    <strong className="si-headline">{value == null ? "—" : Number(value.toFixed(2))}<small> km/h</small></strong>
  </div>;
}

function Speeds({ data, season, state, setState }) {
  const point = speedPoint(data.availability.speeds, state.point);
  const measurement = row => row.speeds[point];
  const drivers = rankedInsights(data.drivers, measurement);
  const constructors = rankedInsights(data.constructors, measurement);
  const team = constructors.find(row => row.team === state.speedTeam);
  const rows = team ? drivers.filter(row => row.team === team.team) : drivers;
  const driver = selectedRow(rows, state.speedDriver);
  const available = data.availability.speeds[point];
  const counts = data.coverage.speeds;
  return <>
    <Choices label="Measurement point" options={SPEED_POINTS} value={point} onChange={point => setState({ point })}
      unavailable={key => !data.availability.speeds[key]} />
    <p className="small">{data.speed_scope === "all_recorded" && "All recorded readings, independent of lap eligibility and conditions."}
      {" "}<InfoHint label="About recorded speeds"
        content="Each point uses its recorded readings. Constructor maxima are the highest driver readings for that team." /></p>
    {!available ? <p className="rp-status" role="status">{SPEED_POINTS[point]} readings are unavailable for this session.</p> :
      <>
        {counts[point] < data.coverage.available && <p className="small">{SPEED_POINTS[point]} coverage is incomplete.</p>}
        {driver && <article className="si-hero si-speed-hero" style={{ "--si-team": teamColor(driver, season) }}>
          <Portrait row={driver} season={season} large />
          <div className="si-hero-content">
            <span className="rp-team-name"><TeamLogo teamName={driver.team} season={season} /><DriverName row={driver} season={season} /></span>
            <Speedometer value={measurement(driver).max_kmh} maximum={drivers[0]?.speeds[point].max_kmh} />
            <small>{SPEED_POINTS[point]} maximum · {lapRef(measurement(driver).lap)} · {measurement(driver).count} readings</small>
          </div>
        </article>}
        <div className="rp-workstation si-speed-boards">
          <section className="rp-board"><h3>Driver rankings</h3>
            {team && <button type="button" onClick={() => setState({ speedTeam: "" })}>Show all teams</button>}
            <Ranking rows={rows} measurement={measurement} season={season} active={[driver?.driver]}
              choose={speedDriver => setState({ speedDriver })} isSpeed />
          </section>
          <section className="rp-board"><h3>Constructor rankings</h3>
            <p className="small">Highest recorded driver reading per team. Select a team to filter drivers.</p>
            {constructors.length ? <Ranking rows={constructors} measurement={measurement} season={season}
              active={[team?.team]} choose={name => setState({ speedTeam: name === team?.team ? "" : name })}
              isSpeed teams /> : <p>Constructor readings are unavailable.</p>}
          </section>
        </div>
      </>}
  </>;
}

function TimingCoverage({ data, tab }) {
  const { coverage, availability, policy } = data;
  let message;
  if (!availability.sectors) {
    if (policy === "representative" && coverage.mixed_conditions && !data.conditions) {
      message = "Choose dry or wet conditions for representative pace.";
    } else if (policy === "representative" && coverage.available && !coverage.included) {
      message = "No laps meet the representative criteria.";
    } else {
      message = "Sector timing unavailable for this selection.";
    }
  } else if (tab === "ideal" && !availability.ideal) {
    message = "An ideal lap requires timing from all three sectors.";
  }
  const conditions = policy === "timing_only" ? "Green-flag running is unverified." :
    (!data.conditions && coverage.unknown_conditions ? "Track conditions could not be fully verified." : "");
  return <>
    {message && <p className="rp-status" role="status">{message}</p>}
    <p className="small">{coverage.mixed_conditions && !data.conditions && "This session includes wet and dry laps. "}
      {conditions}</p>
  </>;
}

export default function SessionInsights({ data, tab, season }) {
  const [state, update] = useState({});
  const setState = changes => update(current => ({ ...current, ...changes }));
  const View = { sectors: Sectors, ideal: IdealLap, speeds: Speeds }[tab];
  return <div className="si">
    <p className="rp-attribution">{tab === "speeds" ? "Speed" : "Timing"} source · {sourceLabel(data.source)}</p>
    {tab !== "speeds" && <TimingCoverage data={data} tab={tab} />}
    <View data={data} season={season} state={state} setState={setState} />
  </div>;
}
