import React, { lazy, Suspense, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  Bar, BarChart, CartesianGrid, Cell, Line, LineChart, ReferenceLine,
  ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import { queries } from "../../shared/queries.js";
import { sourceLabel } from "../../shared/attribution.js";
import { colorForTeam } from "../../shared/chartColors.js";
import InfoHint from "../../shared/InfoHint.jsx";
import { driverPhotoSlug, TeamLogo } from "../../shared/IdentityImages.jsx";
import SeasonDriverImage from "../driver-form/SeasonDriverImage.jsx";
import { teammateRaceNumber } from "../driver-form/teammateIdentity.js";
import {
  analysisStatus, compareLaps, formatSeconds, initialDrivers, lapRows, leaderboard, requestError, toggleDriver,
} from "./racePaceDisplay.js";
import "./racePace.css";
import { hasInsights, INSIGHT_TABS, insightsError } from "./sessionInsightsDisplay.js";

const SessionInsights = lazy(() => import("./SessionInsights.jsx"));
const RACE_PACE_TABS = { pace: "Pace", ...INSIGHT_TABS };

const PALETTE = ["#ffab64", "#b7a0ff", "#68e6d2", "#79b6ff", "#ff8dd0", "#f1df72", "#9deb81"];
const LAP_LABELS = {
  unknown_pit_coverage: "Pit activity could not be verified",
  unknown_track_status: "Track status could not be verified",
  unknown_accurate: "Timing accuracy could not be verified",
  unknown_deleted: "Lap deletion status is unknown",
  unknown_generated: "Lap origin could not be verified",
  unknown_reconstructed: "Timing origin could not be verified",
  condition_selection_required: "Select wet or dry conditions",
  missing_duration: "Lap time unavailable",
  invalid_duration: "Invalid lap time",
  pit_in_lap: "Pit entry",
  pit_out_lap: "Pit exit",
};
const label = code => LAP_LABELS[code] ?? code.replaceAll("_", " ");
const seconds = formatSeconds;

function Headshot({ row, season, large = false }) {
  return <SeasonDriverImage key={`${season}/${row.team}/${row.driver}`} driver={row.driver}
    season={season} constructor={row.team} portraitOnly={!large} />;
}

function NumberLabel({ row, season }) {
  const number = teammateRaceNumber(driverPhotoSlug(row.driver), season, row.team);
  return number !== undefined && <span className="rp-number">#{number}</span>;
}

function Leaderboard({ drivers, season, selected, setSelected }) {
  const [team, setTeam] = useState("");
  const [ranking, setRanking] = useState("pace");
  const teams = [...new Set(drivers.map(d => d.team).filter(Boolean))].sort();
  const rank = ranking === "pace" ? "pace_rank" : "consistency_rank";
  return <section className="rp-board">
    <h3>Timing tower</h3>
    <div className="rp-controls">
      <label>Rank by <select value={ranking} onChange={e => setRanking(e.target.value)}>
        <option value="pace">Median pace</option><option value="consistency">Consistency (IQR)</option>
      </select></label>
      <label>Team <select value={teams.includes(team) ? team : ""} onChange={e => setTeam(e.target.value)}>
        <option value="">All teams</option>
        {teams.map(name => <option key={name}>{name}</option>)}
      </select></label>
      <button type="button" onClick={() => setSelected(initialDrivers(drivers))}>Reset series</button>
      <button type="button" onClick={() => setSelected([])}>Clear</button>
    </div>
    <ul className="rp-grid-list" aria-label="Toggle driver lap series">
      {leaderboard(drivers, ranking, teams.includes(team) ? team : "").map(row => (
        <li key={row.driver}>
          <button type="button" className="rp-driver-row" aria-pressed={selected.includes(row.driver)}
            onClick={() => setSelected(current => toggleDriver(current, row.driver))}
            style={{ "--rp-team": colorForTeam(row.team, "#898c99", season) }}>
            <strong className="rp-rank" aria-label={row.summary[rank] == null ? "Unranked" : `Rank ${row.summary[rank]}`}>{row.summary[rank] ?? "—"}</strong>
            <Headshot row={row} season={season} />
            <span><strong>{row.driver}</strong><br /><small>{row.team ?? "Team unknown"} <NumberLabel row={row} season={season} /></small></span>
            <span className="rp-row-time"><strong>{seconds(row.summary.median_pace_s)}</strong>
              <small>{seconds(row.summary.relative_pace_s, true)} relative</small>
              <small>IQR {seconds(row.summary.consistency_iqr_s)} · {row.included} laps</small>
              {row.summary.insufficient_sample && <small>Insufficient sample</small>}</span>
          </button>
        </li>
      ))}
    </ul>
  </section>;
}

function pointDetails(point) {
  if (!point) return "No observation";
  const flags = [point.pit_in && "Pit entry", point.pit_out && "Pit exit",
    ...((point.track_status ?? []).map(label)), point.conditions].filter(Boolean);
  return [point.included ? "Included" : `Excluded · ${point.reasons.map(label).join(", ")}`,
    point.compound ?? "Compound unknown", point.stint == null ? "Stint unknown" : `Stint ${point.stint}`,
    ...flags].join(" · ");
}

function LapReadout({ row, drivers, color }) {
  return <div className="rp-readout">
    <strong>Lap {row.lap}</strong>
    {drivers.map((d, i) => <div key={d.driver} style={{ borderInlineStartColor: color(d) }}>
      <strong>{d.driver} · {seconds(row.points[i]?.lap_time_s)}</strong>
      <small>{pointDetails(row.points[i])}</small>
    </div>)}
  </div>;
}

function LapMarker({ cx, cy, point, color }) {
  if (!Number.isFinite(cx) || !Number.isFinite(cy) || !Number.isFinite(point?.lap_time_s)) return null;
  const event = point.pit_in || point.pit_out || point.track_status?.some(status =>
    ["safety_car", "virtual_safety_car", "red_flag", "yellow_flag"].includes(status));
  const fill = point.included ? color : "#151925";
  return event
    ? <rect x={cx - 4} y={cy - 4} width={8} height={8} fill={fill} stroke={color} strokeWidth={2} />
    : <circle cx={cx} cy={cy} r={point.included ? 2 : 4} fill={fill} stroke={color} strokeWidth={1.5} />;
}

function Progression({ drivers, selected, maxLap }) {
  const [showExcluded, setShowExcluded] = useState(true);
  const [first, setFirst] = useState(1);
  const [end, setEnd] = useState(maxLap);
  const [cursor, setCursor] = useState(null);
  const visible = drivers.filter(d => selected.includes(d.driver));
  const from = Math.min(first, maxLap);
  const to = Math.max(from, Math.min(end, maxLap));
  const rows = lapRows(visible, from, to, showExcluded);
  const current = Math.max(from, Math.min(cursor ?? from, to));
  const color = d => PALETTE[drivers.indexOf(d) % PALETTE.length];
  return <section className="rp-progression">
    <h3>Lap-time progression</h3>
    <div className="rp-controls">
      <label><input type="checkbox" checked={showExcluded} onChange={e => setShowExcluded(e.target.checked)} /> Show excluded markers</label>
      {maxLap > 0 && <>
        <label>From <input aria-label="First chart lap" type="number" min={1} max={to} value={from}
          onChange={e => setFirst(Math.max(1, Math.min(to, Number(e.target.value))))} /></label>
        <label>To <input aria-label="Last chart lap" type="number" min={from} max={maxLap} value={to}
          onChange={e => setEnd(Math.max(from, Math.min(maxLap, Number(e.target.value))))} /></label>
      </>}
    </div>
    {visible.length > 0 && maxLap > 0 ? <>
      <ul className="rp-legend">{visible.map(d => <li key={d.driver} style={{ borderColor: color(d) }}>{d.driver}</li>)}</ul>
      <p className="small">Open markers show excluded laps. Squares mark reported pit activity or interruptions.</p>
      {rows.some(row => visible.some((_, i) => row[`included${i}`] != null || row[`excluded${i}`] != null)) ?
        <div className="rp-chart"><ResponsiveContainer width="100%" height="100%">
          <LineChart data={rows} onClick={event => {
            if (event?.activeLabel != null) setCursor(Number(event.activeLabel));
          }}>
            <CartesianGrid stroke="#333949" strokeDasharray="2 5" vertical={false} />
            <XAxis dataKey="lap" tick={{ fill: "#c6cada" }} />
            <YAxis domain={["dataMin - 0.2", "dataMax + 0.2"]} width={60} tickFormatter={n => `${Number(n.toFixed(2))} s`} tick={{ fill: "#c6cada" }} />
            <Tooltip content={({ active, label }) => active && rows[label - from] ?
              <LapReadout row={rows[label - from]} drivers={visible} color={color} /> : null} />
            <ReferenceLine x={current} stroke="#ddd" strokeDasharray="4 4" />
            {visible.flatMap((d, i) => [
              <Line key={d.driver} dataKey={`included${i}`} stroke={color(d)} strokeWidth={2}
                dot={({ cx, cy, payload }) => payload[`included${i}`] != null &&
                  <LapMarker key={payload.lap} cx={cx} cy={cy} point={payload.points[i]} color={color(d)} />}
                connectNulls={false} isAnimationActive={false} />,
              <Line key={`${d.driver}-excluded`} dataKey={`excluded${i}`} stroke="none"
                dot={({ cx, cy, payload }) => payload[`excluded${i}`] != null &&
                  <LapMarker key={payload.lap} cx={cx} cy={cy} point={payload.points[i]} color={color(d)} />}
                activeDot={false} isAnimationActive={false} />,
            ])}
          </LineChart>
        </ResponsiveContainer></div> : <p className="small">No plottable times in this range.</p>}
      <label className="rp-cursor">Inspect lap {current}
        <input type="range" min={from} max={to} value={current} onChange={e => setCursor(Number(e.target.value))} />
      </label>
      <LapReadout row={rows[current - from]} drivers={visible} color={color} />
    </> : <p className="small">{maxLap ? "Select drivers in the timing tower." : "Lap observations are unavailable."}</p>}
  </section>;
}

function Battle({ drivers, season, minimum }) {
  const picks = leaderboard(drivers, "pace");
  const [choice, setChoice] = useState([]);
  const [a, b] = [0, 1].map(i => picks.find(d => d.driver === choice[i]) ?? picks[i]);
  if (!a || !b) return null;
  const pair = compareLaps(a, b);
  function choose(index, name) {
    const next = [a.driver, b.driver];
    next[index] = name;
    setChoice(next);
  }
  return <section className="rp-battle">
    <h3>Driver comparison</h3>
    <div className="rp-match">
      {[a, b].map((d, i) => <article key={i} style={{ "--rp-side": PALETTE[i] }}>
        <label>Driver {i === 0 ? "A" : "B"} <select value={d.driver} onChange={e => choose(i, e.target.value)}>
          {picks.filter(row => row !== (i === 0 ? b : a)).map(row => <option key={row.driver}>{row.driver}</option>)}
        </select></label>
        <Headshot row={d} season={season} large />
        <h4>{d.driver} <NumberLabel row={d} season={season} /></h4>
        <span className="rp-team-name"><TeamLogo teamName={d.team} season={season} />{d.team ?? "Team unknown"}</span>
        <strong className="rp-median">{seconds(d.summary.median_pace_s)}</strong>
        <small>Median · {d.included} eligible laps</small>
        <dl>
          <div><dt>Fastest</dt><dd>{seconds(d.summary.fastest_lap_s)}</dd></div>
          <div><dt>IQR</dt><dd>{seconds(d.summary.consistency_iqr_s)}</dd></div>
          <div><dt>Std. deviation</dt><dd>{seconds(d.summary.std_dev_s)}</dd></div>
        </dl>
      </article>)}
    </div>
    <div className="rp-paired">
      <h4>Paired lap delta · A minus B</h4>
      <strong>{seconds(pair.median, true)}</strong> median · {seconds(pair.mean, true)} mean · {pair.matched} matched laps
      {pair.matched === 0 ? <p>No mutually eligible laps.</p> : pair.matched < minimum && <p>Descriptive only · fewer than {minimum} matched laps.</p>}
      {pair.matched > 0 && <div className="rp-delta"><ResponsiveContainer width="100%" height="100%">
        <BarChart data={pair.laps}>
          <XAxis dataKey="lap" tick={{ fill: "#c6cada" }} type="number" domain={["dataMin", "dataMax"]} allowDecimals={false} />
          <YAxis width={64} tick={{ fill: "#c6cada" }} tickFormatter={n => `${Number(n.toFixed(2))} s`} />
          <ReferenceLine y={0} stroke="#aaa" />
          <Tooltip contentStyle={{ background: "#171c29", borderColor: "#484f61" }} labelFormatter={n => `Lap ${n}`}
            formatter={v => [seconds(v, true), "A minus B"]} />
          <Bar dataKey="delta_s" isAnimationActive={false} maxBarSize={16}>
            {pair.laps.map(p => <Cell key={p.lap} fill={p.delta_s < 0 ? PALETTE[0] : PALETTE[1]} />)}
          </Bar>
        </BarChart>
      </ResponsiveContainer></div>}
      <p className="small">Negative means A was faster. Matching lap numbers can span different clock times, fuel loads, traffic and tyre conditions. Driver medians above use independent samples.</p>
    </div>
  </section>;
}

function SessionDashboard({ data, season }) {
  const [selected, setSelected] = useState(() => initialDrivers(data.drivers));
  const maxLap = Math.max(0, ...data.drivers.flatMap(d => d.laps.map(p => p.lap)));
  const { included, excluded, available } = data.quality;
  const coverage = available > 0 ? `${(100 * included / available).toFixed(1)}%` : "—";
  const status = analysisStatus(data);
  return <>
    <dl className="rp-coverage">
      <div><dt>Analysed laps</dt><dd>{included}</dd></div>
      <div><dt>Excluded laps</dt><dd>{excluded}</dd></div>
      <div><dt>Usable coverage <InfoHint label="How usable coverage is calculated"
        content="The share of observed laps that qualify under the selected policy. Coverage is unavailable when there are no lap observations." /></dt><dd>{coverage}</dd></div>
    </dl>
    <p className="rp-attribution">Timing source · {sourceLabel(data.source)}</p>
    {status ? <p role="status" className="rp-status">{status}
      {data.policy === "timing_only" && " Green-flag running is unverified."}</p>
      : <p className="small">{data.policy === "timing_only"
        ? "Green-flag running is unverified, and timing may be missing for some drivers."
        : "Comparisons reflect observed laps and can vary with race conditions and timing coverage."}</p>}
    {data.drivers.length > 0 && <>
      <div className="rp-workstation">
        <Leaderboard drivers={data.drivers} season={season} selected={selected} setSelected={setSelected} />
        <Progression drivers={data.drivers} selected={selected} maxLap={maxLap} />
      </div>
      <Battle drivers={data.drivers} season={season} minimum={data.minimum_laps} />
    </>}
  </>;
}

export default function RacePace({ season, roundNo, session, race }) {
  const [policy, setPolicy] = useState("timing_only");
  const [conditions, setConditions] = useState("");
  const [tab, setTab] = useState("pace");
  const pace = useQuery(queries.racePace(season, roundNo, session, tab === "pace", policy, conditions));
  const insights = useQuery(queries.sessionInsights(season, roundNo, session, tab, policy, conditions));
  const query = tab === "pace" ? pace : insights;
  return <section className="rp panel" aria-label="Race Pace">
    <header className="rp-header">
      <div><p className="rp-session">{query.data?.race || race?.race || `Round ${roundNo}`} · {session === "sprint" ? "Sprint" : "Race"}</p>
        <h2>Race Pace</h2></div>
      {tab !== "speeds" && <div className="rp-controls">
        <label>Lap eligibility <select value={policy} onChange={e => setPolicy(e.target.value)}>
          <option value="recorded">Recorded laps</option>
          <option value="timing_only">Timing Only</option>
          <option value="representative">Representative pace</option>
        </select></label>
        <InfoHint label="How lap eligibility works"
          content="Recorded laps uses valid recorded times. Timing Only removes known opening, pit and interrupted laps. Representative pace requires evidence of green running, pit clearance, reliable timing and known conditions." />
        {policy === "representative" && <label>Conditions <select value={conditions} onChange={e => setConditions(e.target.value)}>
          <option value="">Select if mixed</option><option value="dry">Dry</option><option value="wet">Wet</option>
        </select></label>}
      </div>}
    </header>
    <nav className="rp-controls rp-tabs" aria-label="Race Pace views">
      {Object.entries(RACE_PACE_TABS).map(([id, name]) => <button key={id} type="button"
        aria-pressed={tab === id} onClick={() => setTab(id)}>{name}</button>)}
    </nav>
    {query.isPending && <p role="status">Loading session timing…</p>}
    {query.isError && <p role="status">{(tab === "pace" ? requestError : insightsError)(query.error)}</p>}
    {query.data && (tab === "pace" ? <SessionDashboard data={query.data} season={season} /> :
      <Suspense fallback={<p role="status">Opening session insights…</p>}>
        <SessionInsights data={query.data} tab={tab} season={season} />
      </Suspense>)}
    {((query.isError && (tab === "pace" || query.error.status !== 404)) || (query.data &&
      (tab === "pace" ? query.data.quality.included === 0 : !hasInsights(query.data)))) &&
      <button type="button" disabled={query.isFetching} onClick={() => query.refetch()}>Retry timing</button>}
  </section>;
}
