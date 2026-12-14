import React, { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  Bar, BarChart, CartesianGrid, Cell, Legend, Line, LineChart, ReferenceLine,
  ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import { sourceLabel } from "../../shared/attribution.js";
import { colorForTeam } from "../../shared/chartColors.js";
import { formatSignedDelta } from "../../shared/formatting.js";
import InfoHint from "../../shared/InfoHint.jsx";
import { queries } from "../../shared/queries.js";
import TeammateComparison from "./TeammateComparison.jsx";
import {
  resolveTeammateSelection, teammatePairKey, teammatePoints, teammateReason, teammateResult,
} from "./teammateDisplay.js";

const DRIVER_COLORS = ["#ff9a49", "#bd92ff"];
const axisTick = { fill: "var(--ink-soft)", fontSize: 12 };
const tooltipStyle = { background: "#111a2b", borderColor: "#40516c" };
const roundLabel = round => `Round ${round}`;

function TeammateCharts({ pair, colors }) {
  const points = pair.points_progression.map(({ round, points: [a, b] }) => ({ round, a, b }));
  const deltas = pair.events.map(({ round, qualifying }) => ({
    round, delta: qualifying.delta_seconds, segment: qualifying.segment,
  }));

  return (
    <div className="teammate-charts">
      <section className="card">
        <h3>Cumulative shared-event points</h3>
        <p className="small">Recorded race and sprint awards. A line ends when an eligible points entry is missing.</p>
        {points.some(({ a, b }) => a !== null || b !== null) ? (
          <ResponsiveContainer width="100%" height={270}>
            <LineChart data={points} margin={{ left: 0, right: 10 }}>
              <CartesianGrid strokeDasharray="3 3" strokeOpacity={0.25} />
              <XAxis dataKey="round" tick={axisTick} tickFormatter={round => `R${round}`} />
              <YAxis width={42} tick={axisTick} />
              <Tooltip contentStyle={tooltipStyle} labelFormatter={roundLabel} formatter={teammatePoints} />
              <Legend />
              <Line dataKey="a" name={pair.drivers[0]} stroke={colors[0]} strokeWidth={2.5} connectNulls={false} isAnimationActive={false} />
              <Line dataKey="b" name={pair.drivers[1]} stroke={colors[1]} strokeWidth={2.5} strokeDasharray="6 3" connectNulls={false} isAnimationActive={false} />
            </LineChart>
          </ResponsiveContainer>
        ) : <p className="small">No complete cumulative points entries are available.</p>}
      </section>
      <section className="card">
        <h3>Qualifying delta by round</h3>
        <p className="small">A minus B. Below zero, A was faster. Above zero, B was faster.</p>
        {pair.qualifying.timed > 0 ? (
          <ResponsiveContainer width="100%" height={270}>
            <BarChart data={deltas} margin={{ left: 4, right: 12 }}>
              <CartesianGrid strokeDasharray="3 3" strokeOpacity={0.25} />
              <XAxis dataKey="round" tick={axisTick} tickFormatter={round => `R${round}`} />
              <YAxis width={58} tick={axisTick} tickFormatter={formatSignedDelta} />
              <ReferenceLine y={0} stroke="var(--ink-soft)" />
              <Tooltip contentStyle={tooltipStyle} labelFormatter={roundLabel}
                formatter={(value, _name, { payload }) => [formatSignedDelta(value), payload.segment]} />
              <Bar dataKey="delta" isAnimationActive={false} minPointSize={value => value === 0 ? 3 : 0}>
                {deltas.map(({ round, delta }) => (
                  <Cell key={round} fill={delta < 0 ? colors[0] : delta > 0 ? colors[1] : "#9ca3af"} />
                ))}
              </Bar>
            </BarChart>
          </ResponsiveContainer>
        ) : <p className="small">No rounds have a common valid qualifying segment.</p>}
      </section>
    </div>
  );
}

function SessionCell({ session, points = false }) {
  if (!session.available) return <td>—</td>;
  return (
    <td>
      {session.rows.map((row, index) => (
        <div key={index}>
          {index === 0 ? "A" : "B"} · {teammateResult(row)}{points && ` · ${teammatePoints(row?.points)} pts`}
        </div>
      ))}
      {session.outcome && (
        <div className="small">{session.outcome === "tie" ? "Tie" : `${session.outcome.toUpperCase()} ahead`}</div>
      )}
    </td>
  );
}

function EventTable({ events }) {
  return (
    <section className="card">
      <h3>Shared rounds</h3>
      <p className="small">A dash marks missing data or an unavailable session. Finish labels describe the recorded evidence.</p>
      <div className="table-scroll" tabIndex={0} role="region" aria-label="Shared teammate rounds">
        <table>
          <thead>
            <tr><th scope="col">Round</th><th scope="col">Circuit</th><th scope="col">Race</th>
              <th scope="col">Qualifying</th><th scope="col">Segment</th><th scope="col">Delta (A − B)</th><th scope="col">Sprint</th></tr>
          </thead>
          <tbody>
            {events.map(({ round, circuit, race_name: raceName, race, qualifying, sprint }) => (
              <tr key={round}>
                <th scope="row">{round}</th>
                <td>{circuit || raceName || "—"}</td>
                <SessionCell session={race} points />
                <SessionCell session={qualifying} />
                <td>{qualifying.segment || "—"}</td>
                <td>{qualifying.segment ? formatSignedDelta(qualifying.delta_seconds) : teammateReason(qualifying.timing_exclusion)}</td>
                <SessionCell session={sprint} points />
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

export default function Teammates({ active, season }) {
  const { data, error, isPending } = useQuery(queries.teammates(season, active));
  const [constructorChoice, setConstructor] = useState("");
  const [pairChoice, setPair] = useState("");
  const { constructors, team, pairs, pair } = resolveTeammateSelection(data, constructorChoice, pairChoice);

  if (!active) return null;
  if (isPending && !error) return <div className="card" role="status">Loading teammate comparisons…</div>;
  if (!data && error) return (
    <div className="card" role="status">
      {error.status === 404 ? "Teammate comparisons are unavailable on this server." : error.message}
    </div>
  );
  if (!pair) return <div className="card" role="status">No teammate comparisons are available for this season.</div>;

  return (
    <div className="teammate-stack">
      <section className="card info-card">
        <div className="card-title-row">
          <h3>Teammate comparisons</h3>
          <InfoHint label="How teammate comparisons are calculated"
            content="Pairings follow constructor membership per session. A race or sprint H2H needs two supported finishes. Qualifying timing uses the latest segment both drivers recorded. Shared-event points use recorded awards, with blanks for incomplete totals." />
        </div>
        <div className="form-row teammate-controls">
          <label>Constructor
            <select value={team} onChange={event => { setConstructor(event.target.value); setPair(""); }}>
              {constructors.map(name => <option key={name}>{name}</option>)}
            </select>
          </label>
          <label>Teammate pairing
            <select value={teammatePairKey(pair)} onChange={event => { setConstructor(team); setPair(event.target.value); }}>
              {pairs.map(candidate => (
                <option key={teammatePairKey(candidate)} value={teammatePairKey(candidate)}>{candidate.drivers.join(" / ")}</option>
              ))}
            </select>
          </label>
        </div>
        {error && <p className="small" role="status">Refresh failed. Showing the saved comparison.</p>}
        <TeammateComparison pair={pair} season={season} constructor={team} teamColor={colorForTeam(team, undefined, season)}
          colors={DRIVER_COLORS} source={sourceLabel(data.source)} />
      </section>
      <TeammateCharts pair={pair} colors={DRIVER_COLORS} />
      <EventTable events={pair.events} />
    </div>
  );
}
