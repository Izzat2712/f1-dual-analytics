import React, { useMemo, useState } from "react";
import {
  CartesianGrid, ComposedChart, Line, ReferenceDot, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis,
} from "recharts";
import InfoHint from "../../shared/InfoHint.jsx";
import { formatLapTimeSeconds } from "../../shared/formatting.js";
import { AXES, chartRows, exclusionLabels, interruptionLabelsFor, trendSegment } from "./tyrePerformanceDisplay.js";

function LapTooltip({ payload }) {
  const lap = payload?.[0]?.payload?.lap;
  if (!lap) return null;
  return <div className="tp-tooltip">
    <strong>Lap {lap.lap} · {formatLapTimeSeconds(lap.lap_time_s)}</strong>
    <div>{lap.included ? "Eligible" : "Excluded"}{lap.tyre_age_laps != null && ` · Age ${lap.tyre_age_laps}`}</div>
  </div>;
}

function ExcludedDot({ cx, cy }) {
  if (!Number.isFinite(cx) || !Number.isFinite(cy)) return null;
  return <path d={`M${cx - 4},${cy - 4}l8,8m0,-8l-8,8`} fill="none" stroke="#f6b084" strokeWidth="2" />;
}

function Inspector({ driver, stint, lap, intervals }) {
  const interruptions = interruptionLabelsFor(lap?.interruption_ids, intervals);
  if (!lap) return null;
  const pit = [lap.pit_in && "Pit entry", lap.pit_out && "Pit exit"].filter(Boolean);
  return (
    <div className="tp-inspector" aria-live="polite">
      <div><small>Lap {lap.lap} · {driver} · {stint.compound}</small>
        <strong>{lap.lap_time_s > 0 ? formatLapTimeSeconds(lap.lap_time_s) : "Timing unavailable"}</strong></div>
      <div><small>Tyre age / stint lap</small><strong>{lap.tyre_age_laps ?? "—"} / {lap.stint_lap ?? "—"}</strong></div>
      <div><small>{lap.included ? "Eligible" : "Excluded"}</small>
        <span>{[...new Set([...exclusionLabels(lap), ...pit, ...interruptions])].join(" · ") || "—"}</span></div>
    </div>
  );
}

export default function TyrePerformanceChart({ selection, intervals, session }) {
  const [axis, setAxis] = useState("lap");
  const [showExcluded, setShowExcluded] = useState(true);
  const [showTrend, setShowTrend] = useState(true);
  const [lapNumber, setLapNumber] = useState(null);
  const [range, setRange] = useState([0, Infinity]);
  const { driver, stint } = selection;
  const analysis = stint.analysis;
  const laps = analysis?.laps ?? [];
  const ageAvailable = laps.some(lap => Number.isFinite(lap.tyre_age_laps));
  const axisLabels = { ...AXES, lap: session === "sprint" ? "Sprint lap" : AXES.lap };
  const rows = useMemo(() => chartRows(laps, axis), [laps, axis]);
  const observations = rows.filter(row => row.lap);
  const first = Math.min(range[0], Math.max(0, observations.length - 1));
  const last = Math.min(range[1], observations.length - 1);
  const visible = observations.slice(first, last + 1);
  const cursor = visible.find(row => row.lap.lap === lapNumber) ?? visible.find(row => row.eligible != null) ?? visible[0];
  const min = visible[0]?.x;
  const max = visible.at(-1)?.x;
  const chartData = rows.filter(row => row.x >= min && row.x <= max);
  const trend = trendSegment(analysis, axis, min, max);
  const timed = chartData.some(row => row.eligible != null || (showExcluded && row.excluded != null));
  const annotated = chartData.filter(({ lap, eligible, excluded }) =>
    (eligible != null || (showExcluded && excluded != null))
    && (lap.pit_in || lap.pit_out || interruptionLabelsFor(lap.interruption_ids, intervals).length));

  function changeAxis(value) {
    setAxis(value);
    setRange([0, Infinity]);
  }

  return (
    <section className="tp-panel tp-chart-panel" aria-label="Lap-time progression">
      <header className="tp-header">
        <h3>Lap-time progression</h3>
        <InfoHint label="Observed trend methodology"
          content="The backend fits a straight line within the observed sample. Fuel, traffic, weather and track evolution influence the slope." />
      </header>
      {!laps.length ? <p className="small">Lap observations are unavailable for this stint.</p> : (
        <>
          <div className="tp-controls">
            <label>Horizontal axis
              <select value={axis} onChange={event => changeAxis(event.target.value)}>
                {Object.entries(axisLabels).map(([key, label]) => <option key={key} value={key}
                  disabled={key === "tyre_age_laps" && !ageAvailable}>{label}</option>)}
              </select>
            </label>
            <label className="tp-check"><input type="checkbox" checked={showExcluded}
              onChange={event => setShowExcluded(event.target.checked)} /> Excluded laps</label>
            {Number.isFinite(analysis?.trend?.slope_s_per_lap) && <label className="tp-check">
              <input type="checkbox" checked={showTrend} onChange={event => setShowTrend(event.target.checked)} /> Observed trend
            </label>}
          </div>
          {timed ? <div className="tp-chart">
            <ResponsiveContainer width="100%" height="100%">
              <ComposedChart data={chartData} accessibilityLayer
                onClick={event => {
                  const lap = event?.activePayload?.[0]?.payload?.lap;
                  if (lap) setLapNumber(lap.lap);
                }}>
                <CartesianGrid stroke="rgba(148,163,184,.18)" vertical={false} />
                <XAxis dataKey="x" type="number" allowDecimals={axis === "tyre_age_laps"}
                  domain={min === max ? [min - 0.5, max + 0.5] : [min, max]}
                  tick={{ fill: "#b8c4d8", fontSize: 11 }} />
                <YAxis width={69} domain={["auto", "auto"]} tickFormatter={formatLapTimeSeconds}
                  tick={{ fill: "#b8c4d8", fontSize: 11 }} />
                <Tooltip content={<LapTooltip />} />
                <Line name="Eligible" dataKey="eligible" stroke="#7dd3fc" strokeWidth={2} dot={{ r: 3 }}
                  connectNulls={false} isAnimationActive={false} />
                {showExcluded && <Line name="Excluded" dataKey="excluded" stroke="none"
                  dot={<ExcludedDot />} isAnimationActive={false} />}
                {showTrend && trend && <ReferenceLine segment={trend} stroke="#facc15" strokeWidth={2}
                  strokeDasharray="7 4" ifOverflow="extendDomain" />}
                {annotated.map(row => <ReferenceDot key={row.lap.lap} x={row.x} y={row.eligible ?? row.excluded}
                  r={7} fill="none" stroke="#facc15" strokeWidth={1.5} />)}
                {cursor && <ReferenceLine x={cursor.x} stroke="#e5e7eb" strokeDasharray="3 4" />}
              </ComposedChart>
            </ResponsiveContainer>
          </div> : <p className="small">No plottable times in this range. Select an observation to inspect its coverage.</p>}
          <div className="tp-range">
            {observations.length > 1 && <>
              <label>Range start <span>{min}</span>
                <input type="range" min={0} max={observations.length - 1} value={first}
                  onChange={event => setRange([Math.min(+event.target.value, last), last])} /></label>
              <label>Range end <span>{max}</span>
                <input type="range" min={0} max={observations.length - 1} value={last}
                  onChange={event => setRange([first, Math.max(+event.target.value, first)])} /></label>
              <button type="button" onClick={() => setRange([0, Infinity])}>Full range</button>
            </>}
            <label>Inspect lap<select value={cursor?.lap.lap ?? ""} onChange={event => setLapNumber(+event.target.value)}>
              {!cursor && <option value="">Unavailable</option>}
              {visible.map(row => <option key={row.lap.lap} value={row.lap.lap}>Lap {row.lap.lap}</option>)}
            </select></label>
          </div>
          <Inspector driver={driver.driver} stint={stint} lap={cursor?.lap} intervals={intervals} />
          <div className="tp-caption">
            <span>● Eligible {showExcluded && " · × Excluded"}{annotated.length > 0 && " · ○ Recorded pit or interruption"}</span>
            {Number.isFinite(analysis?.trend?.slope_s_per_lap) && <span>
              {analysis.trend.samples} fit samples{analysis.trend.sparse && " · Gaps in fit coverage"}
              {analysis.trend.minimum_sample_only && " · Minimum sample"}
              {showTrend && !trend && " · Fit unavailable on this axis or range"}
            </span>}
          </div>
        </>
      )}
    </section>
  );
}
