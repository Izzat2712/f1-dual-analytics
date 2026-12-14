import React, { useCallback, useMemo, useState } from "react";
import { CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, XAxis, YAxis } from "recharts";
import InfoHint from "../../shared/InfoHint.jsx";
import { PAIR_COLORS, nearestIndex, quickerSide, rangeWithBoundary, reading, signedSeconds, visibleChannels } from "./comparisonDisplay.js";

const metres = value => `${value.toLocaleString(undefined, { maximumFractionDigits: 2 })} m`;

export default function ComparisonCharts({ plot, overlap, limitations, profiles,
  bounds, initialCursor, setBounds, hidden, setHidden }) {
  const { rows, channels } = plot;
  const [cursorDistance, setCursorDistance] = useState(initialCursor);
  const lastIndex = rows.length - 1;
  const first = Math.min(bounds?.[0] ?? 0, lastIndex - 1);
  const last = Math.min(bounds?.[1] ?? lastIndex, lastIndex);
  const cursor = nearestIndex(rows, cursorDistance, first, last) ?? first;
  const row = rows[cursor];
  const domain = useMemo(() => [rows[first].distance, rows[last].distance], [rows, first, last]);
  const points = useMemo(() => first === 0 && last === lastIndex ? rows : rows.slice(first, last + 1),
    [rows, first, last, lastIndex]);
  const visible = visibleChannels(channels, hidden);
  const leader = quickerSide(row.delta_s);

  const inspectChart = useCallback(({ activeLabel } = {}) => {
    const index = nearestIndex(rows, activeLabel, first, last);
    if (index != null) setCursorDistance(rows[index].distance);
  }, [rows, first, last, setCursorDistance]);
  const inspect = index => setCursorDistance(rows[Math.max(first, Math.min(last, index))].distance);

  function toggle(key) {
    setHidden(current => current.includes(key) ? current.filter(item => item !== key) : [...current, key]);
  }

  function changeRange(side, index) {
    const next = rangeWithBoundary([first, last], side, index);
    setBounds(next);
    setCursorDistance(rows[Math.max(next[0], Math.min(next[1], cursor))].distance);
  }

  function renderChart(channel, large = false) {
    return <TelemetryChart key={channel.key} {...{ channel, points, domain, large, inspectChart }}
      cursor={row.distance} />;
  }

  return <section className="card telemetry-aligned">
    <div className="telemetry-aligned-header">
      <div>
        <h4>Estimated-distance comparison <InfoHint label="About estimated distance"
          content={limitations?.[1] || "Equal estimated distances can represent different circuit locations."} /></h4>
        <span className="small">Supported overlap {metres(overlap.start_m)} – {metres(overlap.end_m)}</span>
        {[profiles.a, profiles.b].some(profile => profile?.coverage?.complete === false)
          && <div className="small">Partial lap coverage</div>}
      </div>
      <div className="telemetry-legend">
        {["a", "b"].map(side => <span key={side} style={{ "--trace-color": PAIR_COLORS[side] }}>
          {side.toUpperCase()} · {profiles[side]?.driver}
        </span>)}
      </div>
    </div>

    <div className="telemetry-range">
      <label>Range start · {metres(domain[0])}
        <input type="range" min={0} max={lastIndex} value={first} aria-valuetext={metres(domain[0])}
          onChange={event => changeRange("start", Number(event.target.value))} />
      </label>
      <label>Range end · {metres(domain[1])}
        <input type="range" min={0} max={lastIndex} value={last} aria-valuetext={metres(domain[1])}
          onChange={event => changeRange("end", Number(event.target.value))} />
      </label>
      <button type="button" className="chip" disabled={!bounds} onClick={() => setBounds(null)}>Reset range</button>
    </div>

    <div className="telemetry-inspection">
      <label>Shared cursor · {metres(row.distance)}
        <input type="range" min={first} max={last} value={cursor} aria-valuetext={metres(row.distance)}
          onChange={event => inspect(Number(event.target.value))} />
      </label>
      <div className="telemetry-delta-reading">
        <span>Estimated time delta · B − A</span>
        <strong>{signedSeconds(row.delta_s)}</strong>
        <span>{leader ? `${profiles[leader]?.driver ?? leader.toUpperCase()} reached this estimated distance sooner`
          : row.delta_s === 0 ? "Equal estimated elapsed times" : "Timing unavailable at this distance"}</span>
      </div>
      <div className="telemetry-readings">
        <span>Reading</span><strong>A</strong><strong>B</strong>
        <span>Elapsed time (s)</span>
        <span>{reading("elapsed_s", row.a_elapsed_s)}</span><span>{reading("elapsed_s", row.b_elapsed_s)}</span>
        {visible.filter(({ key }) => key !== "delta_s").map(({ key, title, unit }) =>
          <React.Fragment key={key}>
            <span>{title}{unit && ` (${unit})`}</span>
            {["a", "b"].map(side => <span key={side}>{reading(key, row[`${side}_${key}`], row[`${side}_drsEligible`])}</span>)}
          </React.Fragment>)}
      </div>
    </div>

    <fieldset className="telemetry-visibility">
      <legend>Visible channels</legend>
      {channels.map(({ key, title }) => <label key={key}>
        <input type="checkbox" checked={!hidden.includes(key)} onChange={() => toggle(key)} /> {title}
      </label>)}
    </fieldset>
    {visible.filter(({ key }) => key === "speed" || key === "delta_s").map(channel => renderChart(channel, true))}
    {!channels.some(({ key }) => key === "delta_s") && <p className="small">Estimated time delta unavailable in this overlap.</p>}
    <div className="telemetry-supporting">
      {visible.filter(({ key }) => key !== "speed" && key !== "delta_s").map(channel => renderChart(channel))}
    </div>
  </section>;
}

function TelemetryChart({ channel, points, domain, cursor, large, inspectChart }) {
  const delta = channel.key === "delta_s";
  return <div className={`telemetry-aligned-chart ${large ? "telemetry-aligned-chart-large" : ""}`}>
    <h5>{channel.title}{channel.unit && ` (${channel.unit})`}</h5>
    <div className="telemetry-chart-area">
      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={points} onMouseMove={inspectChart} onClick={inspectChart}
          margin={{ top: 5, right: 24, bottom: 0, left: 0 }}>
          <CartesianGrid strokeDasharray="3 5" opacity={0.28} />
          <XAxis type="number" dataKey="distance" domain={domain} allowDataOverflow tickFormatter={metres} minTickGap={34} />
          <YAxis width={57} domain={channel.domain ?? (delta ? [min => Math.min(-.001, min), max => Math.max(.001, max)] : ["auto", "auto"])}
            ticks={channel.ticks} allowDecimals={!channel.step}
            tickFormatter={channel.ticks ? value => reading(channel.key, value) : delta ? signedSeconds : undefined} />
          {delta && <ReferenceLine y={0} stroke="#aeb9ca" strokeDasharray="5 4" />}
          <ReferenceLine x={cursor} stroke="#e4eaf5" />
          {(delta ? ["delta_s"] : ["a", "b"]).map(side => <Line key={side}
            type={channel.step ? "stepAfter" : "linear"} dataKey={delta ? side : `${side}_${channel.key}`}
            stroke={delta ? "#c1a9ff" : PAIR_COLORS[side]} strokeWidth={2}
            strokeDasharray={side === "b" ? "5 3" : undefined} connectNulls={false}
            dot={false} isAnimationActive={false} />)}
        </LineChart>
      </ResponsiveContainer>
    </div>
  </div>;
}
