import React, { memo, useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { queries } from "../../shared/queries.js";
import { DriverAvatar, TeamLogo } from "../../shared/IdentityImages.jsx";
import { colorForTeam } from "../../shared/chartColors.js";
import { clock, gapMessage, qualifies, second, snapshot, timing, trace, windowAt } from "./raceGapsDisplay.js";
import "./raceGaps.css";

const color = (d, season) => colorForTeam(d.team, "#94a3b8", season);
const name = d => d.driver || "#" + d.number;
const ticks = [0, .25, .5, .75, 1];
const label = kind => kind.replaceAll("_", " ");

function Choices({ title, options, value, change }) {
  return <div className="rg-choices" role="group" aria-label={title}>
    {options.map(([key, text]) => <button key={key} type="button" aria-pressed={value === key}
      onClick={() => change(key)}>{text}</button>)}
  </div>;
}

const Plot = memo(function Plot({ data, selected, select, metric, start, end, threshold, seek }) {
  const x = time => (time - start) / (end - start) * 800;
  let max = 1;
  for (const d of data.drivers) {
    for (const s of d.samples) {
      if (s[0] >= start && s[0] <= end && typeof s[metric] === "number") max = Math.max(max, s[metric]);
    }
  }
  const y = value => 288 - 260 * value / max;
  const series = data.drivers.map(d => ({
    d, ...trace(d.samples, metric, start, end, data.fresh_us, x, y, d === selected ? threshold : -1),
  })).sort((a, b) => Number(a.d === selected) - Number(b.d === selected));
  const active = series.at(-1);
  return <>
    <div className="rg-axis">{ticks.map(f => <span key={f} style={{ bottom: (342 - y(f * max)) / 342 * 100 + "%" }}>
      {(max * f).toFixed(max < 10 ? 2 : 1)}</span>)}</div>
    <svg viewBox="0 0 800 342" preserveAspectRatio="none" role="img" aria-label="Recorded progression in seconds by UTC time">
      {ticks.map(f => <path key={f} d={`M0 ${y(f * max)}h800 M${800 * f} 28v260`} stroke="#ffffff18" />)}
      {data.interruptions.map(([a, b, kind], i) => b > start && a < end &&
        <rect key={i} x={x(a)} width={x(b) - x(a)} y="16" height="272" fill="#ffc04425">
          <title>{label(kind)} · {clock(a)} – {clock(b)}</title>
        </rect>)}
      {series.map(({ d, line }) => line && <path key={d.number} d={line} fill="none" stroke={color(d, data.season)}
        strokeWidth={d === selected ? 3 : 1.8} strokeLinecap="round" vectorEffect="non-scaling-stroke"
        className={d === selected ? "rg-focus" : "rg-line"} onClick={() => select(d.number)}>
        <title>{name(d)}</title>
      </path>)}
      {data.pits.map(([t, number], i) => number === selected.number && t >= start && t <= end &&
        <path key={i} d={`M${x(t)} 12v276`} stroke="#e8aaff" strokeWidth="3" strokeDasharray="6 4"
          onClick={e => { e.stopPropagation(); seek(t); }}><title>Pit · {clock(t, true)}</title></path>)}
      <path d={active.laps} stroke="#8ebcff" strokeWidth="3" />
      <path d={active.highlights} stroke="#51efc2" strokeWidth="3" />
    </svg>
    <div className="rg-times">{ticks.map(f => <span key={f}>{clock(start + (end - start) * f)}</span>)}</div>
  </>;
});

function Workstation({ data }) {
  const { coverage, drivers, season, round } = data;
  const [number, select] = useState(null);
  const [metric, setMetric] = useState(1);
  const [threshold, setThreshold] = useState(1);
  const [time, seek] = useState(null);
  const [zoom, setZoom] = useState({ minutes: 0, anchor: coverage.first_us });
  const selected = drivers.find(d => d.number === number) || drivers.find(d => d.valid_intervals) || drivers[0];
  const [start, end] = windowAt(coverage, zoom.minutes, zoom.anchor);
  const initial = selected.samples.find(s => s[1] != null || s[2] != null) || selected.samples[0];
  const cursor = Math.max(start, Math.min(end, time ?? initial[0]));
  const tower = snapshot(data, cursor, selected.number, metric);
  const { sample, value } = tower.find(row => row.selected);
  const identify = n => n == null ? "—" : drivers.find(d => d.number === n)?.driver || "#" + n;
  const close = selected.close.find(row => row.seconds === threshold);
  const delta = selected.gap_change;
  const context = sample ? data.interruptions.filter(([a, b]) => a <= sample[0] && sample[0] < b) : [];
  const visits = data.pits.filter(([t, n]) => n === selected.number && start <= t && t <= end);
  const points = useMemo(() => selected.samples.filter(s => s[0] >= start && s[0] <= end), [selected, start, end]);
  const prev = points.findLast(s => s[0] < cursor);
  const next = points.find(s => s[0] > cursor);
  const previousClose = points.findLast(s => s[0] < cursor && qualifies(s, threshold));
  const nextClose = points.find(s => s[0] > cursor && qualifies(s, threshold));
  function point(event) {
    const rect = event.currentTarget.getBoundingClientRect();
    seek(Math.round(start + (event.clientX - rect.left) / rect.width * (end - start)));
  }
  return <div className="rg-layout" style={{ "--accent": color(selected, season) }}>
    <div className="rg-main">
      <header className="rg-row">
        <div className="rg-driver">
          {selected.driver && <DriverAvatar driverName={selected.driver} season={season} roundNo={round} />}
          <div><strong>{name(selected)}</strong><small>{selected.team && selected.team + " · "}{selected.count.toLocaleString()} samples</small></div>
          {selected.team && <TeamLogo teamName={selected.team} season={season} roundNo={round} />}
        </div>
        <div><small>{metric === 1 ? "Gap to leader" : "Interval ahead"}</small><b className="rg-big">{timing(value)}</b></div>
      </header>
      <div className="rg-row">
        <Choices title="Measurement" options={[[1, "Gap to leader"], [2, "Interval"]]} value={metric} change={setMetric} />
        <Choices title="Window around cursor" options={[[0, "Full"], [15, "15 min"], [5, "5 min"], [1, "1 min"]]}
          value={zoom.minutes} change={minutes => setZoom({ minutes, anchor: cursor })} />
      </div>
      <div className="rg-plot" onClick={point} onPointerMove={e => { if (e.buttons === 1) point(e); }}>
        <Plot {...{ data, selected, select, metric, start, end, threshold, seek }} />
        <i style={{ left: (cursor - start) / (end - start) * 100 + "%" }} />
      </div>
      <div className="rg-key">
        <span>Seconds · UTC</span><span>Selected driver</span>
        <span style={{ color: "#8ebcff" }}>┃ Lap deficit</span><span style={{ color: "#51efc2" }}>┃ Close</span>
        {!!visits.length && <span style={{ color: "#e8aaff" }}>┇ Pit</span>}
        {!!data.interruptions.length && <span style={{ color: "#ffc044" }}>▨ Interruption</span>}
      </div>
      <div className="rg-seek">
        <button type="button" aria-label="Previous observation" disabled={!prev} onClick={() => seek(prev[0])}>‹</button>
        <input type="range" aria-label="Timing cursor" min={start} max={end} step="1" value={cursor}
          aria-valuetext={clock(cursor, true) + " UTC"} onChange={e => seek(Number(e.target.value))}
          onKeyDown={e => {
            if (["ArrowLeft", "ArrowRight"].includes(e.key)) {
              e.preventDefault();
              seek(Math.max(start, Math.min(end, cursor + (e.key === "ArrowLeft" ? -second : second))));
            }
          }} />
        <button type="button" aria-label="Next observation" disabled={!next} onClick={() => seek(next[0])}>›</button>
        <b>{clock(cursor, true)} UTC</b>
      </div>
      <section className="rg-close" aria-label="Close running">
        <div className="rg-row"><strong>Close running <span className="rg-help" tabIndex="0" aria-label="Close running definition">ⓘ
          <span role="tooltip">Intervals at or below the threshold divided by all numeric intervals for this driver. Includes pit and interruption samples.</span>
        </span></strong>
          <Choices title="Maximum interval" options={selected.close.map(c => [c.seconds, c.seconds.toFixed(1) + " s"])}
            value={threshold} change={setThreshold} /></div>
        <div className="rg-row"><b>{close.percent == null ? "—" : close.percent + "%"}</b>
          <span>{close.count} / {selected.valid_intervals} timed intervals · full session</span></div>
        <meter value={close.percent ?? 0} min="0" max="100" aria-label="Share of interval samples" />
        <div className="rg-key">
          <button type="button" disabled={!previousClose} onClick={() => seek(previousClose[0])}>‹ Previous close sample</button>
          <button type="button" disabled={!nextClose} onClick={() => seek(nextClose[0])}>Next close sample ›</button>
        </div>
      </section>
      <div className="rg-inspect">
        <div><small>Observed UTC</small>{sample ? clock(sample[0], true) : "No fresh sample"}</div>
        <div><small>Gap to leader</small>{timing(sample?.[1])}</div>
        <div className={qualifies(sample, threshold) ? "rg-lit" : ""}><small>Interval</small>{timing(sample?.[2])}</div>
        <div><small>Leader at sample</small>{identify(sample?.[5])}</div>
        <div><small>Ahead in order</small>{identify(sample?.[4])}</div>
        <div><small>First → last gap to leader</small>{delta ? (delta.value > 0 ? "+" : "") + delta.value + (delta.unit === "seconds" ? " s" : Math.abs(delta.value) === 1 ? " lap" : " laps") : "—"}</div>
      </div>
      <div className="rg-key">
        {context.map(([a,b,kind]) => <span key={kind + a}>{label(kind)} · {clock(a)} – {clock(b)}</span>)}
        {visits.map(([t], i) => <button key={i} type="button" onClick={() => seek(t)}>Pit · {clock(t)}</button>)}
      </div>
      <details><summary>Reading the timing</summary>
        Click a trace or drag the cursor. Positions use the latest unique order within eight seconds before each sample.
        Order cannot establish physical adjacency. Gap changes compare the respective leaders at the two endpoints.
        Close running counts observations, including possible pit and interruption readings. It measures neither duration nor DRS eligibility.
        Only cached events are shown. Missing messages leave conditions unknown.
      </details>
    </div>
    <aside aria-label="Timing tower">
      <div className="rg-row"><strong>Timing tower</strong><small>Sample position · age</small></div>
      {tower.map(row => <button type="button" key={row.driver.number} aria-pressed={row.selected}
        style={{ "--team": color(row.driver, season) }} onClick={() => { seek(cursor); select(row.driver.number); }}>
        <b>{row.sample?.[3] ?? "–"}</b>
        {row.driver.driver ? <DriverAvatar driverName={row.driver.driver} season={season} roundNo={round} /> : <span />}
        <span>{name(row.driver)}</span><b>{timing(row.value)}<small>{row.sample ? ((cursor - row.sample[0]) / second).toFixed(1) + " s ago" : "—"}</small></b>
      </button>)}
    </aside>
  </div>;
}

export default function RaceGaps({ season, roundNo, session }) {
  const { data, error, isPending, isFetching, refetch } = useQuery(queries.raceGaps(season, roundNo, session, true));
  return <section className="card rg" aria-label="Race Gaps">
    <div className="rg-row"><h3>Race Gaps</h3>
      {data?.source === "openf1" && <small>OpenF1 · {data.coverage.count.toLocaleString()} observations</small>}</div>
    {isPending ? <p role="status">Loading measured intervals…</p> : data?.availability === "available"
      ? <Workstation data={data} /> : <p role="status">{gapMessage(data, error)}</p>}
    {(data?.availability === "retrieval_failed" || (error && error.status !== 404)) &&
      <button type="button" disabled={isFetching} onClick={() => refetch()}>Retry</button>}
  </section>;
}
