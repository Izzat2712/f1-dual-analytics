import React, { memo, useCallback, useMemo, useState } from "react";
import { formatMetricSeconds } from "../../shared/formatting.js";
import { DISTANCE, PAIR_COLORS } from "./comparisonDisplay.js";
import { PlaybackControls, usePlayback } from "./PlaybackControls.jsx";
import { stepTime, timeIndex } from "./playbackClock.js";
import {
  chartPath, eventCursor, eventTypes, hasPosition, hudValue, inspectTime, percentage, prepareReplay,
  replayMessage,
} from "./replayDisplay.js";
import ReplayMap from "./ReplayMap.jsx";
import "./circuitReplay.css";

export default function CircuitReplay({ choices, side, state, setSide, initialMarker, season, distanceFor, openCharts }) {
  const trace = state.data;
  const message = replayMessage(trace);
  return <section className="circuit-replay" style={{ "--driver": PAIR_COLORS[side] }}>
    <div className="replay-bar">
      <h4>Circuit Replay</h4>
      <div className="replay-group" role="group" aria-label="Replay lap">
        {choices.map(choice => <button type="button" key={choice.side} aria-pressed={side === choice.side}
          style={{ "--driver": PAIR_COLORS[choice.side] }} onClick={() => setSide(choice.side)}>
          {choice.side.toUpperCase()} · {choice.driver} · {choice.lap === "fastest" ? "Fastest" : "L" + choice.lap}
        </button>)}
      </div>
    </div>
    {!side ? <p role="status">Choose a driver and lap above to open replay.</p>
      : state.isPending ? <p role="status">Loading recorded locations…</p>
      : state.isError ? <p role="alert">Could not load this lap. <button type="button" onClick={() => state.refetch()}>Retry</button></p>
      : <>
        {message && <p role="status">{message}</p>}
        {trace?.samples?.length > 0 && trace.coordinates?.frame === "openf1_native_xyz" &&
          <Player key={state.dataUpdatedAt} {...{ trace, season, distanceFor, openCharts, initialMarker }} showMap={!message} />}
      </>}
  </section>;
}

function Player({ trace, season, initialMarker, showMap, distanceFor, openCharts }) {
  const model = useMemo(() => prepareReplay(trace, season), [trace, season]);
  const [initial] = useState(() => initialMarker && model.events.find(e =>
    e.key === "sector" && e.utc === initialMarker.utc && e.elapsed_s === initialMarker.elapsed_s && hasPosition(e.position)));
  const [clock, send] = usePlayback(model.start, model.end, initial?.elapsed_s);
  const [visible, setVisible] = useState(["brake", "sector"]);
  const [selected, setSelected] = useState(initial ?? null);
  const events = useMemo(() => model.events.filter(e => visible.includes(e.key)), [model, visible]);
  const seek = useCallback(time => {
    send("seek", time);
    setSelected(null);
  }, [send]);
  const chooseEvent = useCallback(event => {
    send("seek", event.elapsed_s);
    setSelected(event);
  }, [send]);
  const { time, playing } = clock;
  const { active, previous, next } = eventCursor(events, time, selected);
  const frame = inspectTime(model, time);
  const position = active?.position ?? frame.position;
  const distance = !playing && frame.utc && Number.isFinite(frame[DISTANCE])
    ? distanceFor(trace.lap, frame) : null;

  return <>
    <div className={showMap ? "replay-stage" : "replay-stage replay-time-only"}>
      <div className="replay-console">
        {showMap && <ReplayMap {...{ model, trace, position, events, chooseEvent, seek }}
          active={active?.id} pause={() => send("pause")} />}
        <PlaybackControls rows={model.rows} {...{ clock, send, seek }} />
      </div>
      <Hud {...{ trace, frame, model, position }} />
    </div>
    <div className="replay-analysis">
      <div className="replay-panel">
        <div className="replay-bar">
          <h5>Lap telemetry</h5>
          {distance != null && <button type="button" onClick={() => openCharts(distance)}>Open comparison at {Math.round(distance)} m</button>}
        </div>
        <Charts {...{ model, seek, time }} />
      </div>
      <div className="replay-panel">
        <h5>Lap events</h5>
        <Categories {...{ model, visible, setVisible }} />
        <EventInspector {...{ events, active, previous, next, chooseEvent }} />
      </div>
    </div>
  </>;
}

const labels = { speed: "Speed", gear: "Gear", throttle: "Throttle", brake: "Brake", rpm: "RPM", drs: "DRS" };
const colors = { speed: "var(--driver)", throttle: "#54e6ac", brake: "#ff6969", gear: "#ffc65c", rpm: "#cba4ff", drs: "#57d6cb" };

function Hud({ trace, frame, model, position }) {
  const car = frame.car_status;
  return <section className="replay-panel replay-hud" aria-label="Current lap readings">
    <div className="replay-bar">
      <h5>{trace.lap.driver}</h5>
      <b>Lap {trace.lap.selected_lap}</b>
    </div>
    <div className="replay-values">
      {model.channels.map(({ key, unit }) => <div key={key} className={"replay-" + key} style={{ "--channel": colors[key] }}>
        <span>{labels[key]} {key !== "rpm" && unit}</span>
        <strong>{hudValue(model, frame, key)}</strong>
        {["throttle", "brake"].includes(key) && Number.isFinite(frame[key]) &&
          <div className="replay-meter"><i style={{ width: frame[key] + "%" }} /></div>}
      </div>)}
      {model.hasDistance && <div><span>Est. distance (m)</span><strong>{hudValue(model, frame, DISTANCE)}</strong></div>}
    </div>
    <div className="replay-evidence">
      <span>{hasPosition(position) ? position.status === "native" ? "Recorded position" : "Interpolated position" : "No position"}</span>
      <span>{car === "native" ? "Recorded telemetry" : car === "interpolated" ? "Interpolated telemetry" : "No telemetry"}</span>
    </div>
  </section>;
}

const ChartLines = memo(function ChartLines({ model }) {
  return model.channels.map(channel => {
    const { key, step } = channel;
    const { path, max } = chartPath(model, channel);
    return <div className="replay-chart-row" key={key}>
      <div>{labels[key]}<small>{!path ? "No data" : key === "brake" || key === "drs" ? "Off / On"
        : `0 – ${Math.ceil(max)} ${channel.unit ?? ""}`}</small></div>
      <svg aria-hidden="true" viewBox="0 0 1000 100" preserveAspectRatio="none">
        <path d={path} stroke={colors[key]} strokeWidth="2" strokeLinejoin={step ? "miter" : "round"}
          strokeLinecap="round" vectorEffect="non-scaling-stroke" fill="none" />
      </svg>
    </div>;
  });
});

function Charts({ model, time, seek }) {
  function inspect(e) {
    const box = e.currentTarget.getBoundingClientRect();
    const ratio = Math.max(0, Math.min(1, (e.clientX - box.left) / box.width));
    const target = model.start + (model.end - model.start) * ratio;
    const i = timeIndex(model.rows, target);
    const a = model.rows[i - 1], b = model.rows[i];
    const nearest = !a || (b && b.elapsed_s - target < target - a.elapsed_s) ? b : a;
    const pixels = Math.abs(percentage(model, nearest.elapsed_s) - ratio * 100) * box.width / 100;
    seek(pixels < 5 ? nearest.elapsed_s : target);
  }
  return <div className="replay-charts">
    <ChartLines model={model} />
    <div className="replay-cursor" role="slider" tabIndex={0} aria-label="Inspect lap charts"
      aria-valuemin={model.start} aria-valuemax={model.end} aria-valuenow={time} aria-valuetext={formatMetricSeconds(time)}
      onKeyDown={e => {
        if (e.key === "Home") seek(model.start);
        else if (e.key === "End") seek(model.end);
        else if (["ArrowRight", "ArrowUp"].includes(e.key)) seek(stepTime(model.rows, time, 1) ?? model.end);
        else if (["ArrowLeft", "ArrowDown"].includes(e.key)) seek(stepTime(model.rows, time, -1) ?? model.start);
        else return;
        e.preventDefault();
      }} onPointerDown={e => {
        if (!e.isPrimary || e.button !== 0) return;
        e.currentTarget.setPointerCapture(e.pointerId);
        inspect(e);
      }} onPointerMove={e => { if (e.currentTarget.hasPointerCapture(e.pointerId)) inspect(e); }}>
      <i style={{ left: percentage(model, time) + "%" }} />
    </div>
    <div className="replay-bar">
      {[0, .25, .5, .75, 1].map(f => <span key={f}>{(model.start + f * (model.end - model.start)).toFixed(1)}s</span>)}
    </div>
  </div>;
}

const Categories = memo(function Categories({ model, visible, setVisible }) {
  const keys = new Set(model.events.map(e => e.key));
  return <div role="group" aria-label="Visible event categories" className="replay-group replay-filters">
    {Object.entries(eventTypes).map(([key, [name, color]]) => keys.has(key) && <button type="button" key={key}
      style={{ "--driver": color }} aria-pressed={visible.includes(key)}
      onClick={() => setVisible(current => current.includes(key) ? current.filter(k => k !== key) : [...current, key])}>
      {name}
    </button>)}
  </div>;
});

const EventMenu = memo(function EventMenu({ events, chooseEvent, active }) {
  return <select aria-label="Seek to event" value={active ?? ""}
    onChange={e => chooseEvent(events.find(event => event.id === e.target.value))}>
    <option value="" disabled>Jump to event</option>
    {events.map(event => <option key={event.id} value={event.id}>
      {formatMetricSeconds(event.elapsed_s)} · {event.label}{!hasPosition(event.position) && " · Time only"}
    </option>)}
  </select>;
});

function EventInspector({ events, active, previous, next, chooseEvent }) {
  if (!events.length) return <p>No events visible for this lap.</p>;
  const current = active ?? next ?? previous;
  return <div className="replay-events">
    <EventMenu {...{ events, chooseEvent }} active={active?.id} />
    <div className="replay-highlight" style={{ "--event": eventTypes[current.key][1] }}>
      <span>{active ? "At cursor" : next ? "Next event" : "Last event"} · {formatMetricSeconds(current.elapsed_s)}</span>
      <strong>{current.label}</strong>
      <span>{!hasPosition(current.position) ? "Time only" : current.position.status === "native" ? "Recorded position" : "Interpolated position"}</span>
    </div>
    <div className="replay-group">
      <button type="button" disabled={!previous} onClick={() => chooseEvent(previous)}>Previous</button>
      <button type="button" disabled={!next} onClick={() => chooseEvent(next)}>Next</button>
    </div>
  </div>;
}
