import React, { memo, useLayoutEffect, useMemo, useRef, useState } from "react";
import { driverCode, formatMetricSeconds } from "../../shared/formatting.js";
import { eventTypes, hasPosition } from "./replayDisplay.js";
import { mapChoices, missing, modes, palettes, prepareTrack, projectXY, trackPaths } from "./replayMap.js";

const origin = { zoom: 1, x: 0, y: 0 };
const panKeys = { ArrowLeft: [-1, 0], ArrowRight: [1, 0], ArrowUp: [0, -1], ArrowDown: [0, 1] };
const clamp = (v, bound) => Math.max(-bound, Math.min(bound, v));

const Track = memo(function Track({ model, points, mode }) {
  const paths = useMemo(() => trackPaths(model, points, mode), [model, points, mode]);
  return <g fill="none" strokeLinecap="round" pointerEvents="none">
    {[...paths].map(([color, d]) => <path key={color} d={d} stroke={color}
      vectorEffect="non-scaling-stroke" strokeWidth={color === missing ? 3 : 6}
      strokeDasharray={color === missing ? "3 5" : undefined} />)}
  </g>;
});

const Pins = memo(function Pins({ pins, active }) {
  return pins.map(({ event, x, y }) => {
    const selected = event.id === active;
    return <g key={event.id} transform={`translate(${x} ${y})`} className="replay-pin" data-id={event.id}>
      <title>{event.label} · {formatMetricSeconds(event.elapsed_s)}</title>
      <circle r={10} fill="transparent" />
      <circle r={selected ? 8 : 5} fill={eventTypes[event.key][1]} stroke={selected ? "white" : "#0c1220"} strokeWidth={2} />
      {event.key === "sector" && <text y={-12} textAnchor="middle">S{event.after_sector} est.</text>}
    </g>;
  });
});

const Legend = memo(function Legend({ mode }) {
  if (mode === "neutral") return <span>Recorded path</span>;
  const colors = palettes[mode];
  return <div className="replay-legend">
    {mode === "brake" ? <><i style={{ background: colors[1] }} />Applied<i style={{ background: colors[0] }} />Released</>
      : <>0<span style={{ background: `linear-gradient(90deg, ${colors.join(",")})` }} />
        {mode === "speed" ? "320+ km/h" : "100%"}</>}
    <i style={{ borderTop: "3px dashed " + missing }} />Unavailable
  </div>;
});

export default function ReplayMap({ model, trace, position, events, active, chooseEvent, seek, pause }) {
  const surface = useRef(null);
  const drag = useRef(null);
  const [size, setSize] = useState({ width: 800, height: 460 });
  const [camera, setCamera] = useState(origin);
  const [mode, setMode] = useState(model.hasSpeed ? "speed" : "neutral");
  const [choices, setChoices] = useState([]);
  const { width, height } = size;

  useLayoutEffect(() => {
    const observer = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect;
      setSize({ width, height });
    });
    // Observe the fixed viewport, never the changing SVG contents.
    observer.observe(surface.current);
    return () => observer.disconnect();
  }, []);

  const project = useMemo(() => projectXY(trace.bounds, width, height), [trace.bounds, width, height]);
  const points = useMemo(() => prepareTrack(model, project), [model, project]);
  const { zoom, x, y } = camera;
  const tx = width / 2 * (1 - zoom) - x * zoom;
  const ty = height / 2 * (1 - zoom) - y * zoom;
  const screen = useMemo(() => p => {
    const point = project(p);
    return { x: point.x * zoom + tx, y: point.y * zoom + ty };
  }, [project, zoom, tx, ty]);
  const pins = useMemo(() => events.filter(e => hasPosition(e.position))
    .map(event => ({ event, ...screen(event.position) })), [events, screen]);
  const marker = hasPosition(position) ? screen(position) : null;
  const offscreen = marker && (marker.x < 0 || marker.x > width || marker.y < 0 || marker.y > height);

  function move(scale, cx, cy) {
    const zoom = Math.max(1, Math.min(8, scale));
    setCamera({ zoom, x: clamp(cx, width / 2 * (1 - 1 / zoom)), y: clamp(cy, height / 2 * (1 - 1 / zoom)) });
    setChoices([]);
  }
  function pan([dx, dy]) {
    move(zoom, x + dx * width / 5 / zoom, y + dy * height / 5 / zoom);
  }
  function down(e) {
    if (!e.isPrimary || e.button !== 0) return;
    drag.current = { clientX: e.clientX, clientY: e.clientY, x, y, moved: false,
      pin: e.target.closest(".replay-pin")?.dataset.id };
    e.currentTarget.setPointerCapture(e.pointerId);
  }
  function dragMap(e) {
    const start = drag.current;
    if (!start || !e.isPrimary) return;
    const dx = e.clientX - start.clientX, dy = e.clientY - start.clientY;
    if (Math.hypot(dx, dy) > 4) start.moved = true;
    if (start.moved && zoom > 1) move(zoom, start.x - dx / zoom, start.y - dy / zoom);
  }
  function selectChoice(choice) {
    if (choice.id) chooseEvent(choice);
    else seek(choice.elapsed_s);
    setChoices([]);
  }
  function pick(e) {
    const start = drag.current;
    drag.current = null;
    if (!start || start.moved || !e.isPrimary) return;
    const box = e.currentTarget.getBoundingClientRect();
    const px = e.clientX - box.left, py = e.clientY - box.top;
    const local = { x: (px - tx) / zoom, y: (py - ty) / zoom };
    const hits = start.pin
      ? pins.filter(p => p.event.id === start.pin || Math.hypot(p.x - px, p.y - py) <= 10).map(p => p.event)
      : mapChoices(points, local, (e.pointerType === "touch" ? 14 : 8) / zoom).map(elapsed_s => ({ elapsed_s }));
    if (hits.length === 1) return selectChoice(hits[0]);
    if (hits.length > 1) pause();
    setChoices(hits);
  }
  return <div className="replay-map">
    <div className="replay-bar">
      <div className="replay-group" role="group" aria-label="Map colour">
        {Object.entries(modes).map(([key, name]) => <button key={key} type="button"
          aria-pressed={key === mode} onClick={() => setMode(key)}>{name}</button>)}
      </div>
      <Legend mode={mode} />
    </div>
    <div className="replay-surface" ref={surface}>
      <svg role="group" tabIndex={0}
        aria-label="Recorded trajectory. Select a path to seek. Use plus and minus to zoom, arrows to pan, Home to reset."
        style={{ touchAction: zoom > 1 ? "none" : "pan-y", cursor: zoom > 1 ? "grab" : "crosshair" }}
        onKeyDown={e => {
          if (panKeys[e.key]) pan(panKeys[e.key]);
          else if (e.key === "Home") move(1, 0, 0);
          else if (["+", "=", "-"].includes(e.key)) move(zoom * (e.key === "-" ? 1 / 1.5 : 1.5), x, y);
          else return;
          e.preventDefault();
        }} onPointerDown={down} onPointerMove={dragMap} onPointerUp={pick} onPointerCancel={() => { drag.current = null; }}>
        <g transform={`translate(${tx} ${ty}) scale(${zoom})`}>
          <Track {...{ model, points, mode }} />
        </g>
        <Pins {...{ pins, active }} />
        {marker && !offscreen && <g pointerEvents="none" transform={`translate(${marker.x} ${marker.y})`}>
          <circle r={17} fill="var(--driver)" opacity=".25" />
          <circle r={9} fill="var(--driver)" stroke="white" strokeWidth="2.5" />
          <g transform={`translate(${Math.max(26, Math.min(marker.x, width - 26)) - marker.x} ${marker.y < 44 ? 26 : -26})`}>
            <rect x="-23" y="-11" width="46" height="22" rx="5" fill="var(--driver)" />
            <text textAnchor="middle" y="5" fill="#09121c">{driverCode(trace.lap.driver)}</text>
          </g>
        </g>}
      </svg>
      {(!marker || offscreen) && <span className="replay-map-note">
        {offscreen ? "Driver outside view · Reset to fit" : "Position unavailable at this time"}
      </span>}
    </div>
    <div className="replay-bar replay-camera">
      <span>{trace.provenance?.position === "openf1_location" && "OpenF1 · "}Approximate recorded locations
        {trace.coverage?.coverage_pct < 100 && " · Partial spatial coverage"}</span>
      <div className="replay-group" role="group" aria-label="Map view">
        <button type="button" aria-label="Zoom out" disabled={zoom <= 1} onClick={() => move(zoom / 1.5, x, y)}>−</button>
        <button type="button" aria-label="Zoom in" disabled={zoom >= 8} onClick={() => move(zoom * 1.5, x, y)}>+</button>
        {zoom > 1 && Object.entries(panKeys).map(([key, direction], i) => <button type="button" key={key}
          aria-label={"Pan " + key.slice(5)} onClick={() => pan(direction)}>{"←→↑↓"[i]}</button>)}
        <button type="button" onClick={() => move(1, 0, 0)}>Reset</button>
      </div>
    </div>
    {choices.length > 0 && <div className="replay-bar replay-pick">
      <label>Several nearby observations
        <select value="" onChange={e => selectChoice(choices[Number(e.target.value)])}>
          <option value="" disabled>Choose a time</option>
          {choices.map((choice, i) => <option key={choice.id ?? choice.elapsed_s} value={i}>
            {formatMetricSeconds(choice.elapsed_s)} {choice.label}
          </option>)}
        </select>
      </label>
      <button type="button" onClick={() => setChoices([])}>Cancel</button>
    </div>}
  </div>;
}
