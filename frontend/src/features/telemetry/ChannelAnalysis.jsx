import React, { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import InfoHint from "../../shared/InfoHint.jsx";
import { queries } from "../../shared/queries.js";
import { CHANNELS, PAIR_COLORS } from "./comparisonDisplay.js";
import { TraceChart } from "./Telemetry.jsx";
import {
  channelNames, channelsForSeason, compatibleCoverage, eventName, eventPoint, formatValue, gearLabel, sameLap,
} from "./channelDisplay.js";
import WindowMetrics from "./WindowMetrics.jsx";
import "./channelAnalysis.css";

const empty = [];
const phaseLabels = { full: "Full", partial: "Partial", off: "Off" };
const boundaryLabels = {
  transition: "Observed change", lap_start: "Lap start", lap_end: "Lap end",
  gap: "Sampling gap", missing: "Missing reading", unobserved: "Unobserved edge",
};
const show = formatValue;

export default function ChannelAnalysis({ season, roundNo, session, lanes, channel, setChannel, distanceFor, openCharts }) {
  const [pick, setPick] = useState(null);
  const lane = lanes.find(item => item.side === pick?.side);
  const data = lane?.state?.data;
  const event = pick?.channel === channel ? data?.channels?.[channel]?.events?.[pick.index] : null;
  const selected = event?.id === pick?.id && event ? event : null;
  const distance = selected ? distanceFor(lane.side, channel, data.lap, eventPoint(selected)) : null;
  const paired = lanes.length === 2 && lanes.every(item => item.state?.data?.channels?.[channel]?.available);
  const comparable = paired && compatibleCoverage(lanes[0].state.data, lanes[1].state.data, channel);

  return <section className="card channel-analysis" aria-label="Channel Analysis">
    <div className="channel-tabs" role="group" aria-label="Analysis channel">
      {channelsForSeason(season).map(key => <button type="button" key={key} className="chip"
        aria-pressed={channel === key} onClick={() => { setPick(null); setChannel(key); }}>{channelNames[key]}</button>)}
    </div>
    {!lanes.length && <p>Choose a driver and lap to analyse.</p>}
    <div className="channel-lanes">
      {lanes.map(item => <ChannelLane key={item.side} {...item} channel={channel}
        selected={selected && item.side === pick.side ? pick.index : null}
        onSelect={(index, id) => setPick({ side: item.side, channel, index, id })} />)}
    </div>
    {paired && <p className="small">{comparable ? "Both laps have complete coverage for this channel."
      : "Whole-lap comparison is unavailable for this channel. Each lap shows its own covered time."}</p>}
    {selected && <EventInspector key={`${lane.side}:${selected.id}`} {...{
      channel, data, distance, event: selected, lane, openCharts, season, roundNo, session,
    }} />}
  </section>;
}

function ChannelLane({ side, selection, state, channel, selected, onSelect }) {
  const data = state?.data;
  const summary = data?.channels?.[channel];
  const events = summary?.events ?? empty;
  const highlight = channel === "brake" ? "on" : "active";
  const exposure = summary?.exposure?.find(row => row.state === highlight);
  const thresholds = data?.thresholds_pct;
  const counts = summary?.counts;
  return <section className="channel-lane" data-side={side} style={{ "--trace-color": PAIR_COLORS[side] }}>
    <h4>{side.toUpperCase()} · {selection.driver}{data?.lap?.selected_lap != null && ` · Lap ${data.lap.selected_lap}`}</h4>
    {state?.isPending ? <p role="status">Loading channel analysis…</p>
      : state?.isError ? <p role="alert">Could not load channel analysis for this lap.</p>
      : !summary ? <p>{data?.reason === "channels_unavailable"
        ? "Channel Analysis is unavailable on this server or for this selection." : "Channel observations unavailable for this lap."}</p>
      : summary.reason === "unsupported" ? <p>Analysis is unsupported for this channel.</p>
      : <>
        <div className="channel-coverage small">
          {summary.available ? `${summary.complete ? "Complete" : "Partial"} coverage · ${show(summary.valid_s, "s")} of ${show(data.window_s, "s")} · ${show(summary.coverage_pct, "%")}`
            : "Insufficient supported time"}
          <InfoHint label="About channel coverage" content={`${summary.valid_samples} of ${data.lap.coverage.timestamp_count} lap observations classified. Percentages use covered time. ${data.lap.pit_status === "excursion" ? "Pit excursion recorded." : "Pit status unverified."}`} />
        </div>
        {data.lap.pit_status === "excursion" && <p className="small">Pit excursion recorded.</p>}
        {(channel === "brake" || channel === "drs") && <div className="channel-metric">
          <strong>{show(exposure?.pct, "%")}</strong>
          <span>{channel === "brake" ? "Brake applied" : "DRS active"} · {show(exposure?.seconds, "s")}<InfoHint
            label={channel === "brake" ? "About recorded brake application" : "About DRS status"}
            content={channel === "brake" ? "Binary brake application. Endpoint speed changes describe the event and can have multiple causes."
              : "Eligibility is classified as inactive. Unknown readings are excluded from covered time."} /></span>
          <small>{channel === "brake" ? `${show(counts?.application)} applications`
            : `${show(counts?.activation)} activations · ${show(counts?.deactivation)} deactivations`}</small>
        </div>}
        {channel === "throttle" && thresholds && <div>Pedal exposure <InfoHint label="Throttle thresholds"
          content={`Off at ≤${thresholds.off_max}%, full at ≥${thresholds.full_min}%, partial between them. Application at ≥${thresholds.apply_min}%, release at ≤${thresholds.off_max}%. Pedal position describes driver input.`} /></div>}
        {channel === "throttle" && summary.exposure && <ThrottleExposure exposure={summary.exposure} />}
        {channel === "gear" && summary.exposure && <GearOccupancy exposure={summary.exposure} />}
        {channel === "gear" && counts && <p className="small">{counts.upshift} upshifts · {counts.downshift} downshifts · {counts.multi_gear} multi-gear jumps</p>}
        {channel === "drs" && summary.codes && <p className="small">
          {summary.codes.some(code => code.state === "eligible") ? "Eligibility observed" : "No eligibility readings"}
          {summary.codes.some(code => code.state === "unknown") && " · Unknown readings present"}
        </p>}
        {events.length ? <EventTimeline {...{ events, channel, selected, onSelect }} duration={data.window_s} side={side} />
          : summary.available && <p className="small">No events observed in covered time.</p>}
      </>}
  </section>;
}

function ThrottleExposure({ exposure }) {
  return <>
    <div className="channel-exposure" aria-hidden="true">{exposure.map(row =>
      <span key={row.state} data-phase={row.state} style={{ width: `${row.pct}%` }} />)}</div>
    <div className="channel-exposure-labels">{exposure.map(row => <span key={row.state} data-phase={row.state}>
      {phaseLabels[row.state]} <b>{show(row.pct, "%")}</b> <small>{show(row.seconds, "s")}</small>
    </span>)}</div>
  </>;
}

function GearOccupancy({ exposure }) {
  return <ul className="channel-gears">{exposure.map(row => <li key={row.state}>
    <span>{gearLabel(row.state)}</span><span className="channel-gear-bar" aria-hidden="true">
      <i style={{ width: `${row.pct}%` }} /></span><span>{show(row.pct, "%")} · {show(row.seconds, "s")}</span>
  </li>)}</ul>;
}

function EventTimeline({ events, duration, side, channel, selected, onSelect }) {
  const index = selected ?? 0;
  const event = events[index];
  const x = time => 1000 * time / duration;
  const paths = useMemo(() => {
    const result = { observed: "", partial: "" };
    for (const item of events) {
      const start = 1000 * eventPoint(item).elapsed_s / duration;
      const end = 1000 * item.end?.elapsed_s / duration;
      const kind = item.complete === false ? "partial" : "observed";
      result[kind] += end > start ? `M${start} 10H${end}` : `M${start} 3V17`;
    }
    return result;
  }, [duration, events]);
  function choose(i) {
    onSelect(i, events[i].id);
  }
  function pickAt(e) {
    const { left, width } = e.currentTarget.getBoundingClientRect();
    const target = duration * (e.clientX - left) / width;
    let nearest = 0;
    let best = Infinity;
    events.forEach((item, i) => {
      const start = eventPoint(item).elapsed_s;
      const distance = Math.max(start - target, target - (item.end?.elapsed_s ?? start), 0);
      if (distance < best) { nearest = i; best = distance; }
    });
    choose(nearest);
  }
  return <div className="channel-events">
    <button type="button" className="channel-timeline" aria-label={`Select ${side.toUpperCase()} timeline event`}
      onClick={e => e.detail === 0 ? choose(index) : pickAt(e)}>
      <svg viewBox="0 0 1000 20" preserveAspectRatio="none" aria-hidden="true">
        <path d={paths.observed} />
        <path d={paths.partial} className="channel-partial" />
        {selected != null && <line x1={x(eventPoint(event).elapsed_s)} x2={x(eventPoint(event).elapsed_s)} y1="0" y2="20" />}
      </svg>
    </button>
    <div className="channel-axis small"><span>Lap start</span><span>{show(duration, "s")}</span></div>
    <div className="channel-event-controls">
      <button type="button" className="chip" onClick={() => choose(index - 1)} disabled={index === 0}>Previous</button>
      <button type="button" className="chip" aria-pressed={selected != null} onClick={() => choose(index)}>
        {index + 1} / {events.length} · {eventName(event, channel)}
      </button>
      <button type="button" className="chip" onClick={() => choose(index + 1)} disabled={index === events.length - 1}>Next</button>
    </div>
  </div>;
}

function EventInspector({ channel, data, distance, event, lane, openCharts, season, roundNo, session }) {
  const [traceOpen, setTraceOpen] = useState(false);
  const point = eventPoint(event);
  return <section className="channel-inspector" aria-label="Native event inspection">
    <h4>{lane.side.toUpperCase()} · {eventName(event, channel)}</h4>
    <p>Elapsed {show(point.elapsed_s, "s")}{event.end && ` → ${show(event.end.elapsed_s, "s")}`}
      {" · "}Estimated distance {show(point.estimated_distance_m, "m")}</p>
    <p className="small">Start UTC {point.utc ?? "Unavailable"}{event.end && ` · End UTC ${event.end.utc ?? "Unavailable"}`}</p>
    {event.end && <p>Supported duration {show(event.supported_s, "s")}
      {" · "}{boundaryLabels[event.start_reason]} → {boundaryLabels[event.end_reason]}</p>}
    {channel === "brake" && <p>Speed {show(event.start_kmh, "km/h")} → {show(event.end_kmh, "km/h")}
      {" · "}Speed reduction {show(event.speed_reduction_kmh, "km/h")}</p>}
    {channel === "throttle" && <p>Pedal position {show(event.from, "%")} → {show(event.to, "%")}</p>}
    {event.window && <details>
      <summary>Event context · up to 1 s before and after</summary>
      <WindowMetrics season={season} start={event.window.start_s} end={event.window.end_s} metrics={event.window.metrics} />
    </details>}
    {distance != null
      ? <button type="button" className="chip" onClick={() => openCharts(distance)}>Inspect in synchronized charts</button>
      : Number.isFinite(point.elapsed_s) && <button type="button" className="chip" aria-expanded={traceOpen}
        onClick={() => setTraceOpen(open => !open)}>{traceOpen ? "Hide individual trace" : "Inspect elapsed-time trace"}</button>}
    {traceOpen && distance == null && <EventTrace {...{ season, roundNo, session, lane, data, channel, point }} />}
  </section>;
}

function EventTrace({ season, roundNo, session, lane, data, channel, point }) {
  const { driver, lap } = lane.selection;
  const state = useQuery(queries.trace(season, roundNo, session, driver, lap));
  const trace = state.data;
  const definition = CHANNELS.find(item => item.key === channel);
  if (state.isPending) return <p role="status">Loading trace…</p>;
  if (!trace?.coordinates?.elapsed_s || !sameLap(data.lap, { ...trace, selected_lap: trace.lap?.selected })
      || !trace.samples?.some(row => Number.isFinite(row[channel]))) return <p>Elapsed-time trace unavailable for this event.</p>;
  return <TraceChart trace={trace} card={{ ...definition, dataKey: channel, key: `event-${channel}` }}
    selectedDriverColor={PAIR_COLORS[lane.side]} markerElapsed={point.elapsed_s} />;
}
