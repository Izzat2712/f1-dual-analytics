import React, { useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { sourceLabel } from "../../shared/attribution.js";
import { DriverAvatar, TeamLogo } from "../../shared/IdentityImages.jsx";
import { queries } from "../../shared/queries.js";
import {
  countText, eventType, FILTERS, filterEvents, orderEvents, prepareTimeline, raceControlError, selectedEvent, SUMMARY,
} from "./raceControlDisplay.js";
import "./raceControl.css";

const intervalLabels = {
  red_flag: "Suspension",
  safety_car: "Safety car",
  virtual_safety_car: "Virtual safety car",
};

function EventIcon({ category }) {
  const [, icon, tone, group] = eventType(category);
  return <span className={`rc-icon rc-${tone}${group === "flags" && tone !== "chequered" ? " rc-flag" : ""}`}
    aria-hidden="true">{icon}</span>;
}

function Overview({ summary }) {
  return (
    <dl className="rc-overview" aria-label="Session event overview">
      {SUMMARY.map(([key, label, category]) => (
        <div key={key}>
          <EventIcon category={category} />
          <dt>{label}</dt><dd>{countText(summary[key])}</dd>
        </div>
      ))}
    </dl>
  );
}

function driverLabel(event) {
  const number = event.driver_number == null ? "" : `#${event.driver_number}`;
  return [number, event.driver].filter(Boolean).join(" ");
}

function eventScope(event) {
  if (event.sector != null) return `Sector ${event.sector}`;
  if (event.scope === "track" || event.scope === "global") return "Track-wide";
  if (event.scope === "driver") return "Driver-specific";
  return event.scope ? event.scope[0].toUpperCase() + event.scope.slice(1) : null;
}

function fullTime(timestamp) {
  return timestamp.replace("T", " ").replace(/\+00:00$/, " UTC");
}

function useRevealSelection(selectedId, axis) {
  const scroller = useRef(null);
  const button = useRef(null);
  useEffect(() => {
    if (!selectedId || !scroller.current || !button.current) return;
    const bounds = scroller.current.getBoundingClientRect();
    const target = button.current.getBoundingClientRect();
    if (axis === "horizontal") {
      scroller.current.scrollLeft += Math.min(0, target.left - bounds.left) + Math.max(0, target.right - bounds.right);
    } else {
      scroller.current.scrollTop += Math.min(0, target.top - bounds.top) + Math.max(0, target.bottom - bounds.bottom);
    }
  }, [selectedId, axis]);
  return [scroller, button];
}

function Timeline({ timeline, selected, onSelect }) {
  const { lastLap, markers, spans } = timeline;
  const [scroller, selectedButton] = useRevealSelection(selected?.id, "horizontal");
  const ticks = Array.from({ length: lastLap }, (_, i) => i + 1)
    .filter(lap => lap === 1 || lap === lastLap || (lap % 5 === 0 && lastLap - lap >= 2));
  return (
    <section className="rc-timeline">
      <h4>Lap timeline</h4>
      {lastLap > 0 ? (
        <>
          <p className="small">Markers follow recorded lap references. Unmarked laps have unknown conditions.</p>
          <div ref={scroller} className="rc-timeline-scroll" role="region" aria-label="Scrollable lap timeline" tabIndex={0}>
            <div className="rc-track" style={{ "--rc-laps": lastLap }}>
              {ticks.map(lap => <span key={lap} className="rc-tick" style={{ gridColumn: lap }}>{lap}</span>)}
              <div className="rc-axis" aria-hidden="true" />
              {spans.map(span => (
                <div key={span.start_event_id} className={`rc-span rc-span-${span.kind}`}
                  style={{ gridColumn: `${span.start_lap} / ${span.end_lap + 1}`,
                    "--rc-span-laps": span.end_lap - span.start_lap + 1 }} aria-hidden="true" />
              ))}
              {markers.map(([lap, events]) => (
                <div key={lap} className="rc-markers" style={{ gridColumn: lap }}>
                  {events.map(event => {
                    const label = [eventType(event.category)[0], `lap ${lap}`, driverLabel(event),
                      event.timestamp && fullTime(event.timestamp)].filter(Boolean).join(", ");
                    return (
                      <button key={event.id} type="button" aria-label={label} title={label}
                        ref={selected?.id === event.id ? selectedButton : null}
                        aria-pressed={selected?.id === event.id} onClick={() => onSelect(event.id)}>
                        <EventIcon category={event.category} />
                      </button>
                    );
                  })}
                </div>
              ))}
            </div>
          </div>
          {spans.length > 0 && (
            <ul className="rc-spans" aria-label="Marked interruptions">
              {spans.map(span => (
                <li key={span.start_event_id}>
                  {intervalLabels[span.kind]} · {span.start_lap === span.end_lap
                    ? `lap ${span.start_lap}` : `laps ${span.start_lap}–${span.end_lap}`}
                </li>
              ))}
            </ul>
          )}
        </>
      ) : <p className="small">No lap references were recorded for these messages.</p>}
    </section>
  );
}

function Inspector({ event, season, roundNo }) {
  return (
    <aside className="rc-inspector" aria-labelledby="rc-inspector-heading">
      <h4 id="rc-inspector-heading">Selected event</h4>
      <div aria-live="polite">
        {event ? (
          <>
            <div className="rc-event-title"><EventIcon category={event.category} /><strong>{eventType(event.category)[0]}</strong></div>
            <blockquote>{event.message || "No message recorded."}</blockquote>
            {driverLabel(event) && (
              <div className="rc-driver">
                {event.driver && <DriverAvatar driverName={event.driver} season={season} roundNo={roundNo} />}
                <span>{driverLabel(event)}{event.team && <small>{event.team}</small>}</span>
                {event.team && <TeamLogo teamName={event.team} season={season} roundNo={roundNo} />}
              </div>
            )}
            <dl className="rc-facts">
              <dt>Lap</dt><dd>{event.lap ?? "Unrecorded"}</dd>
              <dt>Timestamp</dt><dd>{event.timestamp ? <time dateTime={event.timestamp}>{fullTime(event.timestamp)}</time> : "Unrecorded"}</dd>
              {eventScope(event) && <><dt>Scope</dt><dd>{eventScope(event)}</dd></>}
              {event.flag && <><dt>Flag</dt><dd>{event.flag}</dd></>}
            </dl>
          </>
        ) : <p className="small">Select a lap marker or a notification to see the recorded message.</p>}
      </div>
    </aside>
  );
}

function Notifications({ events, selected, onSelect }) {
  const [scroller, selectedButton] = useRevealSelection(selected?.id, "vertical");
  return (
    <section className="rc-notifications">
      <h4>Race control notifications</h4>
      {events.length ? (
        <ol ref={scroller} className="rc-feed">
          {events.map(event => (
            <li key={event.id}>
              <button type="button" ref={selected?.id === event.id ? selectedButton : null}
                aria-pressed={selected?.id === event.id} onClick={() => onSelect(event.id)}>
                <EventIcon category={event.category} />
                <span className="rc-feed-text">
                  <strong>{eventType(event.category)[0]}</strong>
                  <span>{event.message || "No message recorded."}</span>
                  {eventScope(event) || driverLabel(event)
                    ? <small>{[eventScope(event), driverLabel(event)].filter(Boolean).join(" · ")}</small> : null}
                </span>
                <span className="rc-feed-meta">
                  {event.lap != null && <strong>Lap {event.lap}</strong>}
                  {event.timestamp && <time dateTime={event.timestamp} title={fullTime(event.timestamp)}>
                    {event.timestamp.slice(11, 19)} UTC
                  </time>}
                </span>
              </button>
            </li>
          ))}
        </ol>
      ) : <p className="small" role="status">No notifications match these filters.</p>}
    </section>
  );
}

function EventDashboard({ data, season, roundNo }) {
  const [group, setGroup] = useState("all");
  const [driver, setDriver] = useState("");
  const [newestFirst, setNewestFirst] = useState(false);
  const [selectedId, setSelectedId] = useState(null);
  const drivers = new Map(data.events.filter(event => event.driver_number != null)
    .map(event => [event.driver_number, driverLabel(event)]));
  const visible = filterEvents(data.events, group, driver);
  const selected = selectedEvent(visible, selectedId);
  const timeline = prepareTimeline(data.events, data.interruptions, visible);

  function reset() {
    setGroup("all");
    setDriver("");
    setNewestFirst(false);
    setSelectedId(null);
  }

  return (
    <>
      <Overview summary={data.summary} />
      <div className="rc-controls">
        <label>Event type
          <select value={group} onChange={event => { setGroup(event.target.value); setSelectedId(null); }}>
            {Object.entries(FILTERS).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
          </select>
        </label>
        {drivers.size > 0 && (
          <label>Driver
            <select value={driver} onChange={event => { setDriver(event.target.value); setSelectedId(null); }}>
              <option value="">All drivers and general messages</option>
              {[...drivers].sort(([a], [b]) => a - b).map(([number, label]) => <option key={number} value={number}>{label}</option>)}
            </select>
          </label>
        )}
        <label>Feed order
          <select value={newestFirst ? "newest" : "oldest"} onChange={event => setNewestFirst(event.target.value === "newest")}>
            <option value="oldest">Oldest first</option><option value="newest">Newest first</option>
          </select>
        </label>
        <button type="button" onClick={reset} disabled={group === "all" && !driver && !newestFirst && !selected}>Reset</button>
      </div>
      <Timeline timeline={timeline} selected={selected} onSelect={setSelectedId} />
      <div className="rc-event-grid">
        <Notifications events={orderEvents(visible, newestFirst)} selected={selected} onSelect={setSelectedId} />
        <Inspector event={selected} season={season} roundNo={roundNo} />
      </div>
    </>
  );
}

export default function RaceControl({ season, roundNo, session }) {
  const { data, error, isPending, isFetching, refetch } = useQuery(queries.raceControl(season, roundNo, session, true));
  const message = data?.availability === "empty" ? "No race control messages were returned for this session."
    : data?.availability === "unavailable" ? "Race control data unavailable for this session."
      : data?.availability === "retrieval_failed" ? raceControlError() : null;
  return (
    <section className="card rc-dashboard" aria-label="Race Control">
      <header className="rc-header">
        <h3>Race Control</h3>
        {data?.source && data.source !== "unavailable" && <span>Source · {sourceLabel(data.source)}</span>}
      </header>
      {isPending && <p role="status">Loading race control notifications…</p>}
      {error && <p role="status">{raceControlError(error)}</p>}
      {message && <p role="status">{message}</p>}
      {(data?.availability === "retrieval_failed" || (error && error.status !== 404)) && (
        <button type="button" disabled={isFetching} onClick={() => refetch()}>Retry</button>
      )}
      {data?.availability === "available" && <EventDashboard data={data} season={season} roundNo={roundNo} />}
      {data?.availability === "empty" && <Overview summary={data.summary} />}
      {!!data?.limitations?.length && <p className="small rc-coverage">{data.limitations.join(" ")}</p>}
    </section>
  );
}
