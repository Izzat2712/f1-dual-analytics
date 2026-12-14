import React, { useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { colorForTeam } from "../../shared/chartColors.js";
import { queries } from "../../shared/queries.js";
import { eventName, eventPoint, formatValue } from "./channelDisplay.js";
import { PAIR_COLORS, signedSeconds } from "./comparisonDisplay.js";
import { sectorCard, sectorEvents, sectorMarker } from "./sectorDisplay.js";
import WindowMetrics from "./WindowMetrics.jsx";

const seconds = v => Number.isFinite(v) ? v.toFixed(3) + " s" : "—";

export default function SectorAnalysis({ lanes, ...props }) {
  const [index, select] = useState(0);
  const data = Object.fromEntries(lanes.map(lane => [lane.side, lane.state.data]));
  if (!lanes.length) return <p>Choose a driver and lap to explore sectors.</p>;
  return <section className="sector-analysis" aria-label="Recorded sectors">
    <h4>Recorded sector times · B − A</h4>
    <div className="sector-cards">
      {[0, 1, 2].map(i => {
        const card = sectorCard(data.a, data.b, i);
        return <button key={i} type="button" aria-pressed={i === index} onClick={() => select(i)}>
          <strong>S{i + 1} · {signedSeconds(card.delta)}</strong>
          {lanes.map(({ side }) => <span key={side} className={card.faster === side ? "sector-fast" : ""}>
            {side.toUpperCase()} · {seconds(card[side])}{card.faster === side && " · Faster"}
          </span>)}
        </button>;
      })}
    </div>
    <p className="small">Each lap uses its own approximate start. Splits are recorded times. Chart links use estimated distance and map links use timing estimates. These do not verify physical gates.</p>
    <div className="sector-lanes">
      {lanes.map(lane => <SectorLane key={lane.side + index} {...lane} {...props} index={index} />)}
    </div>
  </section>;
}

function SectorLane({ side, selection, state, index, season, roundNo, session, distanceFor, openCharts, openReplay }) {
  const client = useQueryClient();
  const [id, select] = useState("");
  const [expired, setExpired] = useState(false);
  const data = state.data, lap = data?.lap, timing = data?.sector_timing;
  const sector = timing?.sectors[index];
  const events = sectorEvents(data, sector);
  const pick = events.find(item => item.event.id === id);
  const local = pick?.event.window;
  const options = queries.telemetrySpatial(season, roundNo, session, selection, false);
  const cached = client.getQueryCache().find({ queryKey: options.queryKey, exact: true });
  function cachedSpatial() {
    return cached && !cached.isStaleByTime(options.staleTime(cached)) ? cached.state.data : null;
  }
  const spatial = expired ? null : cachedSpatial();
  return <article className="card sector-lane" style={{ "--window-color": colorForTeam(lap?.team, PAIR_COLORS[side], season) }}>
    <h4>{side.toUpperCase()} · {selection.driver} · S{index + 1}</h4>
    {state.isPending ? <p role="status">Loading recorded splits…</p>
      : state.isError ? <p role="alert">Could not load sector timing.</p>
      : !timing ? <p>Sector timing unavailable.</p> : <>
        <div className="small">Lap {lap.selected_lap ?? "—"} · {seconds(lap.recorded_lap_s)} · Sum {seconds(timing.sum_s)}
          {" · "}{timing.consistent == null ? "Check unavailable" : timing.consistent ? "Within 3 ms" : "Times disagree"}</div>
        {!sector.end ? <p>Timing window unavailable for this sector.</p> : <>
          <WindowMetrics season={season} start={sector.start.elapsed_s} end={sector.end.elapsed_s} metrics={sector.metrics} />
          <div className="sector-links">
            {["start", "end"].map(edge => {
              const point = sector[edge];
              const distance = distanceFor(side, lap, point);
              const marker = sectorMarker(spatial, lap, point);
              return <React.Fragment key={edge}>
                {distance != null && <button className="chip" type="button" onClick={() => openCharts(distance)}>Charts · {edge}</button>}
                {marker && <button className="chip" type="button" onClick={() => {
                  if (cachedSpatial() === spatial) openReplay(side, marker);
                  else setExpired(true);
                }}>Replay · {edge}</button>}
              </React.Fragment>;
            })}
          </div>
          {expired && <p role="status">Replay expired. Open Circuit Replay to reload this lap.</p>}
          {events.length > 0 && <label>Inspect a local event
            <select value={pick ? id : ""} onChange={e => select(e.target.value)}>
              <option value="">Choose from {events.length} events</option>
              {events.map(({ event, key }) => <option key={event.id} value={event.id}>
                {seconds(eventPoint(event).elapsed_s)} · {eventName(event, key)}
              </option>)}
            </select>
          </label>}
          {local && <div className="sector-context">
            <strong>{eventName(pick.event, pick.key)} · ±1 s context within lap</strong>
            <WindowMetrics season={season} start={local.start_s} end={local.end_s} metrics={local.metrics} />
          </div>}
        </>}
      </>}
  </article>;
}
