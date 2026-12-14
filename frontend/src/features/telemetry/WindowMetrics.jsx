import React from "react";
import { channelNames, formatValue as show, gearLabel } from "./channelDisplay.js";
import { exposureRows } from "./sectorDisplay.js";
import "./windows.css";

export default function WindowMetrics({ metrics, start, end, season }) {
  const speed = metrics?.speed;
  return <div className="window-metrics">
    <strong>Lap elapsed · {show(start, "s")} – {show(end, "s")}</strong>
    {!speed ? <span>Telemetry unavailable</span> : <>
      <div>Speed · {show(speed.valid_s, "s")} covered
        <div className="small">Recorded min {show(speed.min)} · max {show(speed.max)} · time mean {show(speed.mean)} km/h</div>
      </div>
      {["brake", "throttle", "gear", ...(season < 2026 ? ["drs"] : [])].map(key => {
        const rows = exposureRows(key, metrics[key]);
        return <div key={key}>
          {channelNames[key]} · {rows.length ? show(rows[0].total, "s") + " covered" : "Unavailable"}
          {rows.map(({ state, seconds, pct }) => <div key={state} className="window-band">
            <span>{key === "gear" ? gearLabel(Number(state)) : state}</span>
            <span aria-hidden="true"><i style={{ width: pct + "%" }} /></span>
            <span>{show(seconds, "s")} · {show(pct, "%")}</span>
          </div>)}
        </div>;
      })}
      <small>Each percentage uses that channel’s covered time. Gaps are excluded.</small>
    </>}
  </div>;
}
