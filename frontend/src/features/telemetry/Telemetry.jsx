import React, { useMemo, useState } from "react";
import { useQueries } from "@tanstack/react-query";
import { queries } from "../../shared/queries.js";
import { telemetryPlot, coordinateLabel } from "./telemetryDisplay.js";
import { elapsedMarker } from "./channelDisplay.js";
import { colorForDriver } from "../../shared/chartColors.js";
import { observation, formatObservation } from "../../shared/observations.js";
import { CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

const TELEMETRY_CARDS = [
  { key: "speed", title: "Speed Trace", dataKey: "speed", color: "#ef4444", unit: "km/h" },
  { key: "gear", title: "Gear Shifts", dataKey: "gear", color: "#f59e0b", unit: "" },
  { key: "throttle", title: "Throttle Input", dataKey: "throttle", color: "#22c55e", unit: "%" },
  { key: "brake", title: "Brake Application", dataKey: "brake", color: "#60a5fa", unit: "" },
  { key: "rpm", title: "RPM", dataKey: "rpm", color: "#a78bfa", unit: "rpm" },
];

export default function Telemetry({ roundNo, season, race, session: telemetrySession, catalog,
  selections: telemetrySelections, readySelections, setSelections }) {
  const telemetryCatalog = catalog.data;
  const telemetryLoading = catalog.isLoading;
  const telemetryError = catalog.error?.message;

  const telemetryDrivers = useMemo(() => telemetryCatalog?.drivers || [], [telemetryCatalog]);
  const telemetryDriverNames = useMemo(
    () => telemetryDrivers.map((item) => item?.driver).filter(Boolean),
    [telemetryDrivers]
  );

  // Multiple channels can share the same driver and lap.
  const traceKeys = new Map();
  const traceOptions = [];
  const cardIndexes = {};
  if (telemetrySession) {
    for (const card of TELEMETRY_CARDS) {
      const selection = readySelections[card.key];
      if (!selection) continue;
      const options = queries.trace(season, roundNo, telemetrySession, selection.driver, selection.lap);
      const key = JSON.stringify(options.queryKey);
      if (!traceKeys.has(key)) {
        traceKeys.set(key, traceOptions.length);
        traceOptions.push(options);
      }
      cardIndexes[card.key] = traceKeys.get(key);
    }
  }
  const traces = useQueries({ queries: traceOptions });

  const telemetryDriverTeamMap = useMemo(() => {
    const map = {};
    for (const result of race?.results || []) {
      if (result?.driver && result?.team) {
        map[result.driver] = result.team;
      }
    }
    telemetryDrivers.forEach((item) => {
      if (item?.driver && item?.team) {
        map[item.driver] = item.team;
      }
    });
    return map;
  }, [race, telemetryDrivers]);
  const telemetryDriverColors = useMemo(() => {
    const map = {};
    telemetryDriverNames.forEach((name, idx) => {
      map[name] = colorForDriver(name, telemetryDriverTeamMap, idx, season);
    });
    return map;
  }, [season, telemetryDriverNames, telemetryDriverTeamMap]);
  const telemetryDriverByName = useMemo(() => {
    const map = {};
    telemetryDrivers.forEach((item) => {
      if (item?.driver) {
        map[item.driver] = item;
      }
    });
    return map;
  }, [telemetryDrivers]);

  const telemetryLapOptionsForDriver = (driverName) => {
    const row = telemetryDriverByName[driverName];
    const laps = Array.isArray(row?.laps) ? row.laps : [];
    const fastestLapNo = observation(row?.fastest_lap?.lap);
    const fastestLabel = Number.isFinite(fastestLapNo)
      ? `Fastest Lap (L${fastestLapNo})`
      : "Fastest Lap";
    const options = [{ value: "fastest", label: fastestLabel }];
    laps.forEach((lapNo) => {
      options.push({ value: String(lapNo), label: `Lap ${lapNo}` });
    });
    return options;
  };

  function updateTelemetrySelection(cardKey, patch) {
    const next = { ...telemetrySelections };
    const card = { ...telemetrySelections[cardKey], ...patch };
    if (card.driver) next[cardKey] = card;
    else delete next[cardKey];
    setSelections(next);
  }

  return (
    <div className="grid telemetry-grid">
      <div className="card wide-card">
        <div className="positions-head">
          <div>
            <h3>Individual channels</h3>
            <div className="small">OpenF1 provides recorded car telemetry where available. Choose a driver and lap for each card. Estimated distance follows the car's speed and does not identify an exact circuit position.</div>
          </div>
        </div>
        {telemetryLoading ? <div className="small">Loading telemetry catalog...</div> : null}
        {telemetryError ? <div className="small">{telemetryError}</div> : null}
        {!telemetryLoading && !telemetryError && !telemetryDriverNames.length ? (
          <div className="small">No telemetry drivers available for this round/session.</div>
        ) : null}
      </div>

      {!telemetryLoading && !telemetryError ? TELEMETRY_CARDS.map((card, idx) => {
        const selection = telemetrySelections?.[card.key] || {};
        const driverName = selection.driver || "";
        const lapValue = selection.lap || "fastest";
        const lapOptions = driverName ? telemetryLapOptionsForDriver(driverName) : [];
        const pendingSelection = Boolean(driverName && !readySelections[card.key]);
        const traceState = traces[cardIndexes[card.key]];
        const traceSamples = traceState?.data?.samples || [];
        const stats = traceState?.data?.stats?.[card.dataKey] || {};
        const selectedLap = traceState?.data?.lap?.selected;
        const isCardLoading = traceState?.isFetching;
        const selectedDriverColor = telemetryDriverColors[driverName] || card.color;
        const sourceRaw = String(traceState?.data?.source || "").toLowerCase();
        const sourceLabel = sourceRaw === "openf1" ? "OpenF1" : "Unavailable";
        const sourceClass = sourceRaw === "openf1" ? "source-openf1" : "source-na";
        const hasTraceData = sourceRaw !== "unavailable" && traceSamples.some((sample) => Number.isFinite(sample[card.dataKey]));
        const sprintTelemetryUnavailable = telemetrySession === "sprint" && traceState?.data && !traceSamples.length && !traceState?.error;
        const centerClass = TELEMETRY_CARDS.length === 5 && idx >= 3
          ? (idx === 3 ? "telemetry-card-center-left" : "telemetry-card-center-right")
          : "";

        return (
          <div key={card.key} className={`card telemetry-card ${centerClass}`}>
            <div className="card-title-row">
              <h3>{card.title}</h3>
              {traceState?.data && <span className={`telemetry-source-pill ${sourceClass}`}>{sourceLabel}</span>}
            </div>
            <div className="form-row telemetry-card-controls">
              <label className="small" htmlFor={`telemetry-driver-${card.key}`}>Driver</label>
              <select
                id={`telemetry-driver-${card.key}`}
                aria-label={`${card.title} driver`}
                value={driverName}
                onChange={(e) => updateTelemetrySelection(card.key, { driver: e.target.value, lap: "fastest" })}
              >
                <option value="">Choose driver</option>
                {pendingSelection && !telemetryDriverNames.includes(driverName) && <option value={driverName}>{driverName}</option>}
                {telemetryDriverNames.map((name) => <option key={`${card.key}-${name}`} value={name}>{name}</option>)}
              </select>
              <label className="small" htmlFor={`telemetry-lap-${card.key}`}>Lap</label>
              <select
                id={`telemetry-lap-${card.key}`}
                aria-label={`${card.title} lap`}
                value={lapValue}
                disabled={!driverName}
                onChange={(e) => updateTelemetrySelection(card.key, { lap: e.target.value })}
              >
                {!driverName ? <option value="fastest">Choose driver first</option> : null}
                {pendingSelection && lapValue !== "fastest" && <option value={lapValue}>Lap {lapValue} (pending)</option>}
                {lapOptions.map((opt) => <option key={`${card.key}-${driverName}-${opt.value}`} value={opt.value}>{opt.label}</option>)}
              </select>
            </div>

            {traceState?.error && <div className="small" role="alert">{traceState.error.message}</div>}
            {traceState?.isLoading && <div className="small">Loading trace...</div>}
            {!driverName ? <div className="small">Choose driver to load telemetry.</div> : null}
            {pendingSelection && <div className="small">Waiting for lap availability.</div>}
            {traceState?.data && !sprintTelemetryUnavailable && !hasTraceData ? <div className="small">No data</div> : null}
            {sprintTelemetryUnavailable ? (
              <div className="small">Telemetry unavailable for this sprint lap.</div>
            ) : null}

            {hasTraceData ? (
              <TraceChart key={JSON.stringify([season, roundNo, telemetrySession, driverName, lapValue])}
                trace={traceState.data} card={card} selectedDriverColor={selectedDriverColor} isCardLoading={isCardLoading} />
            ) : null}
            <p className="small">Lap: {Number.isFinite(observation(selectedLap)) ? `L${selectedLap}` : "-"}</p>
            <p className="small">Min: {formatObservation(stats?.min)} | Max: {formatObservation(stats?.max)} | Avg: {formatObservation(stats?.avg)}</p>
          </div>
        );
      }) : null}
    </div>
  );
}


export function TraceChart({ trace, card, selectedDriverColor, isCardLoading, markerElapsed }) {
  const [preferred, setPreferred] = useState(Number.isFinite(markerElapsed) ? "elapsed_s" : null);
  const { axis, axes, points, note } = useMemo(
    () => telemetryPlot(trace, card.dataKey, preferred), [trace, card, preferred]
  );
  const marker = axis.key === "elapsed_s" ? elapsedMarker(points, markerElapsed) : null;
  return <>
    <div className="form-row telemetry-card-controls">
      <label className="small" htmlFor={`axis-${card.key}`}>Horizontal axis</label>
      <select id={`axis-${card.key}`} aria-label={`${card.title} horizontal axis`}
        value={axis.key} onChange={event => setPreferred(event.target.value)}>
        {axes.map(option => <option key={option.key} value={option.key}>{option.label} ({option.unit})</option>)}
      </select>
    </div>
    {note && <div className="small">{note}</div>}
    {axis.key === "elapsed_s" && Number.isFinite(markerElapsed) && marker == null
      && <div className="small">The event time is outside the supported plotted observations.</div>}
    <div className="telemetry-chart-wrap" style={{ width: "100%", height: 230, marginTop: "0.45rem" }}>
      <ResponsiveContainer width="100%" height="100%">
        <LineChart accessibilityLayer data={points}>
          <CartesianGrid strokeDasharray="3 3" />
          <XAxis type="number" dataKey="x" domain={["dataMin", "dataMax"]}
            tickFormatter={x => coordinateLabel(axis, x, 1)} />
          {marker != null && <ReferenceLine x={marker} stroke="#e4eaf5" label="Event" />}
          <YAxis
            domain={
              card.dataKey === "gear" ? [0, 8]
                : card.dataKey === "drs" ? [0, 1]
                : card.dataKey === "throttle" || card.dataKey === "brake" ? [0, 100]
                : ["auto", "auto"]
            }
            ticks={card.dataKey === "brake" ? [0, 100] : undefined}
            tickFormatter={card.dataKey === "brake" ? value => value === 100 ? "On" : "Off" : undefined}
            allowDecimals={card.dataKey !== "gear" && card.dataKey !== "drs"}
          />
          <Tooltip
            formatter={(value) => {
              if (card.dataKey === "brake") return value === 100 ? "Applied" : value === 0 ? "Released" : "-";
              if (card.dataKey === "drs") {
                return value === 1 ? "Open" : value === 0 ? "Closed" : "-";
              }
              if (card.dataKey === "gear") {
                return `G${value}`;
              }
              if (card.unit) {
                return `${value} ${card.unit}`;
              }
              return value;
            }}
            labelFormatter={x => `${axis.label} ${coordinateLabel(axis, x)}`}
          />
          <Line
            type={["gear", "brake", "drs"].includes(card.dataKey) ? "stepAfter" : "linear"}
            connectNulls={false}
            dataKey="value" name={card.title}
            stroke={selectedDriverColor}
            strokeWidth={2}
            dot={({ cx, cy, index }) => {
              const isolated = points[index - 1]?.value == null && points[index + 1]?.value == null;
              return (isolated || points.length < 30) && Number.isFinite(cy)
                ? <circle key={index} cx={cx} cy={cy} r={2} fill={selectedDriverColor} />
                : null;
            }}
            isAnimationActive={false}
          />
        </LineChart>
      </ResponsiveContainer>
      {isCardLoading ? (
        <div className="telemetry-loading-overlay">
          <span>Loading telemetry...</span>
        </div>
      ) : null}
    </div>
  </>;
}
