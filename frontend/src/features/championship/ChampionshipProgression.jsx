import React, { useState, useMemo } from "react";
import { isCompletedRoundSummary } from "../../shared/rounds.js";
import { buildVisibleProgressionRows, getProgressionAxisMax } from "./progression.js";
import { countryToIso2, countryToFlagEmoji } from "../../shared/countryFlags.js";
import { colorForDriver, colorForTeam, colorForPowerUnit } from "../../shared/chartColors.js";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

function formatProgressionRoundLabel(round, roundMetaByRound) {
  const numericRound = Number(round);
  const meta = roundMetaByRound?.[numericRound] || null;
  const raceName = meta?.raceName || "Grand Prix";
  return `Round ${numericRound}: ${raceName}`;
}

function ProgressionTooltipHeader({ round, roundMetaByRound }) {
  const numericRound = Number(round);
  const meta = roundMetaByRound?.[numericRound] || null;
  const iso2 = meta?.iso2 || "";
  const country = meta?.country || "";

  return (
    <div style={{ marginBottom: "0.3rem", fontWeight: 700, display: "flex", alignItems: "center", gap: "0.4rem", color: "#111827" }}>
      <span style={{ color: "#111827" }}>{formatProgressionRoundLabel(round, roundMetaByRound)}</span>
      {iso2 ? (
        <img
          src={`https://flagcdn.com/w40/${iso2.toLowerCase()}.png`}
          alt={`${country} flag`}
          style={{ width: 20, height: 14, borderRadius: 2, objectFit: "cover", boxShadow: "0 1px 4px rgba(0,0,0,0.25)" }}
          loading="lazy"
        />
      ) : null}
    </div>
  );
}

function ProgressionTooltip({ active, label, payload, roundMetaByRound }) {
  if (!active || !payload?.length) return null;

  const sorted = payload
    .filter((item) => Number.isFinite(item?.value))
    .sort((a, b) => {
      if (b.value !== a.value) return b.value - a.value;
      return String(a.name).localeCompare(String(b.name));
    });
  const ranked = sorted.map((item, idx) => ({ ...item, rank: idx + 1 }));
  const half = Math.ceil(ranked.length / 2);
  const orderedForTwoCols = [];
  for (let i = 0; i < half; i += 1) {
    orderedForTwoCols.push(ranked[i]);
    if (i + half < ranked.length) {
      orderedForTwoCols.push(ranked[i + half]);
    }
  }

  return (
    <div style={{ background: "#f3f5f8", border: "1px solid #b9c2cd", padding: "0.45rem 0.55rem", minWidth: 380 }}>
      <ProgressionTooltipHeader round={label} roundMetaByRound={roundMetaByRound} />
      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: "2px 14px" }}>
        {orderedForTwoCols.map((item) => (
          <div key={item.name} style={{ color: item.color || "#111", lineHeight: 1.2, fontSize: "0.82rem", whiteSpace: "nowrap" }}>
            {item.rank}. {item.name} : {item.value}
          </div>
        ))}
      </div>
    </div>
  );
}

function ConstructorProgressionTooltip({ active, label, payload, roundMetaByRound }) {
  if (!active || !payload?.length) return null;

  const sorted = payload
    .filter((item) => Number.isFinite(item?.value))
    .sort((a, b) => {
      if (b.value !== a.value) return b.value - a.value;
      return String(a.name).localeCompare(String(b.name));
    });
  const ranked = sorted.map((item, idx) => ({ ...item, rank: idx + 1 }));
  const half = Math.ceil(ranked.length / 2);
  const orderedForTwoCols = [];
  for (let i = 0; i < half; i += 1) {
    orderedForTwoCols.push(ranked[i]);
    if (i + half < ranked.length) {
      orderedForTwoCols.push(ranked[i + half]);
    }
  }

  return (
    <div style={{ background: "#f3f5f8", border: "1px solid #b9c2cd", padding: "0.45rem 0.55rem", minWidth: 340 }}>
      <ProgressionTooltipHeader round={label} roundMetaByRound={roundMetaByRound} />
      <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: "2px 14px" }}>
        {orderedForTwoCols.map((item) => (
          <div key={item.name} style={{ color: item.color || "#111", lineHeight: 1.2, fontSize: "0.82rem", whiteSpace: "nowrap" }}>
            {item.rank}. {item.name} : {item.value}
          </div>
        ))}
      </div>
    </div>
  );
}

function RoundFlagTick({ x, y, payload, roundMetaByRound }) {
  const round = Number(payload?.value);
  const meta = roundMetaByRound?.[round] || null;
  const iso2 = meta?.iso2 || "";
  const country = meta?.country || `Round ${round}`;

  if (!iso2) {
    return (
      <g transform={`translate(${x},${y})`}>
        <text x={0} y={16} textAnchor="middle" fill="#c4d0e5" fontSize="12">
          {round}
        </text>
      </g>
    );
  }

  return (
    <g transform={`translate(${x},${y})`}>
      <image
        href={`https://flagcdn.com/w40/${iso2.toLowerCase()}.png`}
        x={-10}
        y={6}
        width={20}
        height={14}
        preserveAspectRatio="xMidYMid slice"
      />
      <title>{country}</title>
    </g>
  );
}

// Keep the selection-reset effects stable while the overview is loading.
const EMPTY_SERIES = [];

export default function ChampionshipProgression({ active, overview, roundsSummary, roundNo }) {
  const progressionDrivers = overview?.progression_drivers || EMPTY_SERIES;
  const progressionConstructors = overview?.progression_constructors || EMPTY_SERIES;
  const progressionPowerUnits = overview?.progression_power_units || EMPTY_SERIES;
  const constructorPowerUnits = overview?.constructor_power_units || EMPTY_SERIES;

  const [filterDrivers, setSelectedProgressionDrivers] = useState(null);
  const selectedProgressionDrivers = filterDrivers ?? progressionDrivers;
  const [filterConstructors, setSelectedProgressionConstructors] = useState(null);
  const selectedProgressionConstructors = filterConstructors ?? progressionConstructors;
  const [filterPowerUnits, setSelectedProgressionPowerUnits] = useState(null);
  const selectedProgressionPowerUnits = filterPowerUnits ?? progressionPowerUnits;

  const driverTeamMap = useMemo(() => {
    const map = {};
    for (const item of overview?.driver_standings || []) {
      map[item.driver] = item.team;
    }
    return map;
  }, [overview]);
  const latestCompletedRound = useMemo(() => {
    const completedRounds = (roundsSummary || [])
      .filter((item) => isCompletedRoundSummary(item))
      .map((item) => Number(item?.round))
      .filter((value) => Number.isFinite(value) && value > 0);
    return completedRounds.length ? Math.max(...completedRounds) : 0;
  }, [roundsSummary]);
  const visibleDriverProgression = useMemo(
    () => buildVisibleProgressionRows(overview?.points_progression, latestCompletedRound, progressionDrivers),
    [overview, latestCompletedRound, progressionDrivers]
  );
  const visibleConstructorProgression = useMemo(
    () => buildVisibleProgressionRows(overview?.constructor_points_progression, latestCompletedRound, progressionConstructors),
    [overview, latestCompletedRound, progressionConstructors]
  );
  const visiblePowerUnitProgression = useMemo(
    () => buildVisibleProgressionRows(overview?.power_unit_points_progression, latestCompletedRound, progressionPowerUnits),
    [overview, latestCompletedRound, progressionPowerUnits]
  );
  const roundMetaByRound = useMemo(() => {
    const map = {};
    for (const item of roundsSummary || []) {
      const round = Number(item?.round);
      if (!Number.isFinite(round) || round <= 0) continue;
      const country = item?.country || "";
      map[round] = {
        country,
        iso2: countryToIso2(country),
        flag: countryToFlagEmoji(country),
        raceName: item?.race_name || "Grand Prix",
      };
    }
    return map;
  }, [roundsSummary]);
  const allSeasonRounds = useMemo(
    () => Object.keys(roundMetaByRound)
      .map((value) => Number(value))
      .filter((value) => Number.isFinite(value) && value > 0)
      .sort((a, b) => a - b),
    [roundMetaByRound]
  );
  const finalSeasonRound = allSeasonRounds.length ? allSeasonRounds[allSeasonRounds.length - 1] : Math.max(latestCompletedRound, 1);

  const driverProgressionAxisMax = useMemo(
    () => getProgressionAxisMax(visibleDriverProgression, progressionDrivers),
    [visibleDriverProgression, progressionDrivers]
  );
  const constructorProgressionAxisMax = useMemo(
    () => getProgressionAxisMax(visibleConstructorProgression, progressionConstructors),
    [visibleConstructorProgression, progressionConstructors]
  );
  const powerUnitProgressionAxisMax = useMemo(
    () => getProgressionAxisMax(visiblePowerUnitProgression, progressionPowerUnits),
    [visiblePowerUnitProgression, progressionPowerUnits]
  );
  const showDriverProgressionDots = visibleDriverProgression.length <= 2;
  const showConstructorProgressionDots = visibleConstructorProgression.length <= 2;
  const showPowerUnitProgressionDots = visiblePowerUnitProgression.length <= 2;
  const visibleProgressionDrivers = useMemo(() => {
    const selected = new Set(selectedProgressionDrivers);
    return progressionDrivers.filter((driver) => selected.has(driver));
  }, [progressionDrivers, selectedProgressionDrivers]);
  const visibleProgressionConstructors = useMemo(() => {
    const selected = new Set(selectedProgressionConstructors);
    return progressionConstructors.filter((team) => selected.has(team));
  }, [progressionConstructors, selectedProgressionConstructors]);
  const visibleProgressionPowerUnits = useMemo(() => {
    const selected = new Set(selectedProgressionPowerUnits);
    return progressionPowerUnits.filter((powerUnit) => selected.has(powerUnit));
  }, [progressionPowerUnits, selectedProgressionPowerUnits]);
  const powerUnitTeamGroups = useMemo(() => {
    const grouped = {};
    for (const item of constructorPowerUnits) {
      const powerUnit = String(item?.power_unit || "").trim();
      const team = String(item?.team || "").trim();
      if (!powerUnit || !team) continue;
      if (!grouped[powerUnit]) {
        grouped[powerUnit] = [];
      }
      if (!grouped[powerUnit].includes(team)) {
        grouped[powerUnit].push(team);
      }
    }
    return progressionPowerUnits.map((powerUnit) => ({
      powerUnit,
      teams: grouped[powerUnit] || [],
    }));
  }, [constructorPowerUnits, progressionPowerUnits]);

  const toggleProgressionDriver = (driver) => {
    setSelectedProgressionDrivers((filter) => {
      const current = filter ?? progressionDrivers;
      return current.includes(driver)
        ? current.filter((item) => item !== driver)
        : [...current, driver];
    });
  };

  const toggleProgressionConstructor = (team) => {
    setSelectedProgressionConstructors((filter) => {
      const current = filter ?? progressionConstructors;
      return current.includes(team)
        ? current.filter((item) => item !== team)
        : [...current, team];
    });
  };

  const toggleProgressionPowerUnit = (powerUnit) => {
    setSelectedProgressionPowerUnits((filter) => {
      const current = filter ?? progressionPowerUnits;
      return current.includes(powerUnit)
        ? current.filter((item) => item !== powerUnit)
        : [...current, powerUnit];
    });
  };

  const selectAllProgressionDrivers = () => setSelectedProgressionDrivers(null);
  const clearAllProgressionDrivers = () => setSelectedProgressionDrivers([]);
  const selectAllProgressionConstructors = () => setSelectedProgressionConstructors(null);
  const clearAllProgressionConstructors = () => setSelectedProgressionConstructors([]);
  const selectAllProgressionPowerUnits = () => setSelectedProgressionPowerUnits(null);
  const clearAllProgressionPowerUnits = () => setSelectedProgressionPowerUnits([]);

  if (!active) return null;

  return (
    <>
      <div className="card progression-card">
        <div className="positions-head">
          <div>
            <h3>All Drivers Points Progression ({overview?.season || 2025})</h3>
            <div className="small">Filter drivers, hover to compare round-by-round points.</div>
          </div>
          <details className="position-selector">
            <summary>{visibleProgressionDrivers.length ? `${visibleProgressionDrivers.length} Drivers` : "No Drivers"}</summary>
            <div className="position-selector-menu">
              <div className="position-selector-actions">
                <button type="button" onClick={selectAllProgressionDrivers}>All</button>
                <button type="button" onClick={clearAllProgressionDrivers}>None</button>
              </div>
              <div className="position-selector-list">
                {progressionDrivers.map((driver, idx) => {
                  const checked = selectedProgressionDrivers.includes(driver);
                  return (
                    <label key={driver}>
                      <input
                        type="checkbox"
                        checked={checked}
                        onChange={() => toggleProgressionDriver(driver)}
                      />
                      <span style={{ color: colorForDriver(driver, driverTeamMap, idx, overview?.season) }}>{driver}</span>
                    </label>
                  );
                })}
              </div>
            </div>
          </details>
        </div>
        <ResponsiveContainer width="100%" height={500}>
          <LineChart accessibilityLayer data={visibleDriverProgression}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis
              dataKey="round"
              type="number"
              domain={[1, finalSeasonRound]}
              ticks={allSeasonRounds}
              interval={0}
              allowDecimals={false}
              height={30}
              tick={<RoundFlagTick roundMetaByRound={roundMetaByRound} />}
            />
            <YAxis domain={[0, driverProgressionAxisMax]} allowDecimals={false} />
            <Tooltip content={<ProgressionTooltip roundMetaByRound={roundMetaByRound} />} />
            {visibleProgressionDrivers.map((driver, idx) => (
              <Line
                key={driver}
                type="monotone"
                dataKey={driver}
                stroke={colorForDriver(driver, driverTeamMap, idx, overview?.season)}
                strokeWidth={1.8}
                dot={showDriverProgressionDots ? { r: 3 } : false}
                connectNulls={false}
              />
            ))}
          </LineChart>
        </ResponsiveContainer>
      </div>

      <div className="card progression-card">
        <div className="positions-head">
          <div>
            <h3>Constructor Points Progression ({overview?.season || 2025})</h3>
            <div className="small">Filter constructors ranked by cumulative points each round.</div>
          </div>
          <details className="position-selector">
            <summary>{visibleProgressionConstructors.length ? `${visibleProgressionConstructors.length} Teams` : "No Teams"}</summary>
            <div className="position-selector-menu">
              <div className="position-selector-actions">
                <button type="button" onClick={selectAllProgressionConstructors}>All</button>
                <button type="button" onClick={clearAllProgressionConstructors}>None</button>
              </div>
              <div className="position-selector-list">
                {progressionConstructors.map((team, idx) => {
                  const checked = selectedProgressionConstructors.includes(team);
                  return (
                    <label key={team}>
                      <input
                        type="checkbox"
                        checked={checked}
                        onChange={() => toggleProgressionConstructor(team)}
                      />
                      <span style={{ color: colorForTeam(team, `hsl(${(idx * 47) % 360} 70% 42%)`, overview?.season) }}>{team}</span>
                    </label>
                  );
                })}
              </div>
            </div>
          </details>
        </div>
        <ResponsiveContainer width="100%" height={420}>
          <LineChart accessibilityLayer data={visibleConstructorProgression}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis
              dataKey="round"
              type="number"
              domain={[1, finalSeasonRound]}
              ticks={allSeasonRounds}
              interval={0}
              allowDecimals={false}
              height={30}
              tick={<RoundFlagTick roundMetaByRound={roundMetaByRound} />}
            />
            <YAxis domain={[0, constructorProgressionAxisMax]} allowDecimals={false} />
            <Tooltip content={<ConstructorProgressionTooltip roundMetaByRound={roundMetaByRound} />} />
            {visibleProgressionConstructors.map((team, idx) => (
              <Line
                key={team}
                type="monotone"
                dataKey={team}
                stroke={colorForTeam(team, `hsl(${(idx * 47) % 360} 70% 42%)`, overview?.season)}
                strokeWidth={2}
                dot={showConstructorProgressionDots ? { r: 3 } : false}
                connectNulls={false}
              />
            ))}
          </LineChart>
        </ResponsiveContainer>
      </div>

      <div className="card progression-card">
        <div className="positions-head">
          <div>
            <h3>Power Unit Points Progression ({overview?.season || 2025})</h3>
            <div className="small">Constructors grouped by power unit supplier and summed round by round.</div>
            <div className="power-unit-team-legend" aria-label="Power unit to constructor mapping">
              {powerUnitTeamGroups.map(({ powerUnit, teams }, idx) => {
                const active = selectedProgressionPowerUnits.includes(powerUnit);
                return (
                  <div
                    key={powerUnit}
                    className={`power-unit-team-chip ${active ? "active" : "muted"}`}
                  >
                    <span
                      className="power-unit-team-chip-line"
                      style={{ background: colorForPowerUnit(powerUnit, idx) }}
                      aria-hidden="true"
                    />
                    <span className="power-unit-team-chip-name">{powerUnit}</span>
                    <span className="power-unit-team-chip-teams">
                      {teams.length ? teams.join(" · ") : "No mapped teams"}
                    </span>
                  </div>
                );
              })}
            </div>
          </div>
          <details className="position-selector">
            <summary>{visibleProgressionPowerUnits.length ? `${visibleProgressionPowerUnits.length} Power Units` : "No Power Units"}</summary>
            <div className="position-selector-menu">
              <div className="position-selector-actions">
                <button type="button" onClick={selectAllProgressionPowerUnits}>All</button>
                <button type="button" onClick={clearAllProgressionPowerUnits}>None</button>
              </div>
              <div className="position-selector-list">
                {progressionPowerUnits.map((powerUnit, idx) => {
                  const checked = selectedProgressionPowerUnits.includes(powerUnit);
                  return (
                    <label key={powerUnit}>
                      <input
                        type="checkbox"
                        checked={checked}
                        onChange={() => toggleProgressionPowerUnit(powerUnit)}
                      />
                      <span style={{ color: colorForPowerUnit(powerUnit, idx) }}>{powerUnit}</span>
                    </label>
                  );
                })}
              </div>
            </div>
          </details>
        </div>
        <ResponsiveContainer width="100%" height={360}>
          <LineChart accessibilityLayer data={visiblePowerUnitProgression}>
            <CartesianGrid strokeDasharray="3 3" />
            <XAxis
              dataKey="round"
              type="number"
              domain={[1, finalSeasonRound]}
              ticks={allSeasonRounds}
              interval={0}
              allowDecimals={false}
              height={30}
              tick={<RoundFlagTick roundMetaByRound={roundMetaByRound} />}
            />
            <YAxis domain={[0, powerUnitProgressionAxisMax]} allowDecimals={false} />
            <Tooltip content={<ConstructorProgressionTooltip roundMetaByRound={roundMetaByRound} />} />
            {visibleProgressionPowerUnits.map((powerUnit, idx) => (
              <Line
                key={powerUnit}
                type="monotone"
                dataKey={powerUnit}
                stroke={colorForPowerUnit(powerUnit, idx)}
                strokeWidth={2}
                dot={showPowerUnitProgressionDots ? { r: 3 } : false}
                connectNulls={false}
              />
            ))}
          </LineChart>
        </ResponsiveContainer>
      </div>
    </>
  );
}
