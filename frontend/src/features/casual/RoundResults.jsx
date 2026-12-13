import React, { useState } from "react";
import { DriverAvatar } from "../../shared/IdentityImages.jsx";

function classificationTime(value) {
  return value && value !== "-" && value !== "+-" ? value : "\u2014";
}

export default function RoundResults({ active, race, roundNo, noDataText, isSprintWeekend, session }) {
  const [sprintSessionTab, setSprintSessionTab] = useState("results");
  const [raceSessionTab, setRaceSessionTab] = useState("results");

  if (!active) return null;

  return isSprintWeekend ? (
    <div className="top-grid workspace-session-table">
      <div className="card top-card session-standings-card qualifying-stack-card" hidden={session !== "sprint"}>
        <div className="session-card-head">
          <h3>Sprint Session</h3>
          <div className="session-tabbar">
            <button
              type="button"
              aria-pressed={sprintSessionTab === "results"}
              className={sprintSessionTab === "results" ? "active" : ""}
              onClick={() => setSprintSessionTab("results")}
            >
              Sprint Result
            </button>
            <button
              type="button"
              aria-pressed={sprintSessionTab === "qualifying"}
              className={sprintSessionTab === "qualifying" ? "active" : ""}
              onClick={() => setSprintSessionTab("qualifying")}
            >
              Sprint Starting Grid
            </button>
          </div>
        </div>

        <div className="table-scroll card-table-wrap" tabIndex={0} role="region"
          aria-label={sprintSessionTab === "results" ? "Sprint classification" : "Sprint starting grid"}>
          {sprintSessionTab === "results" ? (
            <table>
              <thead>
                <tr><th>Pos</th><th></th><th>Driver</th><th>Team</th><th>Time</th><th>Pts</th></tr>
              </thead>
              <tbody>
                {race?.sprint?.length
                  ? race.sprint.map((s) => (
                    <tr key={`${s.position}-${s.driver}`}>
                      <td>{s.position}</td>
                      <td className="avatar-cell"><DriverAvatar driverName={s.driver} season={race?.season} roundNo={roundNo} /></td>
                      <td>{s.driver}</td>
                      <td>{s.team}</td>
                      <td>{classificationTime(s.time)}</td>
                      <td>{s.points}</td>
                    </tr>
                  ))
                  : <tr><td colSpan={6} className="small">{noDataText}</td></tr>}
              </tbody>
            </table>
          ) : (
            <table>
              <thead><tr><th>Pos</th><th></th><th>Driver</th><th>Team</th></tr></thead>
              <tbody>
                {(race?.sprint_starting_grid ?? race?.sprint_qualifying)?.length
                  ? (race.sprint_starting_grid ?? race.sprint_qualifying).map((sq) => (
                    <tr key={`${sq.position}-${sq.driver}`}>
                      <td>{sq.position}</td>
                      <td className="avatar-cell"><DriverAvatar driverName={sq.driver} season={race?.season} roundNo={roundNo} /></td>
                      <td>{sq.driver}</td>
                      <td>{sq.team}</td>
                    </tr>
                  ))
                  : <tr><td colSpan={4} className="small">{noDataText}</td></tr>}
              </tbody>
            </table>
          )}
        </div>
      </div>

      <div className="card top-card session-standings-card qualifying-stack-card" hidden={session !== "race"}>
        <div className="session-card-head">
          <div>
            <h3>Race Session</h3>
            <div className="small">{race?.race}</div>
          </div>
          <div className="session-tabbar">
            <button
              type="button"
              aria-pressed={raceSessionTab === "results"}
              className={raceSessionTab === "results" ? "active" : ""}
              onClick={() => setRaceSessionTab("results")}
            >
              Round Result
            </button>
            <button
              type="button"
              aria-pressed={raceSessionTab === "qualifying"}
              className={raceSessionTab === "qualifying" ? "active" : ""}
              onClick={() => setRaceSessionTab("qualifying")}
            >
              Qualifying
            </button>
          </div>
        </div>

        <div className="table-scroll card-table-wrap" tabIndex={0} role="region"
          aria-label={raceSessionTab === "results" ? "Race classification" : "Qualifying results"}>
          {raceSessionTab === "results" ? (
            <table>
              <thead>
                <tr><th>Pos</th><th></th><th>Driver</th><th>Team</th><th>Time</th><th>Pts</th></tr>
              </thead>
              <tbody>
                {race?.results?.length
                  ? race.results.map((r) => (
                    <tr key={r.position}>
                      <td>{r.position}</td>
                      <td className="avatar-cell"><DriverAvatar driverName={r.driver} season={race?.season} roundNo={roundNo} /></td>
                      <td>{r.driver}</td>
                      <td>{r.team}</td>
                      <td>{classificationTime(r.time)}</td>
                      <td>{r.points}</td>
                    </tr>
                  ))
                  : <tr><td colSpan={6} className="small">{noDataText}</td></tr>}
              </tbody>
            </table>
          ) : (
            <table>
              <thead><tr><th>Pos</th><th></th><th>Driver</th><th>Q1</th><th>Q2</th><th>Q3</th></tr></thead>
              <tbody>
                {race?.qualifying?.length
                  ? race.qualifying.map((q) => (
                    <tr key={q.position}>
                      <td>{q.position}</td>
                      <td className="avatar-cell"><DriverAvatar driverName={q.driver} season={race?.season} roundNo={roundNo} /></td>
                      <td>{q.driver}</td>
                      <td>{q.q1 ?? "—"}</td>
                      <td>{q.q2 ?? "—"}</td>
                      <td>{q.q3 ?? "—"}</td>
                    </tr>
                  ))
                  : <tr><td colSpan={6} className="small">{noDataText}</td></tr>}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </div>
  ) : (
    <div className="top-grid workspace-tables">
      <div className="card top-card qualifying-stack-card">
        <h3>Qualifying Results</h3>
        <div className="table-scroll card-table-wrap" tabIndex={0} role="region" aria-label="Qualifying results">
          <table>
            <thead><tr><th>Pos</th><th></th><th>Driver</th><th>Q1</th><th>Q2</th><th>Q3</th></tr></thead>
            <tbody>
              {race?.qualifying?.length
                ? race.qualifying.map((q) => (
                  <tr key={q.position}>
                    <td>{q.position}</td>
                    <td className="avatar-cell"><DriverAvatar driverName={q.driver} season={race?.season} roundNo={roundNo} /></td>
                    <td>{q.driver}</td>
                    <td>{q.q1 ?? "—"}</td>
                    <td>{q.q2 ?? "—"}</td>
                    <td>{q.q3 ?? "—"}</td>
                  </tr>
                ))
                : <tr><td colSpan={6} className="small">{noDataText}</td></tr>}
            </tbody>
          </table>
        </div>
      </div>

      <div className="card top-card">
        <h3>Round Results</h3>
        <div className="small">{race?.race}</div>
        <div className="table-scroll card-table-wrap" tabIndex={0} role="region" aria-label="Round results">
          <table>
            <thead>
              <tr><th>Pos</th><th></th><th>Driver</th><th>Team</th><th>Time</th><th>Pts</th></tr>
            </thead>
            <tbody>
              {race?.results?.length
                ? race.results.map((r) => (
                  <tr key={r.position}>
                    <td>{r.position}</td>
                    <td className="avatar-cell"><DriverAvatar driverName={r.driver} season={race?.season} roundNo={roundNo} /></td>
                    <td>{r.driver}</td>
                    <td>{r.team}</td>
                    <td>{classificationTime(r.time)}</td>
                    <td>{r.points}</td>
                  </tr>
                ))
                : <tr><td colSpan={6} className="small">{noDataText}</td></tr>}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
