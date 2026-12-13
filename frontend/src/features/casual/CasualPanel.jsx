import React from "react";
import ChampionshipProgression from "../championship/ChampionshipProgression.jsx";
import DriverForm from "../driver-form/DriverForm.jsx";
import RoundResults from "./RoundResults.jsx";
import StandingsTables from "./StandingsTables.jsx";

export default function CasualPanel({ activity, overview, race, roundsSummary, roundNo, season, session, sprintAvailable }) {
  const noDataText = "No data yet for this season/round.";

  return (
    <>
      <div className="casual-layout" hidden={!activity.overview && !activity.weekend}>
        <DriverForm active={activity.form} overview={overview} season={season} roundsSummary={roundsSummary} roundNo={roundNo} />
        {activity.overview && !activity.form && (
          <div className="top-grid workspace-tables">
            <StandingsTables overview={overview} roundNo={roundNo} noDataText={noDataText} />
          </div>
        )}
        <ChampionshipProgression active={activity.overview && !activity.form} overview={overview} roundsSummary={roundsSummary} roundNo={roundNo} />

        <RoundResults key={roundNo} active={activity.weekend && Boolean(roundNo && session)} race={race} roundNo={roundNo}
          noDataText={noDataText} isSprintWeekend={sprintAvailable} session={session} />
        {activity.weekend && (
          <div className="card rounds-card">
            <h3>{season} Stats For Every Round</h3>
            <p className="small">Classifications use Jolpica data. A dash marks an unavailable result or a session that did not take place.</p>
            <div className="table-scroll" tabIndex={0} role="region" aria-label="Season round summaries">
              <table>
                <thead>
                  <tr><th>Rnd</th><th>Race</th><th>Winner</th><th>Pole</th><th>Fastest Lap</th><th>Sprint</th></tr>
                </thead>
                <tbody>
                  {roundsSummary?.length
                    ? roundsSummary.map((r) => (
                      <tr key={r.round}>
                        <td>{r.round}</td>
                        <td>{r.race_name}</td>
                        <td>{r.winner ?? "—"}</td>
                        <td>{r.pole ?? "—"}</td>
                        <td>{r.fastest_lap_driver ?? "—"}</td>
                        <td>{r.sprint_winner ?? "—"}</td>
                      </tr>
                    ))
                    : <tr><td colSpan={6} className="small">{noDataText}</td></tr>}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </div>
    </>
  );
}
