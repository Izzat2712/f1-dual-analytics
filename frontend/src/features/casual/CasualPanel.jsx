import React, { lazy, Suspense } from "react";
import ChampionshipProgression from "../championship/ChampionshipProgression.jsx";
import DriverForm from "../driver-form/DriverForm.jsx";
import Teammates from "../driver-form/Teammates.jsx";
import RoundResults from "./RoundResults.jsx";
import StandingsTables from "./StandingsTables.jsx";

const FORM_TABS = [["recent", "Recent form"], ["teammates", "Teammates"]];
const CHAMPIONSHIP_TABS = [["standings", "Standings & progression"], ["reliability", "Reliability"]];
const Reliability = lazy(() => import("../reliability/Reliability.jsx"));

export default function CasualPanel({
  activity, overview, race, roundsSummary, roundNo, season, session, sprintAvailable, formTab, onFormTabChange,
  championshipTab, onChampionshipTabChange,
}) {
  const noDataText = "No data yet for this season/round.";
  const showChampionship = (activity.overview && !activity.form) || activity.reliability;

  function navigateFormTabs(event) {
    const index = { Home: 0, End: 1, ArrowLeft: formTab === "recent" ? 1 : 0, ArrowRight: formTab === "recent" ? 1 : 0 }[event.key];
    if (index === undefined) return;
    event.preventDefault();
    onFormTabChange(FORM_TABS[index][0]);
    event.currentTarget.children[index].focus();
  }

  function navigateChampionshipTabs(event) {
    const other = championshipTab === "standings" ? 1 : 0;
    const index = { Home: 0, End: 1, ArrowLeft: other, ArrowRight: other }[event.key];
    if (index === undefined) return;
    event.preventDefault();
    onChampionshipTabChange(CHAMPIONSHIP_TABS[index][0]);
    event.currentTarget.children[index].focus();
  }

  return (
    <>
      <div className="casual-layout" hidden={!showChampionship && !activity.weekend && !activity.form}>
        {activity.form && (
          <div className="engineering-tabbar" role="tablist" aria-label="Driver Form" onKeyDown={navigateFormTabs}>
            {FORM_TABS.map(([tab, label]) => (
              <button key={tab} type="button" role="tab" id={`form-tab-${tab}`} aria-controls={`form-panel-${tab}`}
                aria-selected={formTab === tab} tabIndex={formTab === tab ? 0 : -1}
                className={formTab === tab ? "active" : ""} onClick={() => onFormTabChange(tab)}>{label}</button>
            ))}
          </div>
        )}
        <div role="tabpanel" id="form-panel-recent" aria-labelledby="form-tab-recent" hidden={!activity.form || activity.teammates}>
          <DriverForm active={activity.form && !activity.teammates} overview={overview} season={season} roundsSummary={roundsSummary} roundNo={roundNo} />
        </div>
        <div role="tabpanel" id="form-panel-teammates" aria-labelledby="form-tab-teammates" hidden={!activity.teammates}>
          <Teammates active={activity.teammates} season={season} />
        </div>
        {showChampionship && (
          <div className="engineering-tabbar" role="tablist" aria-label="Championship" onKeyDown={navigateChampionshipTabs}>
            {CHAMPIONSHIP_TABS.map(([tab, label]) => (
              <button key={tab} type="button" role="tab" id={`championship-tab-${tab}`}
                aria-controls={`championship-panel-${tab}`} aria-selected={championshipTab === tab}
                tabIndex={championshipTab === tab ? 0 : -1} className={championshipTab === tab ? "active" : ""}
                onClick={() => onChampionshipTabChange(tab)}>{label}</button>
            ))}
          </div>
        )}
        <div className="championship-results" role="tabpanel" id="championship-panel-standings"
          aria-labelledby="championship-tab-standings" hidden={!showChampionship || activity.reliability}>
          {showChampionship && !activity.reliability && (
            <div className="top-grid workspace-tables">
              <StandingsTables overview={overview} roundNo={roundNo} noDataText={noDataText} />
            </div>
          )}
          <ChampionshipProgression active={showChampionship && !activity.reliability}
            overview={overview} roundsSummary={roundsSummary} roundNo={roundNo} />
        </div>
        <div role="tabpanel" id="championship-panel-reliability" aria-labelledby="championship-tab-reliability"
          hidden={!activity.reliability}>
          {activity.reliability && (
            <Suspense fallback={<div className="card" role="status">Loading reliability dashboard…</div>}>
              <Reliability active={activity.reliability} season={season} />
            </Suspense>
          )}
        </div>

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
