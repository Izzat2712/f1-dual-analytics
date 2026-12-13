import React from "react";
import { DriverAvatar, TeamLogo } from "../../shared/IdentityImages.jsx";

export default function StandingsTables({ overview, roundNo, noDataText }) {
  return (
    <>
      <div className="card top-card driver-card">
        <h3>Driver Standings</h3>
        <div className="table-scroll card-table-wrap" tabIndex={0} role="region" aria-label="Driver standings">
          <table>
            <thead>
              <tr><th>Pos</th><th></th><th>Driver</th><th>Team</th><th>Wins</th><th>Podiums</th><th>Pts</th></tr>
            </thead>
            <tbody>
              {overview?.driver_standings?.length
                ? overview.driver_standings.map((d) => (
                  <tr key={d.position}>
                    <td>{d.position}</td>
                    <td className="avatar-cell"><DriverAvatar driverName={d.driver} season={overview?.season || 2025} roundNo={roundNo} /></td>
                    <td>{d.driver}</td>
                    <td>{d.team}</td>
                    <td>{d.wins}</td>
                    <td>{d.podiums ?? "-"}</td>
                    <td>{d.points}</td>
                  </tr>
                ))
                : <tr><td colSpan={7} className="small">{noDataText}</td></tr>}
            </tbody>
          </table>
        </div>
      </div>

      <div className="card top-card constructor-card">
        <h3>Constructor Standings</h3>
        <div className="table-scroll card-table-wrap" tabIndex={0} role="region" aria-label="Constructor standings">
          <table>
            <thead>
              <tr><th>Pos</th><th>Team</th><th>Podiums</th><th>Pts</th></tr>
            </thead>
            <tbody>
              {overview?.constructor_standings?.length
                ? overview.constructor_standings.map((c) => (
                  <tr key={c.position}>
                    <td>{c.position}</td>
                    <td className="constructor-team-cell">
                      <div className="constructor-team-stack">
                        <span className="constructor-team-name">{c.team}</span>
                        <TeamLogo teamName={c.team} season={overview?.season || 2025} roundNo={roundNo} />
                      </div>
                    </td>
                    <td>{c.podiums ?? "-"}</td>
                    <td>{c.points}</td>
                  </tr>
                ))
                : <tr><td colSpan={4} className="small">{noDataText}</td></tr>}
            </tbody>
          </table>
        </div>
      </div>
    </>
  );
}
