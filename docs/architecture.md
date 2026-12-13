# System Architecture

Vercel serves the React, Vite, and Recharts frontend. Render hosts FastAPI. The frontend sends requests through `frontend/src/api.js` using `VITE_API_BASE` or the localhost fallback.

## Frontend

`frontend/src/app/App.jsx` owns the application shell and shared season, round, and race or sprint selection. `app/selection.js` validates the selection and reads and writes its query parameters with `URLSearchParams`. The workspace navigation uses native buttons. The mode, track ribbon, and latest-season countdown remain in the shell.

| Mode | Workspaces | Data flow |
| --- | --- | --- |
| Casual | Championship, Race Weekend, Driver Form | The Casual seasons, rounds, and session schedule endpoints provide shared context. Championship and Driver Form use the overview endpoint. Race Weekend uses round results and the season's round summaries. Driver Form uses up to five completed rounds' results. |
| Nerd | Positions, Tyre Strategy, H2H, Telemetry, Quali Sim | Engineering GETs provide position history, stints, H2H comparisons, the telemetry catalog and individual traces, and retrospective qualifying simulations. Selected-round classifications supply the Positions summary and H2H roster. |

An explicit season and round are checked against the season list and round summaries, with schedule rows available as a fallback for round validation. In the absence of an explicit round, the schedule supplies the latest round started at FP1 or the first upcoming eligible round. Sprint availability comes from the schedule or recorded results. A restored sprint waits for evidence before running session queries. Season or round changes reset the session to Race. Any analytical context change clears H2H drivers and telemetry driver/lap choices. Switching workspaces retains compatible feature state. Quali Sim depends on season and round.

The address bar is updated in place. Links carry `mode`, `workspace`, `season`, `round`, and `session`, plus optional H2H `driverA` and `driverB`. Telemetry keys are `<channel>Driver` and `<channel>Lap` for `speed`, `gear`, `throttle`, `brake`, and `rpm`. Omitting a telemetry lap selects the fastest lap. The H2H roster and telemetry catalog validate restored comparisons before requests. H2H track-dominance lap choices and other chart filters remain in feature state.

### Request lifecycle

`frontend/src/shared/queries.js` defines TanStack Query keys and freshness settings. Context requests provide seasons, schedule, rounds, and the selected-round result. Countdown and the application shell share a schedule cache entry for the same season. Driver Form shares result entries with the shell. Workspace activation controls overview, recent results, and Nerd requests. The Positions classification summary uses the shared result, while lap-by-lap position history is subscribed only in its chart view. Telemetry deduplicates trace requests across cards that select the same driver and lap. Quali Sim starts on button press. Query changes forward abort signals and cache data under their full selection keys.

## Backend and data

`backend/app/main.py` assembles the FastAPI application, CORS, startup warming, and routers. Routers call services for season, schedule, position, stint, H2H, telemetry, and simulation responses. Services reuse provider clients in `providers/`, calculations in `analytics/`, and bounded runtime caches in `core/`. `season_data.py` loads and builds the published season snapshots. API reads and warmups use in-memory normalization and existing position files. Explicit update commands publish data.

Jolpica supplies calendar and classification data and can supply race lap timing. OpenF1 supplies available car telemetry, tyre compounds, and sector timing. Position history can include reconstructed or carried-forward positions. Missing compounds and trace channels remain unknown or unavailable. The seeded qualifying simulator is retrospective and uses recorded qualifying references and inferred model inputs.

The current application calls GET endpoints. The registered legacy engineering POST and WebSocket paths have no frontend callers. The automated workflow uses the standard-library planner in `backend/scripts/auto_update.py` with `update-gp.ps1` for explicit update work. The [Stage 1 progress log](stage1-progress.md) records the endpoint contracts, cache policy, and verification.
