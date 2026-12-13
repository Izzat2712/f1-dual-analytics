# F1 Dual Analytics · Stage 1 progress

## Permanent development constraints

- Preserve Casual Mode, Nerd Mode, existing design, supported seasons, API contracts, and legitimate F1 data.
- Preserve React, Vite, Recharts, FastAPI, Vercel, and Render.
- Preserve GitHub Actions automation, dry-run safeguards, standard-library-only planner imports, and the manual `.\update-gp.ps1 2026 9` command.
- Preserve unrelated changes and existing untracked files. Approval is required for commits, pushes, deployments, or production data updates.
- Keep mock, simulated, and estimated values distinct from recorded F1 observations. Implement only the authorized stage.

## Current architecture

- Vercel serves the React/Vite/Recharts client. The application shell lives in `frontend/src/app/`, feature components in `frontend/src/features/`, and common components and helpers in `frontend/src/shared/`. `frontend/src/api.js` uses `VITE_API_BASE` with a localhost fallback. Render hosts FastAPI.
- The shell shares season, round, and compatible session context across Casual and Nerd workspaces. It restores shareable state from the URL and activates TanStack Query subscriptions for the workspace in use.
- Casual reads season JSON for 2021–2026 plus Jolpica schedules. Nerd reads season classifications, position caches, and Jolpica/OpenF1 timing and telemetry when available. Qualifying simulation uses seeded Monte Carlo with recorded qualifying references and inferred model inputs.
- `backend/app/main.py` assembles FastAPI, CORS, startup warming and routers. `backend/app/season_data.py` owns season snapshot loading and generation. API and warmup reads normalize snapshots in memory and use published position files when valid. The explicit updater persists generated data.
- The Actions workflow calls `backend/scripts/auto_update.py`. Planner imports go through the standard-library-only `season_data` module. OpenF1 imports from `app.main` are deferred to timing work. The manual updater invokes the season builder and can warm positions and smoke-test endpoints.

## Stage checklist

- [x] 1.0 Baseline contracts, fixtures, measurements, and known failures
- [x] 1.1 Data Correctness
- [x] 1.2 Backend Modularisation
- [x] 1.3 Backend Performance
- [x] 1.4 Frontend Modularisation
- [x] 1.5 Frontend Request Management
- [x] 1.6 Navigation and Selection
- [x] 1.7 Final Review — PASS after targeted fixes
- [x] 1.8 Targeted Regression Fixes

Stage 1.1 follows the approved data correctness audit. Stage 1.7 initially failed on two blockers, both resolved and verified in Stage 1.8.

## Baseline results

- Audited and current HEAD `411297c` on `stage2`. No initial tracked changes. Existing untracked files were `backend/data/positions_cache/2026_15_race.json`, `backend/data/positions_cache/2026_9_sprint.json`, and `push-gp-update.ps1`.
- Updater regression suite passed 13 tests, including planner import isolation and dry-run staging safeguards.
- Offline API suite passed 8 contract tests with 2 expected failures. It copies the tracked 2025 season snapshot and mocks all Jolpica/OpenF1 responses. Fixtures cover Australia race, China sprint, and unavailable timing. Tests use FastAPI TestClient without startup warming, external requests, or credentials.
- Vite 5.4.21 production build passed in 8.20 s. Entry JS was 633.32 kB minified and 177.43 kB gzip. CSS was 35.39 kB minified and 7.86 kB gzip. Vite warned of a chunk exceeding 500 kB. Sizes are Vite's bundle report and exclude copied public assets.
- Live provider timing, deployed latency, and browser performance measurements are unavailable in this baseline.

## Active API contracts

All paths below use `/api` and GET. The frontend shell and features call all 11 Casual and Nerd routes via `frontend/src/api.js`.

| Path | Query and response contract |
| --- | --- |
| `/casual/seasons` | `seasons` array of year integers, 2021–2026 at baseline |
| `/casual/overview` | `season`. Driver, constructor, and power-unit standings and progression, plus `rounds_count`, `latest_round`, `latest_track`, and `generated_from` |
| `/casual/results/{round_no}` | `season`. Track, summary, `results`, `qualifying`, `sprint`, `sprint_qualifying`, and `session_schedule`. Missing round returns 404 |
| `/casual/rounds` | `season`. `season`, `count`, and `rounds` summaries with nullable `sprint_winner` |
| `/casual/session-schedule` | `season`. `season`, `count`, and `rounds` containing track metadata and `session_schedule` entries with `code`, `label`, and `start_utc` |
| `/engineering/positions/{round_no}` | `season`, `session`. Session and source, driver/team rows, lap rows keyed by driver name, DNF and completed-lap fields. Unavailable timing returns 200 with empty collections |
| `/engineering/tyre-strategy/{round_no}` | `season`, `session`. Source, total laps, driver stints with compound and lap range, timing metrics and notes. Unavailable timing returns 200 with empty drivers and zero laps |
| `/engineering/h2h/{round_no}` | `season`, `session`, `driver_a`, `driver_b`. Driver identities, lap times, pace, sector availability and dominance. Too few drivers returns 404. Duplicate selection returns 400 |
| `/engineering/telemetry/{round_no}` | `season`, `session`. Source, total laps, driver entries with selectable laps and nullable `fastest_lap` |
| `/engineering/telemetry/{round_no}/trace` | `season`, `session`, `driver`, `lap` (number or `fastest`). Driver/lap metadata, source, stats, and samples. Invalid lap syntax returns 400. No trace for a known driver returns 200 with empty samples, no selected lap, and null stats |
| `/engineering/quali-simulator/{round_no}` | `season`, `simulations` (400–20,000, defaults to 5,000), `chaos` and `form_bias` (0–1). Reference and expected grids, probabilities, heatmap, driver details, assumptions, and cutoffs. Missing qualifying returns 404 and invalid inputs return 422 |

- Preserve `race` and `sprint` as session values and `race` as the default. The frontend sends full driver names. Preserve FastAPI’s JSON `detail` field and the distinction between an HTTP error and an available response envelope with missing measurements.
- Casual data routes default to 2025, except the season schedule which defaults to the latest supported season. Unsupported values return 400. The listed Nerd routes default to 2025 when omitted. Unsupported years return 400. Invalid session values return 422.
- Operational GET routes are `/health`, `/warmup`, and `/warmup/positions`. Health returns `{"status":"ok"}`. The Stage 1.3 section describes warmup behavior and limits.
- FastAPI also registers POST routes under `/api/engineering` for `/driver-analysis`, `/telemetry/analyze`, `/lap/predict`, `/strategy/simulate`, and `/network/simulate`, plus WebSocket `/ws/network-stream`. The current frontend has no callers for these routes.

## Stage 1.1 corrections and contract changes

- Telemetry exposes `axis: "sample_progress_pct"`. Each sample keeps `distance_pct` as an alias for normalized original sample index. The UI labels sample progress. Missing and invalid channel values stay null, including at the first sample. Neutral gear and measured zero remain valid. Stats use valid channel readings before selection of up to 220 display samples. Trace quality reports the original count, downsampling, no channel fill and whether the lap window used duration or the next lap start. Unbounded laps return unavailable.
- [OpenF1 car data](https://openf1.org/docs/#car-data) documents a tentative DRS mapping. Samples keep `drs_raw` and add `drs_state`. Codes 10, 12 and 14 map to open (1). Codes 0 and 1 map to closed (0). Code 8 indicates eligibility and is grouped with closed (0) for the binary channel. Unclear or missing codes are unknown (null). From 2026 the legacy channel is unsupported (null). No active aerodynamics inference is made.
- Recorded OpenF1 stint ranges take precedence over pit boundaries. Pit stops alone can supply ranges with UNKNOWN compounds. Gaps and missing compounds stay UNKNOWN, even across an entire strategy. Each stint includes `compound_source` (openf1 or unknown). `pace_trend_s_per_lap` and its legacy alias `degradation_s_per_lap` report a linear slope over actual timed lap numbers, null with fewer than two timed laps.
- Missing frontend measurements display a dash or a chart gap. This includes sector averages, comparisons, consistency, progression and telemetry stats. Position tooltips no longer substitute the last seen position for an absent observation.
- Casual results add `sprint_starting_grid` with the same rows as legacy `sprint_qualifying`. The result tab says Sprint Starting Grid. The schedule retains its actual sprint qualifying session code and label.
- OpenF1 matching requires a unique session of the requested name, country and season on the race date or one to two days earlier for a sprint. Missing or ambiguous matches are rejected. Sprint H2H returns 404 if OpenF1 timing is unavailable. Race H2H retains the Jolpica fallback. Both baseline expected failures now pass as ordinary regressions.
- Newly built positions include quality metadata for reconstruction from lap times or reported positions with carried-forward lap numbers. Existing disk caches were left intact.
- The simulator exposes `simulation_type: "retrospective"`. UI and assumptions disclose observed qualifying inputs and potentially later standings. Simulation logic is unchanged.

### Verification

13 automation tests, 18 offline API tests and 2 frontend observation tests passed. Coverage includes session identity, unsupported requests, gaps in timed laps and compounds, DRS codes, missing channels, unbounded laps, sample progress and pre-downsampling stats. Vite 5.4.21 built successfully in 5.05 s. Entry JS was 632.54 kB minified and 177.51 kB gzip. The existing 500 kB chunk warning remains.

### Remaining limitations

- No physical distance integration, lap eligibility engine, fuel correction or predictive model. Traffic, pit stops and other conditions can affect the observed slope. Chart downsampling can omit individual observations.
- Position reconstruction and gap carry-forward remain. Existing caches may lack quality metadata. Cache repair can rebuild lap zero using finishing order when result rows lack a grid, including sprint rows with a separate starting grid. The tracked Australia 2025 race cache is v5 while the loader requires v15. No cache migration was performed.
- Tests use offline providers and temporary data directories. Live provider coverage, historical edge cases and browser rendering were outside scope.

## Stage 1.2 backend modularisation

| Location under `backend/app/` | Responsibilities |
| --- | --- |
| `core/` | `config.py` holds environment settings, round mappings and warmup parsing. `errors.py` validates supported seasons. `cache.py` owns shared runtime caches and position file I/O. |
| `providers/` | `openf1.py` handles authentication, requests, session matching and timing data. `jolpica.py` handles live results, lap and pit data, and fast position requests. |
| `analytics/` | `drivers.py`, `timing.py`, `positions.py`, `pace.py`, `tyres.py` and `telemetry.py` contain reusable calculations. Legacy synthetic helpers remain isolated in `synthetic.py` with no API callers. |
| `simulation/qualifying.py` | Existing seeded retrospective Monte Carlo simulator, qualifying references and form calculations. |
| `services/` | `seasons.py`, `schedule.py` and `warmup.py` coordinate season operations. `positions.py`, `tyres.py`, `h2h.py` and `telemetry.py` assemble session responses. |
| `routers/` | `health.py` registers health and warmup routes, `casual.py` registers Casual Mode, and `engineering.py` registers engineering routes and the existing WebSocket. |

`app.main:app` and the lazy `from app import app` export resolve to the same application. `app.main` re-exports `build_round_positions` for the manual updater and `fetch_openf1` and `get_openf1_sessions` for deferred automation imports. The fitted synthetic model had no consumers, so its import-time training was removed. Prediction, strategy and network simulation POSTs still return unavailable responses.

Further extraction of the snapshot builder and shared Jolpica fetch/retry code was deferred to preserve the standard-library-only planner path. `season_data.py` is unchanged. The runtime provider reuses its fetch function.

### Verification

The 18 existing offline API tests passed after each extraction group. The complete backend suite passed all 34 tests, including 13 automation tests and 21 API and compatibility tests. Three new tests cover compatibility exports, shared updater/API position caching and inactive engineering POSTs. Tests patch the provider and cache modules directly. A separate comparison found identical OpenAPI schemas for all 19 HTTP paths before and after extraction. The WebSocket path and single startup handler were also checked. No live provider requests or historical backfills were needed.

## Stage 1.3 backend performance

### Cache policy

| Cache | Entry cap per process | Successful entry TTL |
| --- | ---: | ---: |
| Season snapshots | 8 | 15 minutes |
| Position responses | 96 | 15 minutes |
| Tyre strategy and telemetry catalogs | 64 each | 5 minutes |
| H2H comparisons and per-driver sector summaries | 48 and 64 | 5 minutes |
| Processed telemetry traces | 64 | 5 minutes |
| Jolpica responses and OpenF1 session listings and timing responses | 384, 24 and 128 | 5 minutes |
| Raw OpenF1 car-data responses | 12 | 2 minutes |
| Round and season schedules | 96 and 12 | 5 minutes |
| Qualifying simulations | 16 | 15 minutes |

- Caches use monotonic expiry, least-recently-used eviction and one in-flight load per key. Temporary provider failures, empty responses and selected degraded results use a 15-second TTL. Representative degraded entries include H2H fallbacks, catalogs missing driver laps and tyre strategies with all compounds unknown. Consolidated provider queries share cached pages, session laps and drivers across engineering endpoints. Auth keeps one OpenF1 token and renews it ahead of its reported expiry.
- Snapshot file revisions are part of season, schedule, provider and derived response keys. Positions also track the published position file revision and store a fingerprint of the relevant round inputs on explicit writes. Legacy v15 files remain readable for the snapshot present at process start, since checkout order can affect modification times. After an in-process snapshot change, a legacy file must be at least as recent as that snapshot. Provider-side changes without a corresponding local file revision become visible through TTL refresh.
- Normal API requests and HTTP and startup warmups keep generated data read-only. A missing or invalid season snapshot yields a sanitized 500 until a valid snapshot is published by the builder. The manual updater still writes snapshots and atomically publishes generated position files. The Actions workflow and standard-library-only planner path remain in use.
- Jolpica runtime calls use one attempt with a socket timeout of up to 4 seconds. OpenF1 generally uses one attempt with a 4-second default socket timeout, with up to two attempts at selected timing call sites and a 6-second ceiling. A rejected token can trigger one authentication refresh and retry within the call budget. Engineering provider work uses a shared 22-second budget per operation. The runtime respects provider-wide Retry-After cooldowns, including HTTP dates, and returns through existing fallbacks when the wait exceeds the available budget. Jolpica ingestion retains up to five attempts and OpenF1 ingestion up to four. Logs include the provider, operation and status or failure class.
- Request starts are paced per process at 300 ms for Jolpica with 500 per hour and 340 ms for OpenF1 with 30 per minute. OpenF1 uses the community tier limits even when credentials are configured. Shared egress across processes can still cause upstream throttling. [Jolpica rate limits](https://github.com/jolpica/jolpica-f1/blob/main/docs/rate_limits.md), [OpenF1 access tiers](https://openf1.org/).
- Warmup defaults to the latest supported season and honors the existing environment overrides. Public position warmup accepts a single concurrent run and stops scheduling rounds after its 22-second budget, reporting the rounds it warmed. The qualifying simulator preserves the 400–20,000 run range and shares identical requests. One uncached simulation runs at a time per process. Overlapping warmups and distinct uncached simulations when busy return 429 with Retry-After.

### Verification and measurements

- All 52 offline backend tests passed in 1.91 s, including 13 updater tests. Coverage includes exact expiry, eviction, concurrent identical loads, negative-cache recovery, numeric and date Retry-After, snapshot and position-file revisions, API read-only behavior, warmup defaults and overload responses. The updater tests verify planner import isolation and dry-run staging safeguards.
- A cold fixture H2H comparison used five OpenF1 calls, down from six in the original call path, by requesting the session laps once for both drivers. An identical repeat used zero calls. A repeated telemetry trace used zero calls, down from three with its session and catalog already warm. A season schedule followed by a round result used one Jolpica request, down from two. Two concurrent identical fixture loads invoked one loader.
- Sector sample selection uses two binary searches per half-open interval after sorting. On 20,000 presorted timestamped samples across 210 sectors, the median of seven local runs fell from 219.54 ms for scanning to 0.79 ms for indexed selection. Both methods selected identical samples. This measures the selection step and excludes provider latency, sorting and sector statistics.
- Verification used offline fixtures and temporary files. Live latency, production traffic and browser behavior were outside scope.

## Stage 1.4 frontend modularisation

| Location under `frontend/src/` | Responsibilities |
| --- | --- |
| `App.jsx`, `app/App.jsx` | Entry re-export and application shell. The shell owns mode, season, round, overview, round summaries, and selected-round results. |
| `features/countdown/SessionCountdown.jsx` | Latest-season session schedule, clock, countdown, and session chips. |
| `features/casual/` | `CasualPanel` arranges the cards and round summary. `StandingsTables` renders driver and constructor standings. `RoundResults` owns the race and sprint result tabs. |
| `features/championship/` | `ChampionshipProgression` owns driver, constructor, and power-unit chart filters, tooltips, and axes. `progression.js` prepares the visible rows and points axis. |
| `features/driver-form/DriverForm.jsx` | Recent-round result loading, form calculations, and the six driver selectors. |
| `features/engineering/EngineeringPanel.jsx` | Nerd Mode tab selection and sprint-weekend context. Feature components stay mounted across tab switches and render only when active, preserving selections and existing request triggers. |
| `features/positions/`, `features/tyre-strategy/`, `features/h2h/`, `features/telemetry/`, `features/qualifying-simulator/` | Each feature owns its API requests, controls, and presentation. |
| `shared/` | Observation and display formatting, chart colours, country flags, schedule and round helpers, the update-effect hook, identity images, info hints, and the GitHub icon. |

The shell still supplies global season and round selections and shared round data to the panels. The countdown loads the latest season's schedule separately from the shell's selected-season auto-round lookup. Driver Form can reuse the selected-round response and fetches the rest of its recent rounds. Engineering features retain their existing round and season resets. Table cards still share the CSS grid in Casual Mode, and `styles.css` remains global to preserve cascade and layout.

Removed the unused single-card countdown and driver portrait after checking references. A stable empty championship series keeps filter reset effects from repeatedly firing while overview data is missing.

### Verification

The Vite 5.4.21 production build passed with the existing 500 kB JavaScript chunk warning. The generated stylesheet matched the pre-refactor build byte for byte. All five frontend tests passed, including the two existing observation tests and focused coverage for schedule-driven round selection, progression gaps and axis bounds, and time formatting. Static checks resolved imports and JSX references and matched all 29 retained effect definitions and dependencies, 13 API call sites, and eight Recharts chart configurations against the pre-refactor source.

## Stage 1.5 frontend request management

The Stage 1.5 request lifecycle supersedes the Stage 1.4 loading behavior. Under `frontend/`, `package.json` and `package-lock.json` add TanStack React Query v5. `src/main.jsx` provides one client. `src/api.js` keeps the existing wrappers, adds an optional trailing signal and checks responses centrally. Errors retain HTTP status and FastAPI detail. Aborts propagate separately.

`src/shared/queries.js` defines the following ordered keys. Each resource name starts a separate key.

| Resource | Remaining key fields |
| --- | --- |
| seasons | None |
| overview, rounds, schedule | season |
| results | season, round |
| positions, tyres, catalog | season, round, session |
| h2h | season, round, session, driver A, driver B |
| trace | season, round, session, driver, lap as a string or fastest |
| simulator | season, round, simulations, chaos percent, form bias percent |

Successful data from earlier UTC calendar years stays fresh for one hour. Current data stays fresh for one minute, schedules for five minutes and the season list for 15 minutes. Unavailable sources and pending or empty result sets use 15 seconds. Staleness permits a refresh on reuse or reconnect. There is no polling or focus refresh. Inactive cache entries expire after one hour. Network and 5xx errors get one retry. HTTP 4xx responses and manual simulations get none.

`src/app/App.jsx` and `features/countdown/SessionCountdown.jsx` share schedules when their seasons match. `features/driver-form/DriverForm.jsx` shares round results with the shell and flags incomplete recent form. The shell reports loading and partial failures while available sections render. Selection changes use independent cache entries with no previous-selection placeholder.

Under `src/features/`, `engineering/EngineeringPanel.jsx` preserves tab controls across switches and resets session controls on season or round changes. `positions/Positions.jsx`, `tyre-strategy/TyreStrategy.jsx`, `h2h/H2H.jsx` and `telemetry/Telemetry.jsx` subscribe only when active and eligible. Trace cards share one request per driver and lap in a session. `qualifying-simulator/QualifyingSimulator.jsx` runs only on button press and hides results when inputs change. The old `src/shared/useDidUpdateEffect.js` hook became unused and was removed.

### Verification

From `frontend/`, `node --test tests/*.test.js` passed all 10 tests. Five mocked tests in `tests/queries.test.js` cover shared caching, cancellation and late responses, trace and comparison keys, manual execution, validation errors and unavailable-data freshness. Vite 5.4.21 built successfully in 4.70 seconds using a temporary output directory. Entry JavaScript measured 675.25 kB minified and 190.87 kB gzip. The existing 500 kB chunk warning remains.

## Stage 1.6 navigation and selection

- Casual Mode groups existing features into Championship, Race Weekend, and Driver Form. Nerd Mode has Positions, Tyre Strategy, H2H, Telemetry, and Quali Sim workspaces. The application shell, latest-season countdown, chart components, and responsive breakpoints remain in use.
- Shared season and round selectors resolve against published catalogs. An explicit valid round wins over schedule detection. Automatic selection uses the existing FP1-based schedule rule and is pinned once resolved. The shared session selector offers Sprint when the calendar or classifications show one. Quali Sim continues to use qualifying for the selected round.
- Changing season or round returns the context to Race. Session-scoped filters and comparisons reset when the analytical context changes. Workspace switches preserve compatible controls, including independent H2H driver and lap slots and telemetry card selections.
- The address bar preserves unrelated query parameters and the fragment. Stage 1.6 replaces the current URL in place with the selected mode, workspace, season, round, and session. It also restores H2H driver pairs and telemetry card driver/lap selections. H2H lap selections and chart filters remain local to their features. Pending sprint and comparison links wait for the corresponding session and driver/lap data before issuing analytical requests.
- Overview runs for Championship and Driver Form. Driver Form subscribes to its recent rounds only when active. The Positions summary reuses the selected-round classification and its trace view subscribes to position history. The other Nerd queries follow workspace activation, with the simulator still running on demand.
- Controls expose their labels and active states, tables and charts support keyboard focus, and tyre stint details can be closed with Escape. The views describe source coverage and distinguish unavailable measurements from recorded values.

### Verification

All 18 frontend tests passed. Added coverage includes URL parsing and round trips, automatic and explicit round selection, sprint compatibility, dependent resets, comparison restoration, and request activation and cache reuse. An offline Node render exercised all eight workspaces with fixture data. The Vite 5.4.21 production build passed in a temporary output directory. The existing JavaScript chunk-size warning remains.

## Stage 1.8 targeted regression fixes

- **Position cache recovery.** A failed Jolpica classification could leave timing rows without mapped drivers. Positions now try the existing OpenF1 fallback when Jolpica has no mapped positions or lap times. Position history needs at least one positive integer position for a listed driver on a positive-numbered lap. The API returns the existing unavailable envelope when no usable history exists and caches it for 15 seconds. Disk reads and writes reject unusable histories, including grid-only payloads. The Positions view and frontend freshness policy share the same check. Partial histories with a usable observation retain normal cache behaviour.
- **Telemetry URL restoration.** While catalog coverage is unresolved, an explicit driver and lap remain selected and stay in the URL. That card waits before requesting a trace. A refreshed catalog that confirms the lap activates its original trace. A populated lap list for the selected driver can still establish that a lap is invalid, in which case the selection falls back to Fastest Lap. User edits and season, round and session resets retain their existing behaviour.

### Verification

- The targeted backend file passed all 20 tests and the two targeted frontend files passed all 15 tests. The full suites passed 54 backend and 20 frontend tests.
- The Vite 5.4.21 production build completed in 5.12 seconds. Entry JavaScript was 681.00 kB minified and 193.41 kB gzip. The existing chunk-size warning remains.
- Python with site packages disabled imported the automation planner and dataset builder. PowerShell parsed the manual updater with zero errors, and its Python call signatures remain compatible. The offline contract suite passed. All 19 HTTP paths and the WebSocket remain registered, with only the existing Stage 1 session enums differing from the baseline OpenAPI schema.
- Published datasets, the Actions workflow and the manual updater are unchanged. The two pre-existing local position files and the local push script retain their original hashes.

Stage 1.7 verdict revised to **PASS**. Both confirmed blockers are closed and the required local checks passed. Catalog recovery uses the existing query refresh triggers. Live provider behaviour, real updater and Actions runs, browser rendering and deployed behaviour remain unverified. Existing historical position reconstruction and cache limitations still apply.

## Exact commands run from the repository root

```powershell
backend/.venv/Scripts/python.exe -m unittest discover -s backend/tests -p test_auto_update.py
backend/.venv/Scripts/python.exe -m unittest discover -s backend/tests -p test_api_contracts.py
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_backend_performance.py
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests
backend/.venv/Scripts/python.exe -m unittest discover -s backend/tests
node --test frontend/tests/observations.test.js
node --test frontend/tests/observations.test.js frontend/tests/shared-frontend.test.js
node --test frontend/tests/selection.test.js frontend/tests/queries.test.js
node --test frontend/tests/*.test.js
$dest = Join-Path ([System.IO.Path]::GetTempPath()) ('f1-stage1-vite-' + [guid]::NewGuid().ToString('N'))
npm.cmd --prefix frontend run build -- --outDir $dest
```
