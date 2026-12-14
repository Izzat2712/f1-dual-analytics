# F1 Dual Analytics · Stage 3 progress

## Architecture and permanent constraints

- Follow the permanent constraints in [Stage 1](stage1-progress.md#permanent-development-constraints) and the historical-data boundaries in [Stage 2](stage2-progress.md#approved-architecture). Preserve both modes, existing API contracts, local work, published snapshots, position caches, updater and Actions workflow.
- Stage 3.1 uses the read-only season snapshot loader directly. This keeps the comparison independent of the live round overlay, current lineups, standings, and historical session integration. Supported seasons follow the existing snapshot discovery and validation rules.
- `analytics/teammates.py` computes the comparison from snapshot rounds. `services/season_comparisons.py` owns snapshot loading and caching. No dependencies, provider requests, historical ingestion, or generated production datasets were added.

## Permanent Product and Visual Design Direction

F1 Dual Analytics must feel like a modern, immersive and interactive Formula 1 dashboard, rather than a static statistical report.

- Draw inspiration from F1 broadcast graphics, motorsport dashboards and professional race engineering software.
- Prioritize engaging visualizations, driver imagery, team branding, circuit graphics and interactive comparisons.
- Use visual storytelling and meaningful performance indicators instead of relying primarily on tables and small statistic cards.
- Make charts interactive and synchronized where analytically appropriate.
- Use purposeful, lightweight animations and transitions.
- Present key insights prominently, with detailed statistics available through progressive disclosure.
- Casual Mode should be visually engaging, intuitive and accessible.
- Nerd Mode should resemble a professional motorsport analytical workstation.
- Maintain a consistent visual identity across all new features.
- Preserve responsive layouts, accessibility, analytical accuracy and application performance.
- Use appropriately licensed, optimized image assets with graceful fallbacks.
- Do not introduce unnecessary dependencies or sacrifice data correctness for visual appeal.
- Keep technical diagnostics in development and debugging tools. In the dashboard, show meaningful insights and essential data limitations in plain language, with methodology available on demand.

Apply these principles to all subsequent development stages.

## Stage checklist

- [x] 3.0 · Confirm Stage 1 and 2 handoff and review the published snapshot fields needed for Stage 3.1.
- [x] 3.1 · Publish and display season teammate comparisons with offline verification.
- [x] 3.1B · Teammate comparison presentation and asset coverage.
- [x] 3.2 · Shared lap eligibility.
- [x] 3.3A · Race pace and driver consistency backend.
- [x] 3.3B · Interactive Race Pace workspace.
- [x] 3.3C · Simplify Race Pace eligibility and coverage.
- [x] 3.4 · Reliability dashboard.
- [x] 3.5A · Session Insights backend.
- [x] 3.5B · Interactive Race Pace tabs.
- [x] 3.6 · Interactive Race Control Timeline inside Positions.
- [x] 3.7A · Advanced Tyre Performance backend.
- [x] 3.7B · Interactive Tyre Performance dashboard.
- [x] 3.8 · Interactive Pit Stop Performance.
- [x] 3.9 · Measured Race Gaps and Close Running.
- [ ] 3.10 · Scope pending.

## Teammate endpoint

`GET /api/casual/teammates?season=2025` returns `season`, `source: "published_season_snapshot"`, `generated_from`, selectable `constructors`, `pairings`, and `coverage`. Unsupported years use the existing 400 response. A readable season with no shared pairings returns empty arrays.

- A pairing contains `constructor`, two ordered `drivers`, sorted `shared_rounds`, `race`, `qualifying`, `sprint`, `points`, `points_progression`, and `events`. Two-element arrays follow driver A/B order throughout. Results for the same two drivers at different constructors are separate pairings.
- A shared round has joint constructor membership in at least one recorded race, qualifying, or sprint session. Explicit membership takes precedence. A missing qualifying constructor requires an actual qualifying row and exactly one constructor in the driver's same-round evidence. The derived sprint grid can supply corroborating membership. Duplicate identities and conflicting evidence remain unresolved, with unresolved qualifying counts reported by round.
- Event session rows show the recorded positions, status and points where applicable, availability, shared membership, H2H outcome (`a`, `b`, `tie`, or null), and exclusion reasons. An absent row is null. Race, qualifying and sprint each report A/B win counts, ties, comparable events, excluded events, retirement counts and exclusion reasons. Each driver's losses equal the other's wins. Multiple reasons can apply to one excluded event.

## Methodology and denominators

| Metric | Coverage |
| --- | --- |
| Race and sprint H2H | Both drivers need supported positive finishing positions with the pairing's constructor in the session. Finished or explicitly lapped status qualifies. If status is absent, a recorded elapsed time, gap or explicit lap deficit can support the result. DNS, withdrawals, DSQs, retirements and unsupported outcomes are excluded. Race candidates span shared rounds. Sprint candidates span only shared rounds with recorded sprint evidence. |
| Average positions | Computed over the paired comparable race finishes or qualifying positions. Qualifying classification uses positive recorded positions and excludes explicit invalid outcomes. |
| Wins, podiums and poles | Individual supported results within a session both drivers shared. A supported result contributes even when the other driver's record is excluded from H2H. `supported_positions` gives the individual denominators. |
| Qualifying timing | Latest common valid Q3, Q2, or Q1. Each event reports segment and signed A-minus-B seconds, with negative values favouring A. `timed` is independent of the classification denominator. The median uses all valid event deltas. |
| Points | Recorded race and sprint awards in scope for the shared rounds. A session with a confirmed different constructor for either driver is out of scope. Missing entries in eligible sessions make that driver's total incomplete. `eligible` counts sessions and `recorded` counts known awards per driver, including genuine zero. A sprint-free shared round adds no sprint observation. Incomplete totals and subsequent cumulative values stay null. Combined points use eligible race and sprint coverage and represent shared-event points. |

Finishing evidence supports comparisons and cannot establish official classified status. Some sprints have neither time nor status. Some qualifying identities and timing segments are unresolved or missing. Coverage reflects published snapshots and can lag live results.

## Cache and frontend

The process-local LRU uses the existing single-flight cache, with eight entries and a 15-minute TTL keyed by season and snapshot file revision. File updates select a new cache entry immediately. Runtime cache entries never write to disk.

`Teammates.jsx` provides the Driver Form tab's selectors, metric cards, horizontal H2H bars, points progression, qualifying delta chart, and shared-round table. `teammateDisplay.js` resolves selections and formats sparse observations. The teammate query subscribes only on the active tab, uses a season-only key and follows the existing freshness policy. The season remount resets the selectors. The tab stays selected across seasons. A teammate endpoint 404 stays local to that tab, and the existing URL selection remains independent.

## Verification

```powershell
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_teammates.py -v
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -v
node --test frontend/tests/*.test.js
git diff --check
git diff --exit-code -- backend/data .github backend/requirements.txt backend/requirements-fastf1.txt update-gp.ps1
```

From `frontend`, `npm run build -- --outDir <temporary-directory>` passed once. Vite reported a 694.82 kB minified entry chunk and its existing size warning.

Seven focused backend tests passed, including provider-blocked route checks for each published season. The full suites passed 96 backend tests and 30 frontend tests, including both Stage 1.8 regressions. Historical reads remain disabled by default and the planner imports with site packages disabled. Protected tracked paths and SHA-256 hashes of the two local position caches and local push script matched the baseline.

Stage 3.1 passed local verification on `stage2`.

## Stage 3.1B · Teammate comparison presentation

`TeammateComparison.jsx` places Driver A on the left, Driver B on the right, and the race, qualifying and sprint H2H scores in the centre on desktop. On mobile the portraits stay side by side, with the scores directly below. The mirrored bars show wins as a share of comparable events, with ties counted in the centre. Orange and purple identify the drivers across the hero and charts. The constructor tint is independent of those colours.

Shared-event totals are displayed below each driver’s name. Points coverage, wins, podiums, poles, averages, timed deltas, exclusions and retirement counts stay in the comparison. The points chart, qualifying chart and shared-round table retain their data and order. Stage 3.1B changes presentation and display metadata only. Race numbers use season and constructor overrides where needed. [F1 race results archive](https://www.formula1.com/en/results/2021/races), [2025 rookie numbers](https://www.formula1.com/en/latest/article/from-following-idols-to-marking-birthdays-how-the-2025-f1-rookies-chose.3TmEDn3662Pxfe7ZQufptf.html), [2026 Australian GP classification](https://www.formula1.com/en/results/2026/races/1279/australia/race-result).

### Driver asset coverage

The repo has season portraits for 130 of 139 driver–constructor appearances in the comparison data. These include the McLaren Norris and Piastri portraits, Hamilton in his Mercedes and Ferrari seasons, and Lawson and Tsunoda in their confirmed portrait suits. Most portraits are 160 × 160 PNGs. The remaining nine appearances use the neutral placeholder because the season file is missing or depicts a different constructor. The hero avoids unscoped portraits and round folders populated by the legacy copy process.

| Season | Available portraits | Missing constructor-specific imagery and recommended cutout filename |
| --- | --- | --- |
| 2021 | 21 of 21 | All published pairings have portrait coverage |
| 2022 | 20 of 22 | `2022/williams/devries.webp`, `2022/aston-martin/hulkenberg.webp` |
| 2023 | 21 of 22 | `2023/alphatauri/lawson.webp` |
| 2024 | 24 of 25 | `2024/ferrari/bearman.webp` |
| 2025 | 20 of 23 | `2025/alpine-f1-team/colapinto.webp`, `2025/rb-f1-team/lawson.webp`, `2025/rb-f1-team/tsunoda.webp` |
| 2026 | 24 of 26 | `2026/red-bull/lawson.webp`, `2026/rb-f1-team/tsunoda.webp` |

No standalone cutouts shipped with the repo or were downloaded. Place authorized waist-up or full-body cutouts under `frontend/src/assets/driver-cutouts/<season>/<constructor-slug>/<driver-slug>.webp`. Use optimized transparent WebP at roughly 600–800 px tall. The build discovers matching files automatically. The image slot keeps its dimensions during loading and falls back to a season portrait or the placeholder.

### Stage 3.1B verification

- `node --test frontend/tests/*.test.js` passed all 30 tests.
- One `npm run build -- --outDir <temporary-directory>` from `frontend` passed. The minified entry chunk was 697.91 kB and Vite retained its existing large-chunk warning.
- The read-only asset audit matched all 139 driver–constructor appearances against the new image selection rules. Diff checks passed. Browser rendering was outside scope.

## Stage 3.2 · Shared lap eligibility

Completed offline on `stage2`. The standalone `app.analytics.eligibility.evaluate_laps(laps, policy, *, conditions=None)` uses policy version 1. No existing calculation or route calls it.

### Input and policies

`LapObservation` is a sparse dictionary following the historical lap schema. Supply numeric microseconds in `lap_us` for recorded timing. Keep rows with missing times for coverage. Optional context includes `driver_id`, `session_id`, normalized `session_kind`, one-based `lap`, `sectors_us`, `start_us`, `end_us`, `start_utc`, `end_utc`, `source` and string identifiers in `quality_warnings`. Keep null measurements and explicit false flags distinct. A pit timestamp (including zero) overrides its boolean. Without a timestamp, only explicit `pit_in=False` or `pit_out=False` clears that direction.

| Policy | Rules and exclusion identifiers |
| --- | --- |
| `recorded` | Requires positive finite timing. Rejects `missing_duration`, `invalid_duration`, `inaccurate_lap`, `deleted_lap`, `generated_lap`, `reconstructed_timing` and `invalid_lap` (explicit `valid=False`). Other policies inherit these checks. |
| `timing_only` | Excludes race/sprint `opening_lap`, `pit_in_lap`, `pit_out_lap` and any reported `safety_car`, `virtual_safety_car`, `red_flag` or `yellow_flag` in the `track_status` list. Unknown evidence remains visible. Green running is unverified. |
| `representative` | Adds known session, lap, both pit directions, `accurate=True`, `deleted=False`, `generated=False`, `reconstructed=False`, full-lap `["green"]` and known `conditions` (wet or dry). Optional wet/dry selection rejects `incompatible_conditions`. Without a selection, both known groups are eligible separately. |
| `clean_stint` | Adds positive `stint`, known `compound` and nonnegative `tyre_age_laps`. Rejects `missing_stint`, `unknown_compound`, `unknown_tyre_age` and `incompatible_tyres`. Dry accepts soft, medium or hard. Wet accepts intermediate or wet. Age zero is valid. |
| `qualifying` | Requires qualifying, sprint-qualifying or sprint-shootout, explicit `timed_attempt=True`, the same four quality flags and pit clearance as representative, and no known interruption. Rejects `unsupported_session`, `unknown_timed_attempt` and `not_timed_attempt`. Provider integration deferred. |

Unknown evidence uses `unknown_session_kind`, `unknown_lap_number`, `unknown_pit_coverage`, `unknown_track_status`, `unknown_conditions`, `unknown_accurate`, `unknown_deleted`, `unknown_generated` and `unknown_reconstructed`. Required unknowns also appear as exclusions.

### Result and Stage 3.3A handoff

- The result echoes `policy`, `policy_version` and `conditions`. Join `decisions` to input rows by index for identity, source and chart evidence. Each contains `included`, `reasons` (or `eligible` for inclusion) and `uncertainties`. Counts satisfy `available = included + excluded` even with overlapping reasons. Sparse `coverage` counts green, individual interruptions, wet, dry and `pit_known` across all records. Missing count keys mean zero. `uncertainty_counts` counts rows per identifier and `quality_warnings` combines those keys with source warnings.
- `status` is `ok` with any inclusion, `insufficient_coverage` for empty input or when missing evidence alone blocks a candidate and none qualify, otherwise `no_eligible_laps`. Unsupported policy/filter combinations raise `ValueError`.
- Stage 3.3A should resolve one session and driver at a time, preserve every input row, convert observed seconds once to microseconds, and retain source limitations. Jolpica timings and separate stop laps cannot establish complete pit or flag coverage. OpenF1 duration, sector, start, pit and stint records can be partial. A missing incident, stop or weather sample establishes no clearance. Map track intervals over the entire lap and preserve unmapped periods as unknown.
- Historical reads remain off by default. Historical timing can be processed or reconstructed. Keep timing provenance independent of reconstructed positions. Leave uncertain reconstruction null and carry the source warning. Never infer tyre age from lap number or load FastF1 at runtime.
- Evaluate the requested policy before aggregation. For strict comparisons select the same wet/dry group for both drivers. Pass only included durations in seconds to `compute_pace_stats`, keep coverage and decisions alongside summaries, and return null metrics when unavailable. Require explicit selection of `timing_only` and rerun selection for policy changes. Leave existing H2H and tyre calculations intact.

### Verification

Eight illustrative offline tests in `test_lap_eligibility.py` passed, covering timing validity, provenance, policy differences, pit and interruption overlap, uncertain coverage, tyre and weather compatibility, qualifying and empty input. Full discovery passed 104 tests including all 96 previous tests, offline API contracts and Stage 1.8 regressions. Identity, planner, dataset builder and eligibility imported with `-B -S`. No frontend work or build in this stage.

## Stage 3.3A · Race pace and driver consistency

Completed offline on `stage2`. `GET /api/engineering/race-pace/{round_no}` accepts `season` (default 2025), `session=race|sprint` (default race), `policy=timing_only|recorded|representative` (default timing_only), optional representative-only `conditions=dry|wet`, and optional `driver_a` and `driver_b` together. Invalid enum values return 422. Unsupported seasons, incompatible filters and incomplete or identical selections return 400. Unknown rounds or selected drivers return 404.

### Source and coverage

- `services/race_pace.py` selects the first session with recorded timing from validated opt-in local data, exact OpenF1 session, then Jolpica for races only. Partial driver coverage stays with that source. No cross-provider backfill, sprint substitution, telemetry or runtime FastF1 loading. If every source lacks usable timing, retain available rejected rows where possible.
- OpenF1 uses session-wide driver numbers matched to normalized full names, laps and optional pit and stint observations. Jolpica maps official driver IDs to paginated race times and stop laps. A reported stop marks pit entry. Exit needs its own evidence. Missing metadata stays unknown. No new weather or race-control retrieval. Ordinary provider data can lack the affirmative evidence needed for representative pace. A session with both wet and dry evidence requires explicit selection for representative analysis.
- Bounded single-flight caches hold 12 normalized sessions and 24 analyses for 300 seconds. Sessions without recorded timing and analyses without inclusions expire after 15 seconds. Keys include season, round, session, snapshot and historical revisions. Analysis also uses session generation, policy, version and conditions. Pair selection reuses the analysis.

### Contract and methodology

- HTTP 200 returns `season`, `round`, `race`, `session`, `source`, `historical_revision`, `policy`, `policy_version`, `conditions`, `minimum_laps`, `status`, `quality`, `drivers` and nullable `comparison`. Session status is `ok`, `insufficient_sample`, `insufficient_coverage`, `no_eligible_laps` or `unavailable`. Quality includes totals, timed and ranked driver counts, coverage, uncertainty counts and warnings.
- Per driver, `driver` and `team` identify the session entry. `available` counts rows, `recorded` counts recorded-policy passes, and `included` / `excluded` reflect the requested policy. Inspect `status`, `coverage`, `uncertainty_counts` and `quality_warnings` alongside `summary` and `laps`.
- `summary` reports seconds in `median_pace_s`, `mean_pace_s`, `fastest_lap_s`, `slowest_lap_s`, `consistency_iqr_s` (linear P75 minus P25) and `std_dev_s` (population). Dispersion requires two laps. Below five included laps, show descriptive values and `insufficient_sample` with null ranks and relative pace. Lower median and lower IQR win `pace_rank` and `consistency_rank` respectively. Ties share competition rank (1, 1, 3). `relative_pace_s` subtracts the fastest ranked median from each ranked median. These independent samples can differ in weather, tyres, fuel, traffic and stint length. No adjustments or inference of intrinsic performance.
- `analytics/race_pace.compare_drivers` computes just the requested pair. `comparison.laps` contains `lap`, `a_s`, `b_s`, `delta_s` for the intersection of included lap numbers. A minus B is negative when A is faster. `matched`, `median_delta_s`, `mean_delta_s` and `insufficient_sample` use that intersection only. Zero matches give null deltas. Below five matches the result is descriptive. Equal lap numbers can occur at different clock times.

### Stage 3.3B integration

1. Query only for the active Nerd Mode workspace. Key by season, round, session, policy and conditions. Start with timing-only and label green running unverified. Show coverage and exclusion explanations, including `condition_selection_required`. Never auto-downgrade. Allow retry after 15 seconds for unavailable data.
2. Use the session driver/team for portraits and branding. Sort by the supplied ranks with unranked drivers last. Retain zero deltas and variation. Show eligible sample sizes and explain independent medians separately from paired differences.
3. Keep all driver series locally. Plot `lap_time_s` against actual `lap`, breaking lines across absent numbers and null times. Toggle excluded markers with `included` and `reasons`. Highlight only supplied `pit_in`, `pit_out`, `track_status`, `conditions`, `compound`, `stint` and `tyre_age_laps` evidence. Missing optional keys mean unknown. Source is session-wide.
4. Switch displayed drivers without a request. For interactive pairs intersect included points locally using the backend convention above, preserving microseconds. The optional driver parameters can supply a comparison with the initial response. Avoid fetching the full payload again on selection changes.

### Offline verification

Eight focused tests, all 21 API contract tests and all 112 backend tests passed, including the previous 104. Isolated imports passed. No frontend changes or build.

```powershell
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_race_pace.py -v
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_api_contracts.py -q
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -q
backend/.venv/Scripts/python.exe -B -S -c "import sys; sys.path[:0] = ['backend', 'backend/scripts']; from app.core import identity; import auto_update, build_season_dataset; from app.analytics import eligibility; assert not {'fastf1', 'fastapi', 'app.main'} & sys.modules.keys()"
git diff --check
git diff --exit-code HEAD -- backend/data .github backend/requirements.txt backend/requirements-fastf1.txt update-gp.ps1
```

## Stage 3.3B · Interactive Race Pace

Nerd Mode → Race Pace uses the existing `mode=engineering&workspace=race-pace` deep link and global season, round and race/sprint selection. The workspace loads on activation. Policy defaults to Timing Only and workspace controls stay local to the selected session.

- The timing tower uses backend median and IQR ranks, preserves ties and displays smaller samples without ranks. The leaderboard filters by team and toggles driver series, with up to two initially selected drivers. Constructor branding and the season portrait, cutout and racing-number mappings are shared with Teammates. Missing matching assets use the neutral placeholder.
- Progression plots actual lap numbers with breaks at excluded or missing timing. Hollow markers indicate exclusions. Squares mark reported pit activity or interruptions. Range inputs, the lap cursor and tooltips expose lap timing, reasons and available tyre and track evidence.
- Driver A/B selectors use cached session points. The delta chart and paired summary intersect mutually eligible lap numbers and calculate A minus B at microsecond precision. A negative delta favours A. Matching lap numbers can span different clock times, tyre conditions, fuel loads and traffic. Samples below five paired laps are descriptive.
- TanStack Query keys by season, round, session, policy and applicable conditions. Requests use cancellation and existing freshness rules (one minute for current-season timing, five minutes for past seasons and 15 seconds for results with no inclusion). Historical revisions participate in shared invalidation. Selection and chart interactions use local data. A 404 stays within Race Pace.
- Representative analysis can require explicit wet or dry selection and remains unavailable where affirmative evidence is missing. Timing Only indicates unverified green-flag running.

### Verification and readiness

`node --test frontend/tests/race-pace.test.js` passed 5 tests. `node --test frontend/tests/*.test.js` passed 35 tests, including the existing Stage 1.8 telemetry URL recovery. One `npm run build -- --outDir <temporary-directory>` from `frontend` passed on Vite 5.4.21. Entry JavaScript was 699.97 kB minified and 199.79 kB gzip. Lazy Race Pace JavaScript was 15.09 kB minified and 5.33 kB gzip. Vite retained the 500 kB chunk warning and reported that the temporary output directory was outside the project root.

Stage 3.3B passed local verification and is ready for the Stage 3.4 handoff. Verification used offline fixtures and a production build.

## Stage 3.3C · Race Pace eligibility and coverage

Race Pace defaults to Timing Only and puts the policy explanation behind an information tooltip. The representative policy reveals the dry/wet selector. The workspace shows analysed and excluded laps, usable coverage, timing source and a short status message when evidence is insufficient. Lap details remain available through chart inspection. Keep policy versions, raw uncertainty codes and extensive diagnostics in development tools. Keep gaps in timing coverage visible in plain language.

## Stage 3.4 · Interactive reliability dashboard

Casual Mode → Championship → Reliability uses the shared season selector and published race results for 2021–2026. The season overview shows finish rate, reported retirements, recorded mechanical retirements and unknown causes. Constructor, driver and power-unit leaderboards support local sorting and selection. The selected profile combines shared branding and season portraits with a linked outcome donut, race matrix, cumulative progression and expandable race records. Category and round controls expose the underlying statuses and circuit details. Substitutions appear only in rounds with a recorded entry. Missing matching driver images use the existing fallback.

### API and cache

`GET /api/casual/reliability?season=2025` returns `season`, `scope: "race"`, `source: "published_season_snapshot"`, `generated_from` (published provenance), nullable opaque `snapshot_revision`, `overall`, `constructors`, `drivers`, `power_units`, `rounds` and `warnings`. Unsupported seasons return the existing 400 response. A readable snapshot without results returns empty groups and null rates.

- Each summary has `entries`, `starts`, `finishes`, `retirements`, `mechanical_retirements`, `power_unit_failures`, `electrical_retirements`, an exclusive `outcomes` count map, `finish_rate`, `observed_mechanical_rate` and `coverage`. Group summaries add `name`. Null group names preserve unresolved identities or manufacturer mappings.
- Chronological `rounds` carry `round`, `race`, `date`, `track` and `entries` with `driver`, `constructor`, `power_unit`, the original `status` and `time` fields, normalized `outcome`, nullable `started`, nullable `retirement_cause` and `power_unit_failure`. Membership comes from the race row.
- The read-only snapshot service uses the existing single-flight LRU with eight entries, a 15-minute TTL and season/file revision keys. A file revision change invalidates reuse immediately. The lazy feature subscribes only on its active tab using `["reliability", season]` and the shared freshness rules. Selection, sorting, outcome and round filters use cached data locally. Season changes reset the analysis controls. A 404 stays within Reliability.

### Classification and denominators

| Primary outcome | Recorded evidence |
| --- | --- |
| `finished` | Finished, Lapped or a positive explicit lap deficit. |
| `mechanical` | Engine, turbo, power unit, brakes, gearbox, suspension, electrical, wheel nut, driveshaft, hydraulics, oil leak, mechanical, power loss, fuel pressure, water leak, water pressure, cooling system, water pump, fuel leak, fuel pump or differential. |
| `incident` | Accident, collision, collided, collision damage or spun off. |
| `other_retirement` | Rear wing, front wing, undertray, damage, puncture or vibrations. The label gives a cause or issue while the failure mechanism remains unresolved. |
| `unknown_retirement` | Retired, DNF or Did not finish. |
| `other_non_finish` | Illness or Did not qualify (DNQ). |
| `dns`, `withdrawal`, `disqualified`, `unknown` | Explicit DNS, withdrawal and disqualification labels have distinct outcomes. Absent or unsupported outcomes remain unknown. Explicit labels in the time field can fill a missing status. |

- **Entries and starts.** Entries count recorded race rows. Finishes and reported retirements support a start. Positive completed laps or a valid positive race time or gap can support a start for a DSQ or unknown outcome. A DSQ without supporting evidence has an uncertain start. DNS, withdrawal and DNQ indicate no start in the absence of conflicting evidence. Grid and finishing position alone provide no start or cause evidence.
- **Finish rate.** Supported finishes divided by supported starts with known outcomes, including supported starts followed by disqualification. `coverage.finish_rate_starts` gives that denominator. `known_outcomes` and `unknown_starts` can be compared against recorded entries. The dashboard labels incomplete start or outcome coverage. A zero denominator yields null.
- **Mechanical rate and cause coverage.** Recorded mechanical retirements divided by supported starts. The rate is null when no supported start has a known outcome or every reported retirement lacks a cause. The four retirement categories sum to reported retirements. Cause coverage equals `known_retirement_causes / retirements`, with null for no retirements. Unknown causes can hide additional mechanical retirements. The 2025 and 2026 snapshots provide only generic retirement labels, so their season mechanical rate is unavailable even though the recorded mechanical count is zero.
- **Power units.** Groups use the season-specific constructor mapping. Finish rates describe the results of cars using the same unit. Explicit engine, turbo and power-unit labels count toward `power_unit_failures`. Electrical is counted separately because its subsystem is unresolved. Generic power loss and chassis or other component failures remain outside the power-unit-specific tally.

Snapshot gaps, uncertain starts and missing causes remain visible. The dashboard reports supported race observations and cannot establish official classified totals or underlying mechanical failure rates. Sprint reliability remains deferred because status coverage is insufficient in some published sprint snapshots.

### Offline verification and handoff

```powershell
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_reliability.py -v
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -v
node --test frontend/tests/reliability.test.js
node --test frontend/tests/*.test.js
git diff --check
git diff --exit-code HEAD -- backend/data .github backend/requirements.txt backend/requirements-fastf1.txt update-gp.ps1
```

Six focused backend and four focused frontend tests passed. Full suites passed 118 backend and 39 frontend tests, including Stage 1.8 regressions. A single `npm run build -- --outDir <temporary-directory>` from `frontend` passed. Minified/gzip JavaScript sizes were 703.97/200.75 kB for the entry, 42.76/12.22 kB for lazy Reliability and 14.92/5.24 kB for lazy Race Pace. Vite retained its 500 kB chunk warning.

The published snapshots, position caches, workflow, requirements and updater matched Git, and the three protected untracked files matched their baseline SHA-256 hashes. Historical reads remain disabled by default. Stage 3.4 passed on `stage2` and is ready for the Stage 3.5A handoff.

## Stage 3.5A · Session Insights backend

Completed offline on `stage2`. `GET /api/engineering/session-insights/{round_no}` accepts `season=2025`, `session=race|sprint` (race by default), `policy=timing_only|recorded|representative` (timing_only by default) and representative-only `conditions=dry|wet`. Invalid enums return 422, unsupported seasons or incompatible filters 400 and unknown rounds 404. Missing measurements return 200.

- The envelope includes `season`, `round`, `race`, `session`, actual `source`, nullable `historical_revision`, `policy`, `policy_version`, `conditions`, `speed_scope`, `drivers`, `constructors`, `availability`, `coverage` and `diagnostics`. Availability flags cover `sectors`, `ideal` and each of `speeds.st/i1/i2`. Coverage gives row and inclusion totals, sector status and counts, ideal driver count, point counts, mixed/unknown conditions and short limitations. Diagnostics retain warnings, exclusions and uncertainties.
- Race Pace and Insights share normalized candidates in the 12-entry lap cache keyed by season, round, exact session, snapshot and historical revisions and provider. Each selects one source. Insights prefers validated opt-in historical measurements (disabled by default), then exact OpenF1 laps. Jolpica supplies Race Pace fallback timing only. No race substitution for sprints, source blending, telemetry, qualifying or additional weather retrieval. The 24-entry Insights cache adds generation, policy, version and conditions. Successful data including partial measurements lasts 300 seconds. Empty or failed retrievals and wholly unavailable analyses retry after 15 seconds.
- Each driver has `driver`, `team`, `available`, `included`, `fastest_recorded_s`, `sectors`, `ideal`, `speeds` and eligible `laps[{lap,sectors_s,conditions}]`. Sector arrays follow S1/S2/S3. Stage 3.2 requires a valid recorded lap duration. Timing Only also removes openings, reported pit laps and interruptions. Green running remains unverified. Representative requires affirmative evidence and explicit selection for mixed weather. Other policies can pool conditions. No downgrade.
- Each sector uses positive finite durations independently. Summaries give `best_s`, `lap`, `median_s`, `count`, `rank` and `gap_s` behind the fastest. Medians require two samples. Tied bests use the earliest lap. Competition ranks (1, 1, 3) and zero gaps apply independently to each sector and speed point. Missing values and ranks remain null.
- `ideal.ideal_s` sums all three eligible minima with `sector_laps`. This combination may never have occurred or been reproducible. Only the `complete_count` eligible laps with all three sectors contribute to both `actual_s/actual_lap` and `comparable_ideal_s/comparable_sector_laps`. `difference_s` subtracts that comparable ideal from the comparable best actual. Missing complete evidence, any negative difference or any complete lap differing from its sector sum by over 2 ms (four independent 0.5 ms rounding errors) yields null with a `limitation`. The separate fastest recorded time is descriptive.
- `speed_scope=all_recorded` uses positive finite OpenF1 `st_speed`, `i1_speed` and `i2_speed` in km/h. Recorded quality exclusions apply independently of lap duration, sectors, pace filters and weather. Each driver and constructor has `speeds` keyed by `st`, `i1`, `i2` with `max_kmh`, contributing `driver` and `lap`, `median_kmh`, `count`, descending `rank` and `gap_kmh` below the point leader. Constructors pool driver readings. Their maximum describes the highest recorded driver reading. Intermediate points have no assumed sector boundary. No intrinsic performance inference.

### Stage 3.5B frontend handoff

1. Add Sectors, Ideal Lap and Speeds tabs inside the existing Nerd Mode Race Pace workspace. Reuse session controls, driver imagery, branding, responsive and accessible interactions. Subscribe on activation with one shared cancellable query keyed by season, round, session, policy and applicable conditions. Follow Race Pace freshness, historical invalidation, 15-second unavailable retry and local 404 handling.
2. Keep driver A/B, team, point selection and chart exploration local. Show sector leaderboards with all rank-one sectors purple, comparison deltas and interactive progression by actual lap number with gaps at absent or null samples. Preserve ties, zeros, sample counts and lap references.
3. Distinguish the theoretical total from the complete-sample comparison. Use the supplied difference and limitation. Offer a point selector, driver and constructor speed leaderboards and speedometer displays in km/h labelled all recorded. Gate each metric independently. Keep concise limitations visible, methodology on demand and technical diagnostics out of the dashboard.

### Offline verification

```powershell
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_session_insights.py -q
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_api_contracts.py -q
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -q
backend/.venv/Scripts/python.exe -B -S -c "import sys; sys.path[:0] = ['backend', 'backend/scripts']; from app.core import identity; import auto_update, build_season_dataset; from app.analytics import session_insights; assert not {'fastf1', 'fastapi', 'app.main'} & sys.modules.keys(); print('Imports OK')"
git diff --check
git diff --exit-code HEAD -- backend/data .github backend/requirements.txt backend/requirements-fastf1.txt update-gp.ps1
```

Passed 8 focused tests, 21 API contracts and 126 backend tests including all 118 previous tests. Isolated imports, diffs and three protected untracked SHA-256 comparisons passed. Frontend unchanged in this stage. No frontend tests or build rerun.

## Stage 3.5B · Interactive Session Insights

Completed on `stage2`. Nerd Mode → Race Pace keeps Pace as the default view and adds Sectors, Ideal Lap and Speeds within the existing workspace and session selection. The three views share one cancellable query keyed by season, round, race/sprint, policy and applicable conditions. The query subscribes only on those views and a fresh result serves all three. Current-season results are fresh for one minute, past seasons for five minutes and wholly unavailable results for 15 seconds. Historical revisions use the shared invalidation rules. An older backend's 404 stays within these views. Driver, team, measurement and chart controls use the response locally.

- **Sectors** shows all tied fastest drivers in the sector selectors. The leaderboard uses backend ranks and gaps, with portraits, numbers, team colours, lap references and counts. Select up to two drivers for the progression chart and timing matrix. The chart retains actual lap numbers and gaps, with hover and a keyboard-operable lap slider.
- **Ideal Lap** uses the season portrait or cutout and shows the theoretical total and its contributing sectors. The complete-lap comparison uses the backend best actual, comparable ideal, lap references and difference. A withheld difference stays blank with the backend's coverage explanation. A valid zero stays visible. An optional second driver adds a side-by-side comparison.
- **Speeds** shows a speedometer with a reduced-motion mode, three point selectors and driver and constructor rankings in km/h. Constructor selection filters drivers. The rankings use all recorded readings independently of pace eligibility and conditions. Each team maximum is its highest driver reading. Intermediate points retain their recorded names.
- Coverage applies independently to sectors, ideal laps and individual speed points. Partial sector data stays visible when an ideal lap is unavailable. Representative analysis can require a dry/wet selection or lack affirmative evidence. Timing Only leaves green-flag running unverified. Sparse speeds and timing inconsistencies retain concise explanations. Season imagery has a neutral fallback.

### Verification and readiness

`node --test frontend/tests/session-insights.test.js` passed 6 tests. `node --test frontend/tests/*.test.js` passed all 45 tests. One `npm run build -- --outDir <temporary-directory>` passed from `frontend` with Vite 5.4.21.

| JavaScript chunk | Minified | Gzip |
| --- | ---: | ---: |
| Entry | 705.81 kB | 201.35 kB |
| Race Pace | 15.92 kB | 5.66 kB |
| Session Insights | 13.27 kB | 4.54 kB |
| Reliability | 42.76 kB | 12.23 kB |

Vite retained the 500 kB chunk warning. Git diff checks and protected-path comparisons passed. The three protected untracked files and backend Python files matched their pre-stage hashes. Historical reads still require explicit opt-in. Stage 3.5B is ready for the Stage 3.6 handoff based on offline verification.

## Stage 3.6 · Interactive Race Control Timeline

Completed offline on `stage2`. Nerd Mode → Positions keeps the lap charts and classification in the default Positions tab. The lazy Race Control tab follows the shared season, round and race/sprint controls. It shows session-level notification counts, a lap timeline with stacked markers, a chronological feed and a synchronized event inspector. Category, recorded car number, feed order and selection are local controls. Reset clears those controls, and changing session resets the panel for the new context. An older backend's 404 stays within Race Control.

### API and cache

`GET /api/engineering/race-control/{round_no}?season=2025&session=race` defaults to season 2025 and accepts `race|sprint`. It uses existing validation (400 for unsupported seasons, 404 for unknown rounds and 422 for invalid session values). Coverage outcomes return 200 with:

- `season`, `round`, `race`, `session`, `source` and `availability`. Availability is `available`, `empty`, `unavailable` or `retrieval_failed`. Successful OpenF1 retrievals retain `source: "openf1"` even when empty. Otherwise the source is `unavailable`.
- `events[]` with `id`, nullable UTC `timestamp`, recorded `lap`, normalized `category`, `provider_category`, `flag`, `scope`, `sector`, `driver_number`, `driver`, `team` and original `message`. Missing observations remain null.
- `summary` with `yellow_notifications` (single and double yellow), `red_notifications`, `safety_car_deployments`, `virtual_safety_car_deployments`, `penalty_notifications` and `session_status_notifications`. Counts describe distinct recorded notifications, including explicit deployment notices. Successful empty responses have zero counts. Unavailable and failed responses have null counts.
- `interruptions[]` with `kind` and `start_*`/`end_*` event IDs, timestamps and lap references. Missing end evidence leaves end fields null. The envelope includes plain-language `limitations` and internal `diagnostics`.

The existing resolver selects the exact OpenF1 Race or Sprint and the client requests `race_control` using that session key. A session-specific driver lookup is optional and supports the portrait, constructor branding and car filter. The 24-entry response cache uses season, round, session, snapshot revision and provider, with 300 seconds for successful retrievals including empty coverage and 15 seconds for unavailable or failed results. The cancellable TanStack query activates with the tab, stays fresh for 60 seconds in the current season or 300 seconds in past seasons, and uses the same 15-second unavailable recovery. There is no polling.

### Method and coverage

Structured flag, category and scope fields take precedence. Explicit deployment, withdrawal, session status and steward wording distinguish deployments from updates, investigations from penalties and interruptions from resumptions. Unfamiliar messages remain in the feed. Exact timestamped duplicates are removed, while repeated messages at different times and undated repetitions are retained. Timed observations sort by UTC, followed by untimed observations in provider order.

Track-level interruptions are paired only with a supported explicit end in chronological order. An “ending” message leaves the interval open. Ambiguous or missing times can prevent pairing, and a timeline band requires recorded laps at both ends. The lap axis ends at the last referenced lap. Missing-lap messages remain in the feed, unknown car identities remain unresolved, and the feed cannot establish complete track conditions or rule out an incident. Public release of the expanded data depends on applicable provider permissions. [OpenF1 Race Control field reference](https://openf1.org/docs/#race-control)

### Verification and Stage 3.7A handoff

Five focused backend and five focused frontend tests passed. Full offline suites passed 131 backend and 50 frontend tests, including the two Stage 1.8 regressions. Isolated identity, planner and dataset builder imports passed with site packages disabled. Historical reads remain disabled by default. Git diff, protected tracked paths and the three protected untracked file hashes passed verification. One Vite 5.4.21 production build passed, with the existing 500 kB entry-chunk warning.

| JavaScript chunk | Minified | Gzip |
| --- | ---: | ---: |
| Entry | 709.93 kB | 202.68 kB |
| Race Control | 8.21 kB | 2.84 kB |
| Race Pace | 15.92 kB | 5.66 kB |
| Session Insights | 13.27 kB | 4.53 kB |
| Reliability | 42.76 kB | 12.22 kB |

Stage 3.7A can join exact-session interruption timestamps to independently timed lap and stint windows. Carry event provenance and explicit overlap into tyre stint readouts and sample exclusions where justified, alongside compound, pit and weather evidence. Keep local flags scoped and incomplete intervals unresolved. Preserve sample denominators and unknown coverage when boundary evidence is missing. The same observations can contextualize gap changes or drive replay markers later. Sparse coverage cannot establish uninterrupted representative laps. Race Pace, H2H and Tyre Strategy eligibility are unchanged.

## Stage 3.7A · Advanced Tyre Performance backend

Completed offline on `stage2`. No frontend changes.

### API and coverage

`GET /api/engineering/tyre-strategy/{round_no}?season=2025&session=race&performance=true` adds `performance` to the existing response. Defaults remain 2025, race and no analysis. An explicit `policy=recorded|timing_only|clean_stint` also opts in. Analysis defaults to Timing Only. Optional `conditions=dry|wet` requires Clean Stint (400 otherwise). Invalid enums return 422. Race and sprint stay separate.

- Keep the outer timeline, source, historical revision when present and legacy calculations. Join `performance.drivers[].stints[]` by driver and normalized start/end, since `stint_index` can repeat. Driver pit lists are independent observations. Stints include `boundary_source`, recorded bounds, `observed_stint`, compound, `fresh`, `start_age_laps`, status, diagnostics, summary, trend, interruption IDs and laps. Derived gaps and pit-only segments retain timing but establish no tyre change. A recorded UNKNOWN stint is distinct from a gap.
- OpenF1 age at **lap start** equals `tyre_age_at_start + lap - recorded_start_lap`. Zero means fresh, positive means used and missing stays null. Historical bounds are derived. For local TyreLife, convert each supported completed-lap age of at least one to start age by subtracting one, retaining provider freshness and original legacy fields. `stint_lap` is one-based from the stint start. Missing observations leave holes on both axes.
- Stage 3.2 evaluates each row before aggregation. Recorded requires valid timing. Timing Only also removes opening laps, known pit entries/exits and reported interruptions. Unknown conditions can remain. Clean Stint requires affirmative pit clearance, quality, full green, conditions and compatible stint, compound and age evidence. Mixed wet/dry sessions require selection (`condition_selection_required`). Never relax the policy. `available = included + excluded` counts actual rows including rejected timing. `summary` follows Race Pace in seconds with median, mean, fastest, slowest, linear IQR and population SD. Dispersion requires two samples.
- `trend` uses ordinary least squares on at least five eligible distinct x values. Use increasing `tyre_age_laps` when complete, otherwise `stint_lap`. Draw from `first_fitted_s` at the lower `range` bound using signed `slope_s_per_lap` only within that range. Preserve zero, suppress null and disclose `samples`, `minimum_sample_only` and `sparse` (holes). Fuel, traffic, weather, track evolution and driving affect observed pace. The fit cannot isolate physical degradation.
- `compounds[]` groups observed stints only. It reports stint counts, drivers with eligible laps, eligible counts, pooled lap median, normalized length and eligible age ranges, and unweighted median stint slopes by axis. These descriptive samples can span different phases and conditions. Avoid compound rankings and crossover claims.

### Interruptions and caching

Only the opt-in analysis with timed windows consults Stage 3.6 for the same season, round and session. `race_control` carries source, availability and track-wide intervals. Match UTC half-open driver windows (start to recorded end or start plus duration) to SC, VSC and red intervals. An open start affects only a window containing that instant. `interruption_ids` reference start events. A stint can bracket an interruption between observations without excluding adjacent laps. Local flags, leader lap numbers and untimed messages cannot establish overlap. Missing coverage never proves green.

Retain the selected strategy provider and reuse its normalized Race Pace session, provider caches and bounded Race Control service. No Jolpica timing backfill, telemetry, polling or runtime FastF1. Local historical reads remain disabled by default. The 24-entry performance cache uses season, round, session, snapshot and local revisions, strategy and timing generations, control availability and boundary IDs, policy/version and conditions. Successful analyses last 300 seconds, no eligible pace 15 seconds. Source caches recover independently.

### Stage 3.7B handoff

1. Lazy-load the analytical view by season, round, session, policy and applicable conditions. Keep the timeline usable without the extension. Gate features independently with `availability`. Keep technical reasons, diagnostics and versions behind development tools. Show brief limitations, sample counts and methodology on demand.
2. Link clickable compound graphics, timeline, driver filters and stint selection locally. Plot eligible and excluded markers with gaps, bounded observed fits, recorded pits and interruption context. Synchronize chart, timeline, side-by-side stints and inspector by selected lap or age. Label relative progression explicitly. Never use the legacy degradation alias for these fits.
3. For the selected pair intersect included rows of the same known compound and compatible conditions. Match unique equal race laps, known ages or relative positions as separately labelled modes. For concurrent running require overlapping UTC windows and discard ambiguous matches. Equal laps or ages cannot establish concurrency. Keep unknown weather descriptive and exclude incompatible groups. Compute A minus B in seconds (negative favors A), report matched count and median paired delta, null for no pairs and descriptive only below five. No pair matrix or refetch on selection.

### Offline verification

Seven focused tests, all 21 API contracts and 138 backend tests passed including both Stage 1.8 regressions. Isolated imports, diff and protected paths passed. The two untracked position files and `push-gp-update.ps1` retained their SHA-256 hashes.

```powershell
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_tyre_performance.py -v
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_api_contracts.py -q
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -q
backend/.venv/Scripts/python.exe -B -S -c "import sys; sys.path[:0] = ['backend', 'backend/scripts']; from app.core import identity; import auto_update, build_season_dataset; assert not {'fastf1', 'fastapi', 'app.main'} & sys.modules.keys()"
git diff --check
git diff --exit-code HEAD -- backend/data .github backend/requirements.txt backend/requirements-fastf1.txt update-gp.ps1
Get-FileHash backend/data/positions_cache/2026_15_race.json,backend/data/positions_cache/2026_9_sprint.json,push-gp-update.ps1 | Select-Object -ExpandProperty Hash
```

## Stage 3.7B · Interactive Tyre Performance Lab

Completed offline on `stage2`. Nerd Mode → Tyre Strategy opens on Strategy. The lazy Performance tab adds compound sidewalls, a selectable driver timeline with recorded pit markers, a season-specific driver profile, a range-adjustable progression chart and side-by-side stint comparison.

- Performance requests the Stage 3.7A extension only while its tab is active. Timing Only is the default and Clean Stint exposes dry/wet selection. Query keys include season, round, session, policy and applicable conditions. Historical revisions invalidate mismatched sibling data. Successful results stay fresh for 60 seconds in the current season or 300 seconds in past seasons. Missing pace or an older backend response uses 15 seconds. During a policy load, the prior timeline can remain visible with the analytical values withheld.
- Local compound and driver filters link to the selected stint. Derived bounds and unknown compounds stay visible. The chart keeps numeric spacing and gaps on actual lap, lap-start tyre age and stint-relative axes. It marks excluded timing separately and links the lap picker and chart cursor to eligibility, pit and interruption details. Recorded lap-to-event associations determine which markers appear. Fit endpoints use the backend coefficient and sample range. A fit can move between axes only when every contributing observation supports the same offset. Sample size, gaps and unknown age remain visible in plain language.
- Side-by-side metrics describe each stint independently. Paired deltas use mutually eligible laps from two observed stints with the same known compound and compatible known conditions. Match by actual lap, absolute tyre age, stint-relative lap or one-to-one overlap of recorded UTC windows. The median is A minus B, negative favors A, and fewer than five pairs are descriptive. Missing or ambiguous matches leave the paired value blank.
- Coverage depends on recorded source evidence. Clean Stint stays selected when coverage is insufficient. Older backend responses still support timeline browsing. Driver, compound, stint, chart and comparison controls use cached session data.

### Verification and Stage 3.8 readiness

`node --test frontend/tests/tyre-performance.test.js` passed 7 tests. `node --test frontend/tests/*.test.js` passed all 57, including the previous 50. One `npm.cmd run build` passed with Vite 5.4.21 and the existing 500 kB chunk warning. Git diff checks and protected paths passed. The two untracked position caches and `push-gp-update.ps1` retained their SHA-256 hashes. Historical datasets remain disabled by default.

| JavaScript chunk | Minified | Gzip |
| --- | ---: | ---: |
| Entry | 711.84 kB | 203.32 kB |
| Tyre Performance | 44.23 kB | 13.15 kB |
| Race Control | 8.21 kB | 2.84 kB |
| Race Pace | 15.92 kB | 5.66 kB |
| Session Insights | 13.27 kB | 4.54 kB |
| Reliability | 42.76 kB | 12.22 kB |

Stage 3.8 is ready for scoping. The Performance timeline exposes pit entry and exit markers where supported by the existing session data.

## Stage 3.8 · Interactive Pit Stop Performance

Passed offline on `stage2`. Nerd Mode → Tyre Strategy opens on Strategy and retains Performance. The lazy Pit Stops tab adds a featured stopwatch, a sortable session leaderboard, a driver or constructor stop distribution, a chronological timeline on recorded laps, and a linked inspector. Filters, metric changes and stop comparisons run locally. The inspector includes an expandable stop table and a breakdown when both measurements support it. Existing portraits, constructor imagery and colours provide session identity.

### API and timing

`GET /api/engineering/pit-stops/{round_no}?season=2025&session=race` defaults to 2025 and race, with `sprint` supported independently. The response includes `season`, `round`, `race`, `session`, `source`, `stops`, `drivers`, `constructors`, independent `availability.stationary` and `availability.lane`, `recorded_stop_count`, `consistency_min_samples`, `limitations` and internal `diagnostics`. An unavailable session returns an empty 200 with coverage information. The route follows existing validation for unsupported seasons, rounds and session parameters.

- Stops include session driver and constructor, number, recorded lap, provider sequence when present, timestamp and its kind, per-measurement seconds and source precision, fastest-stop rank and difference, and compatible remaining lane time. Missing or invalid timing stays null. Repeated observations with matching time or sequence and measurements are deduplicated. Distinct visits on the same lap remain selectable. References with no known lap remain available in the stop picker and table.
- OpenF1 reports stationary time separately from elapsed pit-lane time. Its deprecated `pit_duration` is a lane alias. The UTC observation timestamp supports context matching. The remaining lane time is lane minus stationary only when both are compatible and the result is nonnegative. [OpenF1 Pit documentation](https://openf1.org/docs/#pit)
- Jolpica supplies race-only references, stop sequence, recorded clock time and elapsed pit-lane duration, which can include a red-flag period. A session uses one provider's observations. Missing sprint observations return sprint unavailability. [Jolpica Pitstops documentation](https://github.com/jolpica/jolpica-f1/blob/main/docs/endpoints/pitstops.md)
- Driver and constructor summaries pool valid stops separately by measurement. They include fastest, median, mean, slowest, linear IQR, population SD, timed and recorded counts, and coverage. Consistency ranks use lower IQR and require three valid observations. Fastest and median ranks require one. Ties share rank and consume their places. Slow stops remain in the distribution. Stop differences compare the same measurement and provider, including exact zero.
- Optional tyre context uses cached exact-session OpenF1 stints that bracket a single visit on consecutive laps. Optional interruptions use the recorded UTC observation inside a bounded, track-wide Race Control interval. Missing context stays unknown. Pit visits alone establish neither tyre changes nor race-time loss.

### Requests and verification

The tab activates one TanStack query keyed by season, round and session. An older server's 404 is local to Pit Stops. Session requests reuse normalized pit observations with Strategy and Race Pace, including the timing used by Tyre Performance. The bounded server stores key on the exact session or external race and applicable snapshot revision. Successful results use 300 seconds, with 15-second recovery for unavailable or partial results. Client freshness is 60 seconds in the current season or 300 seconds in past seasons, and 15 seconds for unavailable or partial data. Context comes from existing caches when present.

Six focused backend tests and five focused frontend tests passed. The full suites passed 144 backend and 62 frontend tests, including both Stage 1.8 regressions. Standard-library-only identity, planner and dataset-builder imports passed. Git diff and protected-path checks passed. Published snapshots, tracked position caches, workflows, both requirements files and the manual updater matched Git. The two untracked position caches and `push-gp-update.ps1` matched their baseline hashes. Historical integration stays disabled by default.

One Vite 5.4.21 production build passed with the existing 500 kB entry warning.

| JavaScript chunk | Minified | Gzip |
| --- | ---: | ---: |
| Entry | 712.66 kB | 203.54 kB |
| Pit Stops | 15.33 kB | 5.08 kB |
| Scatter (shared by Pit Stops and Tyre Performance) | 11.76 kB | 3.72 kB |
| Tyre Performance | 32.62 kB | 11.13 kB |
| Race Control | 8.21 kB | 2.84 kB |
| Race Pace | 15.92 kB | 5.66 kB |
| Session Insights | 13.27 kB | 4.54 kB |
| Reliability | 42.76 kB | 12.23 kB |

Live coverage and visual rendering were outside this offline verification. Release of expanded provider data remains subject to applicable permissions. Stage 3.9 can use the tested session and provenance boundaries for measured race gaps. Gap calculations still require comparable on-track timing evidence.

### Stage 3.8A · Qatar timing investigation

Two approved OpenF1 GET requests resolved the 2026 Qatar Grand Prix race (round 22, session key 11428) and confirmed Liam Lawson's car 30 visit on lap 16. OpenF1 returned 2.2 s stationary and 28.244 s lane time, with the same lane value in its legacy field. The official DHL tyre change took 1.91 s, and Formula 1's pit-stop summary lists the same 28.244 s lane time. The existing normalization preserves OpenF1's values. The 0.29 s discrepancy is between the two published timings. [Official DHL result](https://www.formula1.com/en/video/dhl-fastest-pit-stop-award-2026-qatar-grand-prix.1883277872894383918) · [Official pit-stop summary](https://www.formula1.com/en/results/2026/races/1301/qatar/pit-stop-summary)

### Stage 3.8B · Timing source clarification

The Pit Stops timing hint explains that provider-recorded stationary times can differ from official DHL tyre-change times. The source line links to Formula 1's official season results for 2021–2026 and to DHL's award archive for other seasons. A separately attributed official-results feature is deferred until an appropriate data source and confirmed usage permissions are available. The analytical leaderboard continues to use its existing provider observations. [Formula 1 data-use guidelines](https://www.formula1.com/en/information/guidelines.4EOKE9RRqevL4niTK9kWyt)


## Stage 3.9 · Measured Race Gaps and Close Running

Passed offline on `stage2`. Nerd Mode → Positions opens on Positions, retains Race Control and lazy-loads Race Gaps only when active. The shared session controls, position recovery and URL restoration remain intact. The new view uses a UTC chart, selectable team-coloured traces, an asynchronous timing tower with portraits, constructor branding and sample ages, a linked inspector and close-running marks. Click or drag to seek, step through the selected driver's observations or qualifying samples, and focus on one, five or fifteen minutes around the cursor. Driver, measurement, threshold and time controls are local. Older-server 404s stay in the tab.

### Contract and evidence

`GET /api/engineering/race-gaps/{round_no}?season=2025&session=race` defaults to 2025 and race. Existing validation returns 400 for unsupported seasons, 404 for unknown rounds and 422 for invalid session values. Coverage responses return 200. `availability` is `available`, `empty` (successful empty intervals), `unsupported` (sprint, no interval lookup), `unavailable` (no usable coverage) or `retrieval_failed` (transient failure). `source` is `openf1` for available and empty results, otherwise `unavailable`.

- The envelope includes `season`, `round`, `race`, `session`, nullable `session_key`, `fresh_us`, `coverage` (count, first_us, last_us), `drivers`, `interruptions`, `pits`, `limitations` and internal `diagnostics`.
- Each driver carries number, nullable canonical driver and team, count, valid_intervals, close, gap_change and ordered samples. Each sample is `[UTC epoch microseconds, gap_to_leader, interval, position, ahead_number, leader_number]`. Times retain provider precision. Numeric measurements represent seconds including zero, strings such as `+1 LAP` retain lap counts, and missing, negative, malformed and non-finite measurements become null. Undated or unidentified car numbers are excluded. Equal normalized timestamp, car and measurement pairs collapse once. Different timestamps remain distinct.
- [OpenF1 intervals](https://openf1.org/docs/#intervals) documents race observations roughly every four seconds. The existing exact Race matcher supplies a unique key. One session-wide intervals request and optional position and drivers lookups use the shared provider client, revision caches and 22-second request scope. No lap sums, final classification, reconstructed position caches, sprint substitutions or historical datasets supply gaps. Historical integration stays disabled by default.

### Reading the measurements

At each observation use only the latest position per car at or before that UTC instant within eight seconds (two nominal update cycles, a conservative display rule rather than guaranteed validity). Tied conflicting updates and duplicate ranks remain unresolved. Unique P1 supports leader identity independently of null measurements. A unique sampled rank and preceding rank support classification order only. Physical adjacency, overtakes and equal lap progression cannot be inferred. The tower shows each car's latest sample at or before the cursor for up to eight seconds, with position as of that sample. Explicit nulls replace prior values. Lines break across nulls, lap counts and longer holes. The lap deficit strip marks recorded lap values separately.

Gap change is last minus first recorded gap in matching units at distinct times, relative to the respective leaders even when their identities change. Incompatible or absent endpoints yield null. Close running counts all original numeric intervals at or below 0.5, 1.0 or 2.0 seconds. The denominator is all numeric intervals for that driver in the session, including zero and possible pit or interruption samples. Zero denominator gives null percentage. These observation shares establish neither time spent close nor uninterrupted racing, battles or DRS eligibility. Duration estimates remain deferred.

Cached Race Control bands use `[start_us, end_us, kind]` with both bounds recorded and an exclusive end. Cached OpenF1 pit markers use `[timestamp_us, car_number]`. Context is read on response assembly without provider requests. It cannot establish causation, pit-lane occupancy or green conditions from silence.

### Bounds and verification

The response retains all normalized samples without downsampling. Above 80,000 matching input rows the service withholds the series and records the limit internally. The bounded stores retain four responses and one raw interval session in memory. Keys include snapshot revision and session identity. Successful responses including empty use 300 seconds, unavailable and failed or partially failed retrievals use 15 seconds. Client freshness is 60 seconds for current seasons and 300 for past seasons, with 15-second unavailable recovery and five-minute inactive retention. No polling or published archive.

Seven focused backend and five focused frontend tests passed. Full offline suites passed 151 backend and 67 frontend tests including Stage 1.8 position recovery and telemetry URL restoration. Standard-library-only identity, planner and builder imports passed. Git diff checks, published data, position caches, both requirements files, workflow and manual updater checks passed. The two untracked position files and local push script retained their baseline SHA-256 hashes.

One Vite 5.4.21 production build passed in a temporary directory with the existing 500 kB entry warning. Sizes in kB are minified / gzip.

| Bundle | JavaScript | CSS |
| --- | ---: | ---: |
| Entry | 713.44 / 203.73 | 41.04 / 9.13 |
| Race Gaps | 10.95 / 4.37 | 3.75 / 1.45 |
| Race Control | 8.21 / 2.84 | 5.30 / 1.72 |
| Race Pace | 15.92 / 5.66 | 4.07 / 1.40 |
| Session Insights | 13.27 / 4.54 | 3.24 / 1.17 |
| Pit Stops | 15.71 / 5.28 | 5.53 / 1.90 |
| Tyre Performance | 32.62 / 11.12 | 4.83 / 1.70 |
| Reliability | 42.76 / 12.23 | 6.30 / 1.88 |
| Scatter | 11.76 / 3.72 | — |

Ready for Stage 3.10 final review on offline evidence. No live provider or visual checks were performed. Stage 5 could reuse UTC samples, freshness handling and recorded event boundaries for synchronized replay if coverage and rights permit. Public release remains subject to applicable data-use permissions.

## Stage 3.10 · Independent final review

**CONDITIONAL PASS.** No P0 or P1 findings. The review confirmed two P2 findings: unresolved pit-stop identities entered driver rankings and could remain cached for five minutes, and Race Gaps retained raw intervals after normalization and cached oversized responses before enforcing its row guard. The P3 cursor-search optimization was deferred. Offline verification passed 151 backend and 67 frontend tests. The Vite build passed with entry JavaScript at 713.44 kB minified and 203.73 kB gzip. Public release remains subject to targeted live validation, provider redistribution permissions and driver image licensing.

The Stage 2 completion checkpoint is `0d44032449d2f361cde85f636a9e910b03e561f8`. The recorded Stage 2.7 baseline is 89 backend tests, 26 frontend tests and entry JavaScript at 683.81 kB minified and 194.53 kB gzip.

Stage 3.10 established these explicit SHA-256 baselines. The original hashes are unavailable, so historical equality could not be verified.

| Protected untracked file | Stage 3.10 SHA-256 |
| --- | --- |
| `backend/data/positions_cache/2026_15_race.json` | `7DF4963C9295F680CD6220F16005E467797A2092C18951CDBA4C175F6C816994` |
| `backend/data/positions_cache/2026_9_sprint.json` | `879F7857AD0C91237C0D9AFB5F2D39D9F62FDA9F0EF238748CD5DA01E9900B21` |
| `push-gp-update.ps1` | `292552C66A5A7DFCEBD49C8946ED396B43455547E28C20DA8AC17AE07B0D911F` |

## Stage 3.11 · Targeted hardening

- Pit Stops keeps independently measured stop durations, source, recorded car number and individual-stop ranks when identity is incomplete. Unresolved drivers and unsupported constructors are excluded from their respective rankings. The existing completeness flag gives affected results 15-second recovery freshness, and the affected upstream identity entry expires within the same window. Qatar 2026 Lawson remains 2.2 s OpenF1 stationary, 1.91 s official DHL tyre change and 28.244 s pit lane. Official results integration remains deferred.
- Race Gaps removes dedicated raw interval caching. Session filtering stops at the first matching row beyond 80,000, before optional lookups or normalization. Oversized coverage is unavailable in full. The four-entry normalized cache and request deadlines are preserved. HTTP body retrieval and JSON decoding still allocate the full provider payload. Accepted rows remain in memory while normalization runs, and cached normalized observations and response serialization still consume memory. The row limit does not define a byte ceiling.

**PASS.** Focused suites passed 15 tests, the full backend suite passed 153, and all 21 offline API contracts passed. Git whitespace and protected tracked-path checks passed. All three local hashes matched the explicit Stage 3.10 baselines. Historical integration remains disabled by default. No frontend files changed in Stage 3.11, so the 67 frontend tests and production build from Stage 3.10 remain the frontend verification. The checkpoint scope remains 80 intended files, with 20 tracked modifications and 60 new files. Ready for Stage 4 development.
