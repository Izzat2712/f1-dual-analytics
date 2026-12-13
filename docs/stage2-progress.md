# F1 Dual Analytics · Stage 2 progress

## Approved architecture

- Keep Jolpica as the primary classification and standings source. Preserve the published 2021–2026 season snapshots and keep existing OpenF1 and Jolpica fallbacks available.
- Make FastF1 an optional batch dependency. Validate datasets before exposing them through the existing engineering services. Ordinary API requests and the automation planner must work without FastF1.
- Pilot separate per-session compact JSON or gzip JSON, versioned manifests and individually readable selected traces. Keep raw full-session telemetry and FastF1 caches out of Git. Choose production storage and publication only after the pilot.
- Preserve observation provenance. Keep missing numeric values null, missing compounds unknown, and reconstructed positions distinguishable from reported positions.
- Follow the [Stage 1 permanent constraints](stage1-progress.md#permanent-development-constraints). Preserve the frontend and API contracts, existing updater and Actions workflow, planner import isolation, published datasets and local work. Work on `stage2` and implement only the authorized stage.

## Checklist

- [x] 2.0 — Targeted architecture assessment and approved plan.
- [x] 2.1 — Standard-library session and driver identity with offline tests.
- [x] 2.2 — Optional FastF1 batch adapter and normalized observations, verified offline.
- [x] 2.3 — Local storage, validation, content hashes and atomic manifests passed offline. Historical pilot blocked by data-use rights.
- [x] 2.4 — Opt-in reads through existing services and cache boundaries, verified offline only.
- [x] 2.5 — Frontend compatibility for historical analytics, verified offline.
- [ ] 2.6 — Deferred pending data-use permission and successful historical pilot verification.
- [ ] 2.7 — Final regression and production build review.

## Stage 2.1 interfaces

| Interface in `app.core.identity` | Use |
| --- | --- |
| `MeetingIdentity`, `SessionIdentity` | Season and local round, canonical IDs such as `2022-r04` and `2022-r04-sprint`, and event-local dates. |
| `CircuitIdentity`, `ProviderRef` | Existing circuit ID, optional validated layout ID and opaque provider references scoped to the entity holding them. |
| `normalize_session_kind(season, label)` | Maps provider labels or abbreviations to race, sprint, qualifying, sprint-qualifying, sprint-shootout or FP1–FP3. Unknown labels return `None`. |
| `ProviderSession`, `match_provider_session(session, candidates, *, provider, expected_provider_round=None)` | Validate provider evidence and return a unique candidate or `None`. |
| `DriverIdentity`, `SessionEntry`, `ConstructorEntry` | Use a stable Jolpica driver ID where available. Keep provider IDs, car numbers and abbreviations on the session entry. Constructor membership is specific to that session. |
| `resolve_session_entry(session, entries, ...)` | Resolve from a stable ID, a known provider reference, a normalized display name, a car number, an abbreviation or a combination. Returns one matching entry or `None`. |

- Pass normalized session kinds and use event-local dates. The 2021–2022 Sprint Qualifying alias means the sprint race. Sprint Shootout and later Sprint Qualifying remain their own kinds.
- Match the same season and kind, with a matching race date or a known exact session date plus a validated circuit reference or matching locality. Supplied contradictory dates and locations reject the candidate. When only the race date is known locally, the candidate's non-race date, if supplied, must fall within the preceding three days or on race day. Provider adapters should normalize equivalent locality labels. A country alone is too broad.
- Local round numbers define IDs. Jolpica uses the existing external round mapping. For a different provider that supplies a round, pass its expected round explicitly. Cancelled local rounds and multiple matching candidates stay unresolved.
- Resolve only against the supplied session roster. Use the existing explicit alias and accent/case/whitespace normalization helpers, followed by exact comparison. Unknown provider references require a validated mapping before they can be used for lookup. Keep display names verbatim.
- Circuit layout IDs require explicit validation and may be absent. The current repository has no historical layout registry. The new interfaces have no callers in the current API or planner.

## Stage 2.2 batch interface

- Use a dedicated Python 3.11 environment with `python -m pip install -r backend/requirements-fastf1.txt`. [PyPI metadata](https://pypi.org/project/fastf1/3.10.0/) and an isolated Python 3.11.4 install confirmed FastF1 3.10.0, NumPy 2.1.3 and pandas 2.2.3. Recheck parser assumptions before changing versions. Runtime requirements and provider selection are unchanged.
- `app.providers.fastf1_batch.expected_session(season, round_no, label)` reads the local snapshot. `ingest_session(season, round_no, label, datasets, cache_dir, *, selections=(), provider_round=None)` validates one exact schedule slot and loaded meeting, then resolves observations against session results. FastF1 rounds default to the local number independently of Jolpica. Supply a known override with `--provider-round`. Only pilot circuit IDs and the Singapore locality alias are mapped. Missing driver IDs use session-scoped FastF1 numbers.
- Status streams require lap loading, deletion flags require messages, and telemetry loading also fetches position data internally. FastF1 handles caching and rate limits.

### Schema 1 and provenance

- The envelope includes provider/version, canonical session, keyed datasets, coverage counts, warnings and provenance. Session and entries always accompany observations. Absolute times are ISO UTC, event dates are local and relative times and durations are integer microseconds. Missing and non-finite values become null. Weather keys specify Celsius, percent, mbar, m/s and degrees.
- FastF1 can reconstruct durations from sectors and positions from timing order. Treat lap times as processed. Withhold durations unless accurate, explicitly non-generated and complete with three sectors. Generated laps may have assumed end times and copied tyres. Exclude them from stint bounds and traces. Stint limits are first and last observed laps, not confirmed tyre changes. Pit crossings are independent. Tyre age is derived in laps and unavailable compounds remain UNKNOWN.
- Experimental traces use unmerged car samples in the selected half-open lap window. FastF1 requires speed, throttle, RPM, gear and brake channels for native rows. Outer-join padding lacks the car source marker and is skipped. Preserve native zeros and Boolean brake application. Throttle outside 0–100% is unavailable. UTC samples are rounded to milliseconds by FastF1. Session and lap elapsed times are derived.
- DRS alone defaults to zero when absent. Keep nonzero raw codes before 2026, mark zero uncertain and leave DRS unsupported from 2026. No active aero interpretation. Weather zero/false can also be parser defaults and are withheld. No spatial export, full traces, interpolation, distance alignment or replay.

## Stage 2.3 local storage

- In `app.providers.session_store`, use `expected = expected_session(season, round_no, label)` from the batch adapter. `validate_batch(expected, batch)` describes incoming coverage without writes. `activate(root, expected, batch)` returns the active manifest and a changed flag. One local writer per session.
- `read_manifest(root, expected, revision=None)` and `read_dataset(root, expected, name, revision=None)` use the active revision by default. Pass `driver_id="...", lap=1` for one telemetry trace. Missing datasets return `None`. Reads check identity, manifest hash, relative paths and the requested artifact hash. An old revision remains readable by hash.
- Each `<root>/<season>/<round:02>/<kind>/manifest.json` contains session metadata inline. Its immutable copy under `revisions/<sha256>/` accompanies separate JSON files for entries, stints and status streams, gzip JSON for laps, weather and race control, and `telemetry/<hashed-driver-id>/<lap>.json.gz`. Hashing the driver ID avoids invalid Windows filenames.
- Manifest v1 identifies schema, provider/version, provenance, warnings and dataset availability (available, partial, unavailable or failed). Descriptors carry paths relative to the revision, SHA-256 of canonical uncompressed JSON, counts, missing fields and applicable driver, lap, sector and trace coverage. Unrequested datasets have no descriptor until first ingested.
- Validation checks roster, unique laps, timings, generated flags, reconstructed positions, stint bounds, native channel provenance and finite JSON. Partial sectors can survive a withheld lap time. Empty or failed refreshes retain usable datasets and traces. The CLI reports incoming and active states separately.
- The revision hashes the canonical manifest before adding its revision field. Compression metadata, paths on the host and ingestion timestamps are excluded. Identical content leaves the active file untouched. Complete snapshots trade some duplication for simple reads. Staged artifacts are read back before promotion and the active manifest is replaced atomically. After interruption rerun the same command to reuse a complete revision or stage it afresh.

## Stage 2.4 read-only integration

- Disabled by default. For a local fixture store, set `HISTORICAL_DATASETS_ENABLED=1` and `HISTORICAL_DATASET_ROOT` to its dedicated directory outside the repository. The switch also accepts `true` or `yes`. Both settings are required. Leave production disabled pending frontend compatibility, permission and pilot verification.
- `app.services.historical.open_session(season, round_no, kind)` uses the snapshot-backed `expected_session` and `session_store.read_manifest`. A hit returns a `HistoricalSession` with `source` and `revision`. Its `observations(rows, include_stints=False)` reads entries and laps, optionally stints, via `read_dataset(..., revision=...)`. It validates the selected subset with `validate_batch` and matches display names with `resolve_session_entry`. Only explicitly non-generated laps reach analytics. No runtime FastF1 import, ingestion or artifact writes.
- Each enabled operation checks the active manifest before bounded cache lookup. A first activation or revision change selects a new key, including after an unavailable result. An activation during a read leaves related artifacts pinned to the original revision. Cache hits reuse validated results until expiry or revision change. The positions key keeps the six fields expected by warmup. Existing negative TTLs and provider caches remain in use.
- Missing, mismatched, corrupt or insufficient inputs fall back per analysis. Reads check only required artifacts. Schema 1 storage currently accepts only the pinned FastF1 export format. Services take `source` from the validated manifest and add `historical_revision` on local hits. Routes and unavailable envelopes are unchanged. Jolpica remains primary for classification and standings.

| Analysis | Selection and response |
| --- | --- |
| Positions | Valid published cache first, then matched positive lap positions, then existing provider logic. Stage 1.8 requires a named driver observation beyond grid lap zero. Sparse rows stay sparse. No spatial coordinates, forward fill or publication of local results. `quality.positions_method` is `reconstructed` and `quality.position_source` carries the provenance text. |
| H2H | Require a common timed lap for both selected drivers in one session. Use validated microseconds converted to seconds, retaining partial sectors and null lap durations outside pace calculations. `notes` carries timing provenance. `sectors_available` checks sector times for both drivers. Speed, throttle and brake stay null for historical timing. Otherwise use OpenF1, then race-only Jolpica or the existing sprint unavailable response. |
| Tyres | Require a matched driver with a timed lap inside a stint and bounds within observed coverage. Use observed lap extents, which can be partial. Keep `compound_source`, UNKNOWN gaps, `boundary_source=derived`, `fresh`, `first_age_laps`, `last_age_laps` and driver `pit_in_laps` / `pit_out_laps`. Crossings do not prove changes. The legacy degradation field aliases observed pace trend, which includes traffic and fuel effects. Otherwise use OpenF1 or the existing unavailable response. |
| Telemetry | Catalog and trace paths remain unchanged. Before adding local reads, verify real sample provenance, timestamps, channel semantics and coverage in a permitted pilot. Then bind catalog and selected driver/lap trace to the same exact session and revision, preserving OpenF1 fallback and URL restoration. |

## Stage 2.5 frontend compatibility

- Shared source labels use the response provider, with canonical spellings for Jolpica, OpenF1 and FastF1. Unfamiliar identifiers appear as supplied. Missing identifiers get an unspecified label. A historical revision identifies the local dataset version independently of its provider.
- Positions show reported or reconstructed provenance from quality metadata and flag carried-forward laps when supplied. H2H displays provider and timing notes, distinguishes session sector coverage from car metrics for the selected comparison, and preserves missing values as gaps or dashes. Tyre Strategy shows compound provenance, derived bounds, tyre age, freshness and pit entry and exit laps when supplied. Observed pace trend retains its existing meaning.
- Successful positions, tyres and H2H queries for past seasons, including fallbacks, are fresh for five minutes. Once stale, they can refetch when reopened, re-enabled or on another existing refetch trigger. A newly observed revision marks cached successful analytics for the same season, round and session stale when their revision differs. Each will revalidate on its next activation. Unavailable and insufficient responses retain the 15-second freshness window. Time passing alone does not issue a request. A continuously open workspace can keep its current result until the next refetch trigger.
- Existing OpenF1 telemetry attribution, query validation and pending URL lap recovery passed the offline regressions.

Run from the repository root.

```powershell
node --test frontend/tests/historical-attribution.test.js frontend/tests/queries.test.js
node --test frontend/tests/*.test.js
npm --prefix frontend run build
git diff --check
```

The focused run passed 14 tests. The full frontend suite passed 26 tests, including the original 20 and both Stage 1.8 regressions. The Vite production build and protected-path checks passed. The frontend changes are ready for Stage 2.7 final regression and build review. Historical reads remain disabled by default. Live coverage, telemetry provenance and public release remain gated on data-use permission and pilot verification.

## Historical pilot — blocked

The [Formula 1 guidelines](https://www.formula1.com/en/information/guidelines.4EOKE9RRqevL4niTK9kWyt) restrict substantial timing-data reproduction and require express licensing for data mining and AI use. The [legal notices](https://www.formula1.com/en/information/legal-notices.7egvZU48hzrypubGBNcQKt) also restrict extraction. Permission for this workflow was not established. No live requests, telemetry samples or pilot artifacts were made. Bahrain 2021 R1 Race, Emilia Romagna 2022 R4 Sprint and Singapore 2023 R15 Race remain unverified. Coverage, sizes, runtime, memory and cache reuse are unmeasured.

### PowerShell from the repository root, only after rights and access are confirmed

```powershell
$py = "$env:TEMP/f1-dual-stage22-venv/Scripts/python.exe"
$paths = @('--cache-dir', "$env:LOCALAPPDATA/f1-dual/fastf1-cache", '--output-dir', "$env:LOCALAPPDATA/f1-dual/session-data")
$timing = @('--datasets', 'laps', 'stints', 'track_status', 'session_status', 'weather', 'race_control_messages')
& $py backend/scripts/ingest_session.py --season 2021 --round 1 --session race @timing @paths --activate-local
& $py backend/scripts/ingest_session.py --season 2022 --round 4 --session sprint @timing @paths --activate-local
& $py backend/scripts/ingest_session.py --season 2023 --round 15 --session race @timing @paths --activate-local
```

Use `--validate-only` instead of `--activate-local` to prevent activation. It still accesses the provider and cache. Omitting both flags creates a standalone JSON export in a new file. Keep cache and output directories separate and outside the repository. Only after timing succeeds, use Bahrain with `--datasets telemetry --select CAR:LAP` for confirmed accurate laps, repeating the selection for at most two drivers and three laps each.

## Verification

Run from the repository root:

```powershell
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_session_identity.py
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_fastf1_batch.py
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_session_store.py
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_historical_integration.py
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests -p test_api_contracts.py
backend/.venv/Scripts/python.exe -B -m unittest discover -s backend/tests
backend/.venv/Scripts/python.exe -B -c "import sys, importlib.util; sys.path.insert(0, 'backend'); assert importlib.util.find_spec('fastf1') is None; from app.main import app; assert 'fastf1' not in sys.modules"
backend/.venv/Scripts/python.exe -B -S -c "import sys; sys.path[:0] = ['backend', 'backend/scripts']; from app.core import identity; import auto_update, build_season_dataset; assert not {'fastf1', 'fastapi', 'app.main'} & sys.modules.keys()"
node --test frontend/tests/*.test.js
```

Stage 2.3 passed 80 backend tests (70 existing including 9 adapter tests, plus 10 storage tests). The import isolation check passed. The isolated environment also passed the storage tests, `& $py -m pip check` and `& $py -B -c "import fastf1, numpy, pandas"`. Offline read-back covered gzip, individual traces, integrity failures, recovery and no-op activation. Stage 2.1 passed 20 frontend tests. Frontend files remain unchanged.

Stage 2.4 passed 9 focused integration tests, 21 offline API contract tests and 89 total backend tests including the original 80. The standard-library isolation check and API import without FastF1 passed. Temporary synthetic fixtures exercised startup, requests, sprint isolation, corrupt artifacts, activation between reads and cache recovery. Production requirements exclude FastF1. Frontend tests and build were skipped because frontend files and dependencies were unchanged.

## Open decisions

- Live ingestion remains blocked and historical coverage remains unverified. Stage 2.6 automation is deferred until access, applicable data-use rights and pilot verification are established.
- Confirm redistribution rights before public release. The FastF1 software licence does not grant rights to republish the underlying timing data.
- Defer production storage, publication and automation, full-session telemetry archives, layout mapping and geometry, MultiViewer integration, replay, distance alignment and clean-lap analysis.
