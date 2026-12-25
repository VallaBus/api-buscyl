# Static journey reuse and origin budget

## Static policy

`LINE_STATIC_MODE=exact` remains the exact control. The existing `incremental`
mode retains its rolling list checks and same-date reuse. Cross-date reuse is
opt-in through `LINE_CROSS_DATE_REUSE_ENABLED=true` and applies only to
`incremental`. Template mode remains separate.

Cross-date reuse requires two independently observed service dates with
matching official journey identity, variant, template, UTC duration, local
clock interpretation and topology. The topology fingerprint includes variant
metadata, route-stop metadata, stop metadata and geometry. Missing or
unrecognized route-stop metadata disables reuse for the affected variant.
The official target trip list must have been checked during the pass or be
explicitly admissible by physical receipt age.
A cached list is admissible only when its physical receipt age is within
`LINE_CROSS_DATE_LIST_CACHE_MAX_AGE_SECONDS`, which defaults to zero.
`cache:fresh` describes TTL membership and never renews the receipt.

`LINE_CROSS_DATE_MAX_AGE_SECONDS` defaults to 604800. Exact observations
retain their original receipt times. Derived arrivals never train the index
or enter the same-date exact seed. The manifest contains the source identity,
source dates, receipt times, scheduled audit day, derived references and
metrics. Cross-date admission is restricted to the next
`LINE_CROSS_DATE_MAX_LEAD_DAYS` days after the service start (default 2).
This limits the cost of checking distant lists on the following pass.
Service-day boundaries, ambiguous local times and offset transitions
fall back to exact retrieval. A due audit requires a new physical receipt
within the pass. A cached response from before the pass cannot satisfy it.
If new evidence is unavailable, the generation fails.

A disagreement quarantines the identity and topology fingerprint in the
line's durable quarantine file. Previously derived rows for that key are
retrieved exactly before validation and publication. Failed repairs retain
the prior generation. Quarantine survives a failed generation and restart.
Reset it only through an explicit operator review with the service stopped,
preserving the evidence and recording the reason. A changed fingerprint
creates a separate key.

Rolling list checks can detect a distant timetable change only at the next
scheduled list refresh. Exact audits cover observed keys and provide no
contractual guarantee of future immutability. Full validation remains required
before switching the aggregate.

## Origin budget

Review these four variables before permitting origin traffic. Finite conservative defaults apply when omitted.

- `ORIGIN_DAILY_MAX_REQUESTS`
- `ORIGIN_STATIC_DAILY_MAX_REQUESTS`
- `ORIGIN_REALTIME_DAILY_MAX_REQUESTS`
- `ORIGIN_MIN_INTERVAL_MS`

Conservative defaults are 5,000 combined, 3,000 static and 2,000 realtime requests per Madrid day (not a provider quota), one request per second and concurrency 1. Explicit zero restricts the corresponding budget; omitted or empty variables use defaults. The static class includes timetable requests. Realtime includes
positions, estimations and incidents. Classification uses the endpoint.
Static traffic cannot consume the unused realtime allocation. The combined
cap and both class caps apply. Cache hits and coalesced requests consume no
additional reservation. Failed transport attempts do consume one.

`ORIGIN_MAX_CONCURRENT` defaults to 1 and is bounded at 16.
`ORIGIN_FAILURE_THRESHOLD` defaults to 3 and
`ORIGIN_FAILURE_BACKOFF_MS` defaults to 30000. These are circuit settings,
not production daily quotas. The ledger lives in `LINE_DATA_DIR` on a
persistent POSIX volume supporting flock, atomic rename and fsync. A kernel
lock permits one origin authority for that volume. Additional authorities,
a corrupt ledger or unavailable storage fail closed. Keep the ledger across
restarts. The Python lock helper is released by EOF on process exit.

Reservations are persisted before transport invocation. A crash does not
refund them. Days roll over at midnight in Europe/Madrid, including DST
changes. A local exhaustion response is HTTP 503 with
`X-Origin-Budget: exhausted` and `X-Origin-Reset`. The scheduler stops
until reset, including under force. Transport circuit cooldown is also
local HTTP 503. Origin 429 honors Retry-After and persists a shared cooldown.
Origin 401 or 403 blocks subsequent transport until operator review.
An authorized proxy is optional; when configured there is no fallback to direct access after failure.

The status endpoint exposes the reference day, counts, limits, remaining
capacity and cooldown. An unconfigured or unavailable authority is reported
as such. After resolving an access block or invalid configuration, stop the
service, review the ledger and scheduler block marker, and clear only the
block state under operator control. Preserve the day's counters and ledger
lock file. Never delete the ledger to retry a quota.

## Offline verification

Run the test suite with Node 24 and Python 3 with zoneinfo on Linux AMD64 with networking disabled. Validate any experimental optimization against an independently obtained, authorized exact schedule reference. Compare complete GTFS row multisets and headers, including duplicate counts. Use the same input lists, receipt ages and cache TTL policies in both control and candidate tests. A reduction in simulated origin attempts is not a measurement of live traffic or runtime. Keep cross-date reuse disabled unless the comparison establishes correctness and sustained benefit.

Archive source snapshots and logs outside this repository.
