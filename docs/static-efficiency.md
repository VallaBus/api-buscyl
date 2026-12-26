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

## Experimental exact checkpoint staging (disabled by default)

`LINE_STATIC_CHECKPOINT_ENABLED=true` is an experimental, opt-in addition to
`LINE_STATIC_MODE=incremental`; it cannot be combined with cross-date or template
inference, and requires positive list/arrival receipt TTLs. It stores individual
validated, exact list and arrival responses with their original actual source
receipt in a per-line `.exact-checkpoints-v1` directory. Arrival identities
include the entire official trip record, service date, operator/line/geometry
fingerprint; used-stop metadata and exact trip/calendar/order/time semantics are independently checked (with official route-stop sequence when already available; no extra source request for that optimization). A forced daily/rolling
refresh may only reuse a checkpoint from the same Madrid day. Records with
missing, stale, future or invalid evidence are not reused. Storage is bounded per line and across the local spool (512 MiB/100,000 committed records)
and the exact requested date horizon plus previous service day is retained. A conflicting
spool lock, context churn, corrupt cache, or full cache only reduces reuse; it does not
prevent a valid normal generation. Alternative upstream configurations must set a distinct
nonsecret `LINE_STATIC_SOURCE_NAMESPACE` whenever switching their source (the local service
URL alone does not identify the upstream); no credentials in checkpoint keys.
Checkpoint data itself is never published: the existing complete validated
GTFS generation and atomic pointer remain the publication authority. A budget
exhaustion or failed generation does not remove previously accepted checkpoint
receipts. The origin ledger still controls every actual request; restart does not
reset its counts.

This flag currently reduces repeated work after interruptions; it does not
implement a global deadline-driven refresh queue or change the full-day/all-line
aggregate gate. It is not a recommendation to enable an unattended static
scheduler under a small daily cap. Physical limits, current-day exact refresh,
rolling receipt TTL and all publication validation remain in force. Do not enable
in production without a separate workload/coverage validation and authorization.

### Experimental dated work and local assembly (not an unattended scheduler)

With all three explicit `LINE_STATIC_DATE_WORK_ENABLED=true`,
`LINE_STATIC_CHECKPOINT_ENABLED=true`, `LINE_STATIC_MODE=incremental`, and
cross-date inference off, `generate-line.py --collect-date YYYY-MM-DD` collects
one date relative to the unchanged `--start-date` and `--days` horizon. It writes
only private, checksum-protected complete dated work and a matching topology
context, with exact list/detail receipt timestamps; it does not switch the line
pointer. The existing seven-day exact receipt policy and mandatory near/current
refreshes are retained. The source namespace must be distinct when using an
alternate source, and the local source service/cache must be restarted on change.
Dated work never reuses prior published receipts without an exact matching
`dateWork.sourceNamespace`; unscoped legacy data is not re-labelled as proof.
Source topology disk cache is separately namespaced. This may require exact
bootstrap work; the previous published generation remains intact. Dated work has a separate bounded spool (512 MiB/20,000
committed documents, 16 MiB per document); a context switch invalidates old
staged dates, not the last-known-good published generation.

`generate-line.py --assemble-dates` with the same exact horizon and source
namespace operates entirely on local staged documents, even when the local HTTP
source is unavailable. It rejects missing/corrupt/stale/mismatched receipts,
changed context or inconsistent stop metadata, and a shorter existing horizon.
It retains the prior service day when staged exact trips cross midnight; if
existing published coverage proves prior-day overnight service but matching
staged evidence is missing, it refuses rather than drop it. Every requested
date must be complete (including explicitly fetched empty service days), and
all GTFS tables are validated before the durable atomic pointer switch. An
unchanged valid input digest and ZIP hash is idempotent. No origin request is
made by assembly, including on failure. This is not yet a global EDF scheduler
or proof that all selected lines can refresh under a particular rate/window.
Do not enable unattended production updates until the separate global
rate-limited coordinator has been implemented and verified.

### Experimental common-cohort EDF coordination (not enabled)

`LINE_STATIC_EDF_ENABLED=true` is a separate opt-in from dated work. The
experimental coordinator is `python3 feeds/static-deadline-scheduler.py`
(`--once` executes one eligible pass). It refuses to dispatch without a local
shared rate authority explicitly enabling the static lane; When explicitly enabled, it replaces the old line scheduler;
the default scheduler remains unchanged. Use exact local HTTP (`LINE_SOURCE_URL`), no redirects
or proxy at this local hop. The origin transport retains its external proxy
setting if applicable. Runtime stage files and the journal are not data feeds.

The coordinator freezes the full configured common Madrid-day interval, reads
true receipts, prioritizes near service then confirmed-change/expiry work, and
never marks a date complete from a successful process exit alone. Optional
extra route/date promotion is capped durably per Madrid day and topology.
Incomplete, stale, inconsistent, unexportable (entirely empty line), or missing
prior-day overnight evidence keeps the previous aggregate. No invented service,
no silently shortened aggregate. Final local assembly validates each complete
line and compares exact receipt digests/ZIP SHA; it rechecks the full cohort
immediately before the atomic aggregate pointer update. A previous aggregate
with identical validated input cohort is not assembled again.

A local static admission denial is distinct from an actual supplier 429. The
worker waits only within the explicitly authorized window and otherwise defers
without writing a provider cooldown; actual supplier rate limits/blocks retain
the existing shared authority behavior. The opt-in shared rate authority uses the same durable minute/hour buckets;
static lane keeps a reserve of two tokens in both and never queues behind
normal/auxiliary transport. Physical static attempts are telemetry, not a
separate daily quota. There is no independent bucket. In Compose, set an opaque
stable `LINE_STATIC_SOURCE_NAMESPACE` explicitly (even for default origin, since
Compose injects `ORIGIN_URL`). Keep all flags off until the complete experiment
has been validated.

The experiment requires a fixed explicit local catalogue; dynamic `LINE_SELECTION`
resolution remains on the existing scheduler. With `LINE_AGGREGATE_ENABLED=false`,
EDF still waits for the full selected common cohort before local per-line
assembly, does not create/update an aggregate, and does not fetch municipality
metadata. This differs from the legacy scheduler's independent line refresh.
With aggregate metadata enabled, its verified composite bulk receipts are
prepared through the same local rate authority (cache-only outside the static
window). A sidecar is generated and verified against the new immutable ZIP SHA
before pointer promotion; incomplete metadata keeps the prior aggregate and
its labels. An all-empty far edge across multiple selected lines in a rolling
window is treated as unproven horizon, not invented future service.

Optional `LINE_STATIC_EDF_TOPOLOGY_NIGHT_CACHE_ENABLED=true` uses exact
namespace-bound topology/geometry receipts for up to six hours within the same
Madrid service day, instead of the default one hour. Geometry-only changes may
be detected the next cache epoch, not immediately. The optional municipality
sidecar always uses independent original ≤1h bulk receipt proof and cache-only
reads outside the authorized window. Verified source contradictions persist by
route and exact service date/trip across midnight: affected schedule receipts
and topology must be genuinely newer, old staged documents cannot promote;
other dated documents are requeued only if new actual used-stop/route/geometry
evidence differs. No timestamp rejuvenation, no direct origin bypass, no
periodic extra requests. Disabling the optional mode with outstanding
contradictions retains the previous aggregate until the guard is resolved.

### Optional adaptive Madrid schedule (off by default)

Set `LINE_STATIC_EDF_ADAPTIVE_ENABLED=true` only with the explicit fixed
selected catalogue, exact incremental EDF, complete 31-day aggregate, and
shared rate authority configured `ORIGIN_STATIC_RATE_START_HOUR=0` and
`ORIGIN_STATIC_RATE_END_HOUR=10`. Both scheduler and physical authority
require the exact matching `LINE_STATIC_EDF_ADAPTIVE_POLICY_IDENTITY` (compute
with `python3 feeds/static-deadline-scheduler.py --policy-identity` using the
same fixed catalogue, source namespace and options; this command makes no
source calls). Selection, source namespace, exact policy or metadata changes
require operator review, never a hidden automatic bootstrap reset. Optional
`LINE_STATIC_EDF_ADAPTIVE_NOT_BEFORE=YYYY-MM-DD` prevents earlier source work.

Bootstrap operates 00:00–10:00 until a complete verified 31-day aggregate
and enabled metadata sidecar have committed. A durable identity-bound witness
prevents restart/Madrid rollover from granting a new bootstrap; if the pointer
committed just before interrupted state write, the exact identity-bound
current aggregate can be adopted after verifying SHA, line set, horizon and
metadata. No legacy/unscoped receipt or partial success is accepted.

After bootstrap, the ordinary window is 00:00–06:00. Only actual eligible
dated work or mandatory metadata for a ready cohort permits extension to
08:00. Missing evidence with no eligible job, provider block/cooldown, or
completed cohort does not grant another permit. A separately authorized
`LINE_STATIC_EDF_RECOVERY_DATE=YYYY-MM-DD` permits exact recovery work 08:00–10:00
on that single Madrid date; absent by default. No automatic 10:00 recovery.

The scheduler writes a short checksummed local lease only while an exact
worker/required metadata operation runs, renews it with a bounded heartbeat,
and closes it afterwards. The existing physical origin authority independently
checks configured identity, proof state, Madrid day, phase/end, lease age,
provider cooldown, shared minute/hour tokens and minimum gap immediately
before actual static dispatch. Missing/corrupt/expired permits deny local
admission, not provider cooldown. No added rate bucket, daily quota or
separate proxy. Normal RT and auxiliary remain higher priority. Actual
requests cannot start after the authorized hard cutoff; a reserved attempt
interrupted at the cutoff is not refunded. Local exact assembly/validation
can finish without origin traffic; the prior valid aggregate and SHA-bound
metadata stay available until a complete replacement is verified.
