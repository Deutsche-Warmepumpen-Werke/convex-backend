# Maintained Self-Hosted Patch Set

These documents describe locally maintained, generic patches on top of `convex-backend` upstream.
They are operator adoption units, not one all-or-nothing fork. Read the owning essay before carrying
a patch, preserve its prerequisites, and verify the effective configuration and metrics after every
backend replacement.

The maintained backend source chain normally keeps each product patch in its own operator-adoption
commit; repository-maintenance commits can remain separate. Patch-history is also used to preserve
fine-grained bisectability when one adopter-facing feature is developed from several historical
seams. When lifecycle ownership spans patches, an explicitly ordered corrective integration commit
may complete several earlier adoption commits; the owning essays identify those compositions.
Lane-aware queueing and its optional deployment
extension are one queue-control patch. The matching degradable-query client half is maintained in
`convex-js`; it shares the protocol and adoption essay but is not another commit in this backend
chain. Non-committing codegen analysis likewise has a matching CLI commit, with the combined
adoption contract documented in the backend essay.

## Database connection reliability

### [Cancellation-safe MySQL connections](cancellation_safe_mysql_connections/README.md)

- Purpose: discard interrupted pooled MySQL connections, with optional server-side cancellation
  through dedicated control capacity on an operator-asserted trusted topology.
- Prerequisites: MySQL persistence; no runtime scheduler or function-execution patch.
- Activation: cancel-safe ownership and client force-disconnect of canceled or incomplete
  connections are automatic for direct MySQL operations and lease-owned transactions. In the
  default untrusted-topology mode, cancellation force-closes the client connection and never sends
  numeric `KILL CONNECTION`. Server-side cancellation requires the strict
  `MYSQL_SERVER_SIDE_CANCELLATION_TRUSTED_SINGLE_NAMESPACE=true` operator assertion described in
  the patch essay.
- Rollback: restore the upstream connection wrapper only after confirming that canceled operations
  cannot leave pending statements or reusable unread responses.

## Snapshot and import reliability

### [Materialize snapshot import ZIPs](snapshot_import_zip_materialization/README.md)

- Purpose: download a remote ZIP once, verify its length, and parse entries from a retained local
  file instead of provider-backed range streams.
- Prerequisites: enough local temporary disk for the archive; none of the runtime scheduler patches.
- Activation: automatic for ZIP snapshot imports after applying the patch.
- Rollback: restore the upstream streaming importer only after confirming the object store path is
  reliable for seek-heavy ZIP parsing.

### [Repair failed snapshot import checkpoints](snapshot_import_checkpoint_repair/README.md)

- Purpose: dry-run and explicitly finalize a failed replace-all import whose checkpoint tablets are
  complete.
- Prerequisites: a qualifying failed import and privileged operator permission. ZIP materialization
  is complementary but not required once valid checkpoints exist.
- Activation: only through the privileged repair endpoint; dry-run is the default.
- Rollback: do not execute a stale plan. There is no generic undo after destructive finalization.

## Schema validation

### [Schema validation scalability](schema_validation_scalability/README.md)

- Purpose: keep validation progress and cleanup out of application-write conflicts,
  fence worker updates on schema ownership, bound cleanup batches, and avoid
  redundant validator clones and discarded union diagnostics.
- Prerequisites: upstream per-table validation attempts and separate progress counters;
  independent of Wasm execution and the other runtime patches.
- Activation: automatic in the backend; no configuration, protocol, or data migration.
- Rollback: restore the previous backend; validation allocation costs and
  progress-cleanup contention return.

## Operation error propagation

### [Request-local operation failures](terminal_occ/README.md)

- Purpose: return exhausted per-mutation optimistic concurrency control (OCC) to its caller without
  restarting the mutation retry budget in a Node callback loop or by closing its sync socket;
  return known action admission failures to their request without disconnecting unrelated work.
- Prerequisites: the existing application mutation runner and Node callback retry loop; no scheduler,
  priority, or native-resident supervision changes.
- Activation: automatic for identified exhausted OCC and action admission failures; no new
  configuration, wire message, or action retry.
- Rollback: restore the previous backend and Node executor together; exhausted sync mutations
  and rejected sync actions can close the socket again, and exhausted callback mutations can
  receive additional retry cycles.

## Build tooling

### [Native TypeScript checking with tsrs](tsrs_typechecking/README.md)

- Use pinned tsrs for application, SDK, runtime and self-hosted dashboard checks.
- Emit SDK declarations once per visibility level; migrate supporting package builds
  while preserving ESM/CommonJS loading and actual backend bundle inputs.

## Deployment and code generation

Named local Node executor pools accept `maxGenerationAgeSeconds` and
`backgroundDrainTimeoutSeconds` in `LOCAL_NODE_EXECUTOR_POOL_POLICIES`.
Omitting the age setting inherits the positive global generation-age limit;
explicit `null` disables age-only retirement for that pool while RSS,
package, pressure, watchdog, and deployment retirement remain active. The
background drain timeout defaults to 30 seconds and applies only when a
process generation registers a resident retirement callback, so pools without
resident work retain their existing retirement behavior. The timeout is one
fixed monotonic deadline; callback errors and expiry are recorded before the
generation is reaped. Forced replacement and emergency pressure or watchdog
paths retain immediate termination authority.

### [Node.js 26 source-package metadata](node26_source_metadata/README.md) (upstream)

- Purpose: accept and read Node.js 26 in existing source-package metadata.
- Prerequisites: a compatible installed Node runtime for local actions; this patch
  does not install or select an executable.
- Activation: upgrade the backend before deploying source metadata declaring Node.js 26.
- Rollback: older backends cannot read source records containing the new version value.

### [Non-committing codegen analysis](non_committing_codegen_analysis/README.md)

- Purpose: let standalone codegen obtain authoritative evaluated component analysis without
  committing pending schema or index metadata or starting validation and backfill workers.
- Prerequisites: the matching `convex-js` CLI patch. Upgrade the backend before distributing that
  CLI; other backend patches are not required.
- Activation: automatic when the matching CLI sends `includeAnalysis` to `evaluate_push`.
- Rollback: roll back the CLI before the backend if codegen must remain available; no data or
  configuration rollback is required.

### [Paced isolate module analysis](deployment_analysis_pacing/README.md)

- Purpose: make each isolate module analysis attempt fairly borrow from the configured degradable
  query capacity instead of adding deployment fan-out above that elastic root-work ceiling.
- Prerequisites: degradable reactive-query admission supplies the shared application-scoped gate.
  The control-plane lane is recommended for typed queue treatment but is not required for pacing.
- Activation: root pacing is automatic when `APPLICATION_MAX_CONCURRENT_DEGRADABLE_QUERY_LEADERS`
  is configured. Whole-job admission and enabled deployment-lane allowances have their own
  activation contracts and remain effective when that root gate is unset.
  With the Wasm integration, `ISOLATE_DEGRADABLE_QUERY_ANALYSIS_CAPACITY` separately protects V8
  dispatch; it inherits the application cap unless explicitly configured.
- Rollback: restore the previous backend image. Unsetting both caps disables root pacing;
  unsetting the application cap also disables degradable-query backpressure.

The maintained [deployment admission and operation extension](non_committing_codegen_analysis/deployment_operations.md)
composes whole-job ownership with shared HTTP admission, dependency capacity,
the optional deployment lane, and active-JavaScript class admission. This
composition requires those backend interfaces; the original non-committing
codegen protocol above remains a smaller adoption unit. Whole-job and HTTP
admission apply to legacy callers too. Retained operation identity/status/cancel
requires explicit client negotiation, and its preparation is process-local.

### [Supervised native residents](native_residents/README.md)

- Purpose: supervise a digest-bound native executable selected by the committed root source
  package, with transactional application ownership metadata and bounded process cleanup.
- Prerequisites: coordinated local executor pools, deployment operations, runtime observability,
  and the matching CLI native-resident publication envelope. Static Hermes Wasm execution is independent.
- Activation: configure immutable artifact and configuration directories and an explicit shared
  Node/native RSS budget, prepare the executable, then publish its descriptor with functions.
- Rollback: publish an explicit null target or a retained compatible descriptor, preserving the
  expected-prior check and confirming process drain or termination before incompatible changes.

### [Search archive cleanup after runtime shutdown](search_archive_cleanup/README.md)

- Purpose: let the dedicated archive cleanup thread delete retired directories after the async
  runtime's blocking pool has stopped.
- Prerequisites: the upstream archive cache and its dedicated cleanup thread.
- Activation: automatic; no configuration, schema or storage-format change.
- Rollback: restore the previous backend binary.

## Logging

### [Redact validator values from external log sinks](validation_error_log_redaction/README.md)

- Purpose: retain validator-error classification without sending rejected arguments, return
  values, or validator details to durable external log sinks.
- Prerequisites: none.
- Activation: automatic after deploying the patched backend image; historical events are unchanged.
- Rollback: an upstream image without equivalent redaction restores the sensitive-value leak.
## Backend memory resilience

### [Backend memory resilience](backend_memory_resilience/README.md)

- Purpose: account for configured and observed backend memory, reclaim optional allocator and local
  Node state before external HTTP shedding, reserve one full local Node hot-replacement surge
  allowance, select bounded jemalloc in the standard backend build, export a shared pressure signal
  for owner-specific patches, and preserve finite cgroup limits as the hard boundary. Healthy age,
  package-count, and ordinary RSS changes use the surge process; actual cgroup pressure cancels a
  candidate and terminates draining old generations before further shedding.
- Prerequisites: local Node executor resilience for pressure-triggered generation retirement and
  shared-base HTTP admission for dependency-preserving external shedding. Pressure control also
  requires Linux cgroup v2 with a finite readable memory limit; explicit allocator trim requires a
  GNU libc control build. Arena counting is available for GNU libc and jemalloc builds.
- Activation: jemalloc is the default `local_backend` feature; a GNU libc control build uses
  `--no-default-features`. All pressure switches default to disabled. Internal reclamation,
  allocator trim, and external shedding have separate enable switches and ordered headroom
  thresholds documented in the patch essay. The shedding-entry value also bounds trim deferral
  while reclamation is enabled.
- Rollback: restore the previous backend image and remove settings it does not understand; no schema
  or data change is required.

## Build and runtime packaging

### [Backend build improvements](backend_build_improvements/README.md)

- Purpose: centralize compiler and code-generation prerequisites; honor the selected Cargo profile,
  debuginfo, and strip behavior; use shallow locked Cargo Git dependencies and shared build caches;
  and avoid a redundant eager JavaScript install and unrelated browser download.
- Prerequisites: the pinned Rust, protoc, pnpm, and Turbo tools. Image builds additionally require
  the BuildKit cache-mount support already used by the backend Dockerfile.
- Activation: local Cargo commands use `scripts/run_cargo.sh`. Default image builds remain release
  builds; dependency caching and source layering are automatic, while custom artifact behavior
  requires build args or Cargo profile settings.
- Rollback: return to the normal release profile and default strip behavior, or restore the previous
  dependency-fetch and JavaScript-install layers. Runtime behavior and data are unchanged.

### [Static Hermes Wasm UDF execution](static_hermes_wasm_udfs/README.md)

The server uploads one combined root archive, including for an empty deployment.
Root runtime identity covers the complete source set, external dependencies and Node version.
Node pool cutover and native activation use that same durable record. Child components use
isolate-only archives. Switching between split and combined archives rewrites module references
even when the module content is unchanged. Restart a push started on a server that splits the
root archives before finishing it on this server.

- Purpose: route digest-bound deployment-selected root queries and mutations through generated
  Static Hermes Wasm on a bounded cache of two Wasmtime engines while preserving explicit V8 routing
  and bounded module, native-code, Store, and runtime ownership.
- Prerequisites: a feature-enabled backend image; the separate cancellation-safe MySQL patch so an
  interrupted connection cannot return to reuse; and an external compiler, precompiler, source-
  authority, package, and deployment pipeline that produces the exact digest-bound schemas and
  engine identity. Numeric MySQL cancellation remains disabled unless the operator separately
  proves the trusted-single-namespace topology contract.
- Activation: experimental and disabled by default. Read the linked compiler/artifact and
  operations documents. A downstream integration must bind the active V8 source, publish and mount
  a complete immutable shadow-only registry, select V8 primary with zero shadow sampling for both
  UDF types, and verify unchanged V8 behavior. Read the live policy status: stored policy overrides
  environment defaults after restart. Query shadows sample admitted cache-miss leaders and
  direct no-cache admin/system queries; mutation shadow sampling is independent. V8 remains the
  only response and commit authority. Wasm-primary
  routing requires a primary-admitted generation and explicit policy selection, with initialized
  capacity prepared and reserved before source or policy publication.
  Route-aware reuse avoids destroy-and-recreate churn when matching runtimes return at the instance
  ceiling, but does not establish performance or memory parity between the generated path and a
  manually authored Wasm baseline.
- Rollback: select V8 primary and zero shadow sampling for both UDF types through the live policy
  API or matching `convex runtime-mode` command, and confirm the stored policy before restoring
  the previous image. Newly dispatched executions use that selection without restart. See the
  owning operations document for older backends that use environment defaults only. No data or
  schema migration rollback is required.

### [Atomic Node executor source packages](atomic_node_executor_source_packages/README.md)

- Purpose: publish source and external packages atomically, bound their retained filesystem and
  stack-root lifetime without deleting owned trees, reuse current entries by immutable identity
  without recurring completeness scans, expose warm and resident preparation modes and bounded
  package-stage timing, keep preparation-only acquisition for candidate readiness, and keep
  concurrent external-dependency builds private, output-size- and
  time-bounded, and responsive to the local event-loop watchdog. On Unix, an npm supervisor also
  attempts to stop its process group if the Node executor generation exits.
- Prerequisites: none.
- Activation: automatic in the local Node executor.
- Rollback: restore upstream only if atomic publication, active package ownership, bounded
  retirement, direct stack-root lookup, and watchdog-safe dependency building are all replaced.

### [Local Node executor resilience](local_node_executor_resilience/README.md)

- Purpose: retire a selected local Node generation on request/stream timeout, transport failure,
  a process-declared exit, repeated event-loop health failure, or backend shutdown; hot-replace a
  healthy generation after RSS, imported-package, age, source, or environment changes; prepare
  source and external packages in the candidate without invoking application code; bound startup
  probes and local response streaming; prevent child stdio from bypassing function-log handling;
  terminate and reap only owned direct children; and expose bounded lifecycle and health metrics.
  Candidate promotion and old admission closure are atomic, while already assigned old requests
  drain within their existing action deadlines. Backend memory resilience extends the same
  mechanism with retire-first cgroup-pressure handling. The composed pinned runtime uses the same
  lifecycle owner for a dedicated serialized system child and retains system-operation capacity
  through child completion when a caller disappears. This patch also moves the local runtime to
  Node.js 26 and captures bounded
  active-request, process, diagnostic-report, and main-thread CPU-profile evidence on the first
  watchdog miss without delaying replacement. Published diagnostic artifacts are private,
  retained local files rather than logs. Detached descendant process groups, including
  `build_deps` npm installs, require separate ownership. The atomic-package patch adds best-effort
  npm process-group containment, but Rust does not wait for descendant exit before removing a
  generation tempdir.
- Prerequisites: none for generation recovery, RSS/package/age hot replacement, or diagnostics. The
  atomic-package patch adds package and stack aggregate metrics to the same health protocol; backend
  memory resilience adds cgroup-pressure retirement and enforced surge-capacity planning.
- Activation: automatic in the local Node executor. Set
  `LOCAL_NODE_EXECUTOR_DIAGNOSTICS_DIR` to an absolute mounted path when first-miss artifacts must
  survive container replacement.
- Rollback: restore the previous backend image if healthy generations are retired unexpectedly.

## Optional runtime routing

### [Application-declared pinned local Node executor pools](pinned_local_node_executor_pools/README.md)

- Status: implemented; named pools require both a source declaration and sufficient host budget.
- Purpose: let a root Node action module require a bounded named one-process local executor pool.
  A selected pool preserves rebuildable module-level state across ordinary action invocations and
  hot-replaces its complete process generation when source, environment, or committed membership
  changes. One global surge coordinator serializes temporary overlap across default and named
  pools, coalesces routine rotations, and gives deployments bounded priority. Required pool
  capability survives wire, durable-record, and source-archive round trips; stale requests cannot
  replace a newer resident generation. Default and named application generations retain one exact
  source/external package owner for their child lifetime. Other actions continue through the
  default executor. Analysis and dependency builds use a separate `_system` child with one active
  operation, eight FIFO waiters, and a 60-second admission deadline; signing occurs after admission.
- Prerequisites: local Node executor resilience supplies generation ownership and drain;
  atomic Node source packages supply package identity and ownership; backend memory resilience must
  reserve the configured total Node RSS budget when that patch is present.
- Activation: first set `LOCAL_NODE_EXECUTOR_TOTAL_RSS_BUDGET_BYTES` to cover the default
  application slot, internal system slot, every named application slot, and one full application
  surge allowance. When the [native resident adapter](../crates/node_executor/NATIVE_RESIDENTS.md)
  is enabled, include its steady limit and size that same surge allowance for the largest Node
  or native replacement. Verify that the complete configured memory
  budget fits the finite cgroup. Replace the backend with one advertising cutover capability
  version 1 before using `--force-node-cutover` from the matching CLI; ordinary requests that omit
  the option remain compatible with older CLIs. Then add `"use node"` and
  `"use node pool:<name>"` to selected root modules. The backend validates the complete proposed
  topology before commit and again after the client round trip. A deployment waits at most two
  minutes for cutover capacity before commit; the force option can reclaim an unpromoted routine
  candidate or a superseded draining old generation after an explicit interruption warning. The
  optional per-pool admission and RSS policy is documented in
  [`local_node_executor_pool_admission`](local_node_executor_pool_admission/README.md) and is
  part of this runtime-pools adoption unit.
- Rollback: stop using the force option, deploy source without pool declarations through the
  compatible backend and CLI, then restore an image that does not understand the required
  pool-bearing module environment. Roll back the CLI afterward if required.

## Scheduler, admission, and queueing

### [Dependency capacity](dependency_capacity/README.md)

- Purpose: propagate ancestor-unblocking ownership and allow only dependencies to use bounded
  application, queue, and worker overflow; cap independent actions globally and per function.
- Prerequisites: none within this patch set.
- Activation: carrying the patch enables its finite model. Operators must choose coherent worker,
  reserve, action, queue, and active-thread settings. `MAX_ISOLATE_ACTION_WORKERS_PER_FUNCTION`
  optionally limits one function inside the global action allowance.
- Rollback: restore the prior image and capacity settings together; removing it restores the
  action/descendant capacity inversion.

### [Shared-base HTTP admission](shared_base_http_admission/README.md)

- Purpose: make both local HTTP gates configurable and preserve bounded main-service headroom for
  authenticated Node callbacks.
- Prerequisites: none, although Node chains normally also need dependency capacity downstream.
- Activation: carrying the patch replaces the old local fixed gates; explicit total and reserve
  values are recommended because the unset total uses the common backend default.
- Rollback: lower external proxy concurrency before restoring a smaller backend gate.

### [Isolate queue delay control and deployment lane](isolate_queue_control/README.md)

- Purpose: add bounded per-lane delay control, dependency-safe shedding, finite hard expiry, and an
  optional typed analysis/evaluation lane.
- Prerequisites: dependency-capacity scheduling and its propagated request properties.
- Activation: lane-aware queueing is disabled by default. The deployment lane is a second opt-in and
  refuses to start unless lane-aware queueing is enabled with coherent caps and deadlines.
- Rollback: disable the deployment lane first, then lane-aware queueing if necessary; both require a
  backend restart and leave the dependency-capacity patch intact.

### [Scheduled action admission before durable claim](scheduled_action_admission/README.md)

- Purpose: admit scheduled and cron actions to environment-specific execution capacity before
  committing their monotonic at-most-once `Pending -> InProgress` claim.
- Prerequisites: the maintained dependency-capacity and isolate queue-control commits; lane-aware
  queueing may remain disabled.
- Activation: automatic for scheduled and cron actions after the patched backend starts; no new
  knob or data migration is required.
- Rollback: restore the prior backend image. Existing `InProgress` jobs retain conservative
  at-most-once recovery, and must not be moved back to `Pending`.

### [Runtime observability](runtime_health_dashboard/README.md)

- Purpose: report observed queueing without unsupported saturation claims and display
  scheduled-function lag with second-level resolution, correct ready-state sampling, and direct
  ordinary scheduler admission-lag telemetry. An optional isolated exporter provides bounded
  per-function usage counters for an external statistics store. Bounded service logging keeps
  stalled output from blocking runtime workers and bounds shutdown draining. Stable audit-history
  pagination and indexed filters supply compact deployment timestamps to health charts.
- Prerequisites: none. Publish the updated backend system UDFs before or with the dashboard,
  which requires the compact marker query.
- Activation: service logging is automatic after backend rollout; health corrections apply through
  the corresponding backend and dashboard artifacts. Audit-history system indexes backfill and
  enable automatically; no manual data migration is required. Function usage requires
  `FUNCTION_USAGE_METRICS_ENABLED=true`, private
  endpoint access, and a consumer configured for sparse cumulative counters.
- Rollback: restore the dashboard before the backend so clients do not request a removed marker
  query. An older backend can still extrapolate stale ready time, and an older dashboard retains
  minute rounding. Disabling function usage stops new input without
  changing externally stored history. Reverting the logging writer restores synchronous output;
  remove native diagnostic forwarding first when its lifecycle isolation depends on bounded output.

### [WebSocket transport timing metrics](websocket_transport_metrics/README.md)

- Purpose: distinguish sync message queue delay, serialization, and socket flush;
  correlate ping/pong RTT without treating unmatched replies as missing liveness.
- Prerequisites: none of the runtime-health, service-logging, or Wasm patches;
  older sync clients remain wire-compatible.
- Activation: automatic after backend rollout; no schema or data migration,
  Caddy change, worker change, or configuration change is required.
- Rollback: restore the prior backend image; the new timing histograms disappear
  and ping/pong timing returns to its previous uncorrelated measurement.

## Context reuse

### [Context reuse](context_reuse/README.md)

- Purpose: unify bounded, cancellation-safe V8 context reuse for queries, mutations, ordinary
  Convex-runtime actions, and HTTP actions under one per-module policy and one set of observability
  signals.
- Prerequisites: backend memory resilience and the current isolate scheduler/cache-capacity
  machinery; application source review for every module graph that opts in.
- Activation: automatic cache support and metrics after backend rollout. Applications opt into each
  execution kind with the typed `experimental_reuseContext` export; the legacy boolean remains
  query/mutation-only compatible. There is no startup-time HTTP reuse knob.
- Rollback: remove the corresponding policy property, redeploy the module, and restart backend
  workers to clear process-local cached contexts before restoring traffic.

## Degradable client behavior

### [Degradable reactive queries and client backpressure](degradable_reactive_queries/README.md)

- Purpose: let a cooperating sync connection opt root reactive queries down into a finite cache-miss
  leader cap and receive a typed pressure lifecycle for visible stale state and epoch-scoped retry.
- Prerequisites: matching `convex-backend` and `convex-js` wire support. Stale presentation and
  optional imperative-read suppression remain explicit frontend policy; successful reactive
  subscriptions stay mounted.
- Activation: backend admission is inert while
  `APPLICATION_MAX_CONCURRENT_DEGRADABLE_QUERY_LEADERS` is unset. Clients must explicitly send the
  degradable declaration; normal clients, mutations, and actions remain outside the degradable
  sub-cap, while dependencies retain their backend-derived treatment.
  Optional protected and degradable active-JavaScript minimums provide work-conserving execution
  progress when the leader cap exceeds active-JavaScript capacity.
- Rollback: remove the application opt-in first, then unset the backend cap. The protocol fields can
  remain deployed inertly.

## Detailed design references

These files preserve detailed implementation and design analysis without creating additional
operator adoption units:

- [Combined dependency and HTTP capacity design](dependency_capacity/design_reference.md)
  retains the benchmark tables, full stage model, metrics interpretation, and application coverage
  matrix that preceded the two concise adoption essays. Its phase-only active-permit discussion
  describes compatibility mode with both service floors zero and the control-plane lane disabled;
  the class-aware policy is specified in the degradable active-JavaScript admission note below.
- [Isolate delay queue design](isolate_queue_control/isolate_delay_queue_design_reference.md)
  defines the queue-lane, scheduler-property, active-class, and active-permit-phase distinctions;
  the oldest-eligible selection and lifecycle mechanics; and interactions with the surrounding
  admission and execution patches.
- [Deployment control-plane lane design](isolate_queue_control/deployment_lane_design_reference.md) retains
  the complete classifier, FIFO and reserve proof, deferred worker-reservation design, rejected
  alternatives, and test matrix of the original lane. Its deferred-reservation
  sections are historical; the maintained extension implements bounded queue/worker
  allowances and fair configuration service within protected JavaScript capacity.
- [Degradable active-JavaScript admission](degradable_reactive_queries/active_javascript_admission.md)
  records the service-class propagation, work-conserving floor policy, scheduler exposure
  invariant, configuration rules, and deliberately excluded generalizations.
- [Context reuse design](context_reuse/design_reference.md) retains lifecycle, compatibility,
  cancellation, cache, metrics, scheduler, and cross-patch interaction details.

## Recommended rollout order

1. Apply standalone import, build, and Node-package reliability fixes as needed.
2. Deploy non-committing codegen analysis in the backend before distributing the matching CLI.
3. Deploy dependency capacity before lane-aware queueing or the deployment lane.
4. Deploy scheduled-action pre-claim admission after those scheduler patches; it protects both the
   legacy CoDel and lane-aware queue paths.
5. Add shared-base HTTP admission when Node callbacks need outer-service headroom; size it from its
   own wait and occupancy signals.
6. Deploy the unified context-reuse patch before enabling reviewed module policy properties.
7. Enable reviewed context-reuse properties in application-owned stages; consider prewarming only
   after cold-miss evidence.
8. Deliver matching backend and client protocol before enabling degradable frontend behavior.
9. Add deployment-analysis pacing after degradable admission; validate capacity transfer with a
   controlled multi-module push before changing analysis concurrency or queue deadlines.
10. Apply and verify cancellation-safe MySQL connections before experimenting with Static Hermes
   Wasm UDF execution. Treat its feature image, active source, immutable registry, memory policy,
   and metrics as one reviewed compatibility set, with the routing gate disabled first.
11. Change one independent capacity or semantic opt-in at a time unless the documented policy
   explicitly requires a coupled rollout and rollback order.

Keep deployment-specific names out of generic backend logic and infrastructure metric labels.
The explicitly enabled function-usage registry exports bounded component and function identity
through a private endpoint. Application modules may opt into application-owned semantics; route
policy belongs at the reverse proxy when it is inherently deployment-specific.
