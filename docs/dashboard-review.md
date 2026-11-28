# Dashboard review implementation status

This tracks the supplied November 25 review. Work continues on
`jacob/dashboard-signup`; completed slices remain there until explicitly merged.

## Completed

- Explicit status labels, meaningful colours/dots and reduced-motion-safe spinners.
- Bundled Geist and Geist Mono fonts, colour tokens, dark SPA 404 routing while
  reserved API/internal paths remain protected.
- Object-name breadcrumbs and page titles; removed redundant detail back links.
- Separate Overview, Results and SQL query views.
- Real engine heartbeat/ownership/slot health, durable LSNs and logical time.
- Exact bounded row counts with their own source snapshot LSN/timestamp,
  destination-table copy, publication and created-at/by context.
- Typed result headers, numeric alignment and precision-preserving digit grouping.
- PostgreSQL-aware CodeMirror editor with line numbers, highlighting, bracket
  matching, undo/completion and Command/Control+Enter creation.
- Automatic connection checks and timestamped setup observations; safe endpoint,
  PG version, WAL configuration, permissions and publication details.
- Tenant/connection-scoped source slot activity and retained-WAL observations.
- Connection detail views and no repeated connection subtitle inside its own list.
- Query list search across query/connection names, database, host and publication;
  all lifecycle status filters with counts, URL-persisted filters and clear/no-match
  states. Linked connection column with safe database/host/port context, actual
  source-observation timestamps, created dates and keyboard-accessible links.

## Query lifecycle

- Pause, resume and retry through persisted desired state and worker generations.
- Pause drains the real engine and requires observed absence of its ownership
  lease and an inactive or absent assigned replication slot before confirming
  paused. Paused results remain available; slots remain retained and source WAL
  can continue accumulating.
- Resume and maintenance retry keep the existing SQL and durable progress.
  Retrying a rebuild or deletion continues that same recorded operation.
- Edit/rebuild validates replacement SQL automatically, drains maintenance, builds
  a fresh generation and switches typed results atomically before retiring old
  resources. Connection and publication remain fixed for an existing query.
- Delete drains maintenance and uses engine-owned removal; source tables survive.
  Cleanup failures preserve the operation and support retry.

- Restart explicitly drains the worker and resumes existing durable progress,
  preserving committed results and the source slot rather than rebuilding.
- Connection edit supports renaming in use and automatic validation of a replacement
  URL when unused. Stored credentials never return to the form. Connection deletion
  is blocked until assigned queries (including paused/failed ones) are removed.
  Password rotation is now supported separately for the same source role.

- Separate connection fields and a paste-URL mode, shared between creation and
  replacement. Field entry defaults to certificate/hostname-verified TLS; URLs
  without sslmode explicitly use the documented unencrypted mode.
- Shared verified SQL transport for preflight, validation, metadata, observations,
  result reads and workers; CDC uses the engine's existing verified connector.
  Private CA files are operator-configured, never browser-supplied paths.

- Source-table/column discovery in the connection Sources view and selected
  publication in New query, with visibility scoped to the connection role and
  internal engine schemas hidden. Copyable, safely quoted publication and replica
  identity SQL reflects selected tables and catalog state; DDL is never applied
  automatically. Discovery alone does not qualify engine compatibility.

- Encrypted source credential storage with a deployment-provided private key file,
  authenticated organization/connection binding, fail-closed reads, and a random
  persistent local Compose key outside PostgreSQL. Password rotation validates
  automatically, atomically fences active generations and resumes durable state;
  paused queries stay paused and failures require Retry. In-use endpoint/role/TLS
  changes remain deliberately blocked.

- Readable organization slugs in creation, settings and dashboard URLs; immutable
  organization IDs still own API and engine data. General, Members and Invitations
  settings views use Better Auth's server-side authorization. Admin/member role
  changes, member removal/leave, 48-hour SMTP invitations, resend/cancel and
  verified-email accept/decline are implemented. Local Mailpit captures mail.
  Ownership transfer and organization deletion stay unavailable.

- Organization API keys: owner/admin creation and revocation, one-time secret
  disclosure, hashed storage, identifying prefix/expiry/last-use metadata,
  organization-bound read/read-write scopes and real Envoy/API authentication.
  Fixed 90-day expiry and per-key rate limits are enforced. Keys cannot create
  auth sessions or manage organization membership/keys themselves.

- Account recovery and verification: Forgot/reset password with real SMTP links,
  one-hour/single-use reset tokens, session revocation and PostgreSQL transaction
  rollback on failure; signup verification and general signed-in resend/status
  pages without blocking ordinary workspace use. Invitation verification stays
  mandatory. Code-based account errors, generic resource fallbacks and local
  loopback canonicalization preserve strict server origins.

## Partial

- Operational freshness: real observations expire, but physical WAL distance is
  not query time lag. Query Overview shows the PostgreSQL commit timestamp of
  the final WAL-ordered transaction in the latest durable publication. It stays
  fixed while idle and across checkpoints and worker restarts. Bootstrap and
  publications recorded before timestamp collection have no commit time.
  Throughput counters, rate sparklines and history remain.
- Failures: creation/rebuild and worker failures carry typed categories, stable
  codes, safe guidance and PostgreSQL SQLSTATE when available. Original submitted
  SQL positions are mapped to Unicode-safe editor underlines; compiler and
  internal-query errors do not invent spans. SQL/source contract links open the
  bundled canonical guide. Compiler-specific spans remain unavailable. Retry does
  not make incompatible engine state compatible.
- Results: bounded sample copy/JSON/CSV export and full-tuple multiset change
  feedback are implemented. Sample changes do not claim source operations or row
  identity. Cached exact row counts now appear on query and connection-scoped
  lists, with measurement time, stale/unavailable labels and local aging.
  Background collection also supplies query details; list reads never count
  source tables. Proven key markers remain; bag semantics mean keys cannot
  be inferred merely from a displayed column name.
- Navigation/polish: breadcrumbs, page titles and colour tokens are present.
  The favicon, account disclosure, mobile workspace navigation and sidebar SQL
  docs link are implemented. Initial loading skeletons, relative result refresh
  feedback, neutral link styling and improved row click targets remain.
- Sign-in and sign-up explain what Pgderive does. Public Terms and Privacy links
  need approved Pgderive destinations.

## Remaining functional slices

1. Actual Terms and Privacy destinations.
2. Additional operational telemetry and results presentation above.

## Work remaining to close the review

The two broad functional groups above overlap with the partial areas. Budget
roughly **2–3 more focused slices** after structured diagnostics, depending on how the engine
telemetry work divides:

- Real Terms and Privacy destinations (business/legal content).
- Supported key/identity markers when backed by proven engine metadata.
- Throughput telemetry and useful history/sparklines.
- Navigation/loading/account/mobile polish still listed above.

## Deliberate product decisions

- Validation stays automatic during creation; the separate Validate step from
  the review conflicts with the user's explicit product direction.
- Connection checks stay automatic; no separate Test-before-save gate.
- Do not add placeholder navigation or nonfunctional lifecycle controls.
- Email/password remains the current auth scope. OIDC SSO is planned as a free
  feature, not implemented by these dashboard slices.
