# Permissions

The per-RPC permission matrix: which scopes each method accepts, and which
per-document ACL check it applies on top. Derived by hand from the
`RequireAnyScope` and `accessCheck` calls in `repository/documents_api.go`,
`schema_api.go`, `workflow_api.go` and `metric_api.go`.

| Document | What it settles |
|---|---|
| [README](../README.md) | Orientation and the working reference: what the repository holds, how to build and run it, and what every configuration flag does. |
| [architecture.md](architecture.md) | How the service is built, including [the scope vocabulary](architecture.md#scopes) and what each scope grants. |
| [ops.md](ops.md) | The operator's-eye view, including [the security summary](ops.md#security). |
| [observability.md](observability.md) | Every metric the service exports and what a change in it means. |
| **permissions.md** (this document) | The per-RPC matrix below. |

[architecture.md](architecture.md#scopes) is the authority on what each scope
*means*; this document only says which methods accept which ones. The socket
API's own calls are under [streaming endpoints](#streaming-endpoints).

> Nothing verifies this table against the code. It has been out of date before —
> if a method's behaviour matters, read the handler. See
> [Pending work](../README.md#pending-work).

## How a call is authorised

The matrix below is per method, not per protocol. Each service is mounted twice
— on `/twirp/…` and on `/elephant.repository.…`, the latter serving Connect and,
to callers inside the cluster, gRPC and gRPC-Web — and both mounts sit behind
the same authentication
middleware and dispatch to the same handler, so the same three gates apply
whichever protocol carried the call. See
[architecture.md](architecture.md#two-path-families-one-implementation).

Three gates, in order:

1. **A valid token.** The auth middleware — elephantine's, installed by
   `NewDefaultServiceOptions` with `ServiceAuthRequired` — answers a request
   with a missing or invalid `Authorization` header with `unauthenticated`
   (401) before the handler runs, rendered in the protocol the caller is
   speaking. A missing token and an invalid one are the same answer. Only
   `GET /signing-keys` and `GET /websocket/:token` bypass it.
2. **The scope check.** `RequireAnyScope` requires the caller to hold at least
   one of the listed scopes; a token without a matching scope is
   `permission_denied`. Methods that act on one document use
   `RequireDocumentScope`, which also accepts `doc_read` or `doc_write`
   [restricted to that document](#document-restricted-scopes).
3. **The ACL check**, for document operations only. `accessCheck` requires the
   caller's subject or one of its units to hold the needed permission on the
   document.

**The ACL check has scope-level bypasses, and they are the whole access-control
story for anything holding them:**

* `doc_admin` bypasses every ACL check, for every permission.
* `doc_read_all` bypasses the check when only `Read` is needed.
* `meta_doc_write_all` bypasses the check when `MetaWrite` is needed — and only
  then. `accessCheck` explicitly re-requires `doc_write` or `doc_admin` when the
  requested permissions include a plain `Write`, so the scope cannot be used to
  create ordinary documents.

Some scopes take subscopes: `metrics_write:word_count` grants writes to that
one metric kind.

## Document-restricted scopes

`doc_read:<uuid>` and `doc_write:<uuid>` are `doc_read` and `doc_write`
restricted to one document. A method marked "yes" in the restricted column
below accepts them when the UUID is the document the request's `uuid` names,
or for `Validate` and `Prune` the `uuid` of the document supplied; every other
method refuses them, because it matches scopes exactly. The ACL
check is unchanged, so a restricted scope never reaches a document the caller
couldn't otherwise. What counts as a well-formed suffix is in
[architecture.md](architecture.md#document-restricted-scopes).

## Methods with no scope check

Only one: `Documents.Evict`, which is unimplemented and returns
`unimplemented` before looking at anything.

**Every new method still needs its own scope check**, and one check covers both
mounts because it lives in the handler. The middleware guarantees a
valid token, not that the caller may do what they asked — it knows nothing about
which scope a method requires. An omitted `RequireAnyScope` leaves a method open
to any authenticated caller.

## Documents

"Rejects" means the call fails if the ACL check fails. "Filters" means the
result set is reduced to the documents the caller may read, and the call
succeeds either way — a client cannot distinguish "does not exist" from "not
shared with me".

| Method | Scopes (any of) | Restricted | ACL check |
|---|---|---|---|
| `Get` | `doc_read`, `doc_read_all`, `doc_admin` | yes | Read, rejects. Acquiring a lock via the `Lock` field additionally requires Write, and `doc_write` (restricted to the document will do) or `doc_admin`. |
| `GetMeta` | `doc_read`, `doc_read_all`, `doc_admin` | yes | Read, rejects |
| `GetHistory` | `doc_read`, `doc_read_all`, `doc_admin` | yes | Read, rejects |
| `GetStatus` | `doc_read`, `doc_read_all`, `doc_admin` | yes | Read, rejects |
| `GetStatusHistory` | `doc_read`, `doc_read_all`, `doc_admin` | yes | Read, rejects |
| `GetNilStatuses` | `doc_read`, `doc_read_all`, `doc_admin` | yes | Read, rejects |
| `GetDeliverableInfo` | `doc_read`, `doc_read_all`, `doc_admin` | yes | Read, rejects |
| `BulkGet` | `doc_read`, `doc_read_all`, `doc_admin` | — | Read, filters |
| `GetMatching` | `doc_read`, `doc_read_all`, `doc_admin` | — | Read, filters |
| `ListDocuments` | `doc_read`, `doc_read_all`, `doc_admin`; `docset_evaluate` with `principal` | — | Read, filters — rows the caller cannot read still count against the page `limit`. With `principal` the check is the principal's, and `doc_read_all` and `doc_admin` don't bypass it; see below. |
| `EvaluateSets` | `docset_evaluate` | — | Read as each spec's principal, filters into no-match verdicts; `doc_read_all` and `doc_admin` don't bypass it. |
| `GetStatusOverview` | `doc_read`, `doc_read_all`, `doc_admin` | — | Read, filters |
| `BulkGetDeliverableInfo` | `doc_read`, `doc_read_all`, `doc_admin` | — | Read, filters |
| `BulkGetAssignmentInfo` | `doc_read`, `doc_read_all`, `doc_admin` | — | Read on each assignment's planning item, filters — checked after the lookup, since the caller names only assignments. At most 200 UUIDs. |
| `GetAttachments` | `doc_read`, `doc_read_all`, `doc_admin` | — | Read, filters |
| `GetSocketToken` | `doc_read`, `doc_read_all`, `doc_admin` | — | — Scope only; per-document checks happen on the socket. |
| `GetPermissions` | `doc_read`, `doc_read_all`, `doc_write`, `doc_delete`, `doc_admin` | yes | — Any client with a document scope may read permissions; a restricted one only for its document. |
| `BulkCheckPermissions` | `doc_read`, `doc_read_all`, `doc_write`, `doc_delete`, `doc_admin` | — | The requested permission, filters — answered for the caller's own subject and units. `doc_read_all` and `doc_admin` grant read, and `doc_admin` write, without a lookup, so such a caller gets every requested UUID back, missing documents included. At most 200 UUIDs. |
| `Update` | `doc_write`, `doc_admin`, `meta_doc_write_all` | yes | Write, rejects — or MetaWrite for a meta document, which also checks the main document. Import directives additionally require `doc_import` or `doc_admin`. |
| `BulkUpdate` | `doc_write`, `doc_admin`, `meta_doc_write_all` | — | As `Update`, per document |
| `Lock` | `doc_write`, `doc_delete`, `doc_admin` | yes | Write, rejects |
| `ExtendLock` | `doc_write`, `doc_delete`, `doc_admin` | yes | Write, rejects |
| `Unlock` | `doc_write`, `doc_delete`, `doc_admin` | yes | Write, rejects |
| `Delete` | `doc_delete`, `doc_admin` | — | Write, rejects |
| `ListDeleted` | `doc_restore`, `doc_purge`, `doc_admin` | — | — |
| `Restore` | `doc_restore`, `doc_admin` | — | **None** |
| `Purge` | `doc_purge`, `doc_admin` | — | **None** |
| `CreateUpload` | `asset_upload`, `doc_admin` | — | — |
| `GetWithheld` | `doc_admin` | — | — |
| `Eventlog` | `eventlog_read`, `doc_admin` | — | **None** |
| `CompactedEventlog` | `eventlog_read`, `doc_admin` | — | **None** |
| `Validate` | `doc_write`, `doc_admin`, `meta_doc_write_all` | yes, the supplied document's `uuid` | — Nothing is read from storage; the caller supplies the document. |
| `Prune` | `doc_write`, `doc_admin`, `meta_doc_write_all` | yes, the supplied document's `uuid` | — Nothing is read from storage; the caller supplies the document. |
| `Evict` | none | — | Unimplemented. |

Three of those have no per-document check at all, which is worth being explicit
about:

* **`Restore` and `Purge` are scope-only.** The document is deleted, so there is
  no ACL left to check against — `doc_restore` and `doc_purge` therefore act on
  *any* deleted document regardless of who could see it when it existed.
  `Restore` does take an ACL to apply to the restored document. Treat both
  scopes as administrative.
* **The eventlog is not ACL-filtered.** `eventlog_read` grants the whole log,
  including the UUIDs, types, statuses and ACLs of documents the caller cannot
  read. It does not include document bodies, but it is not a scoped view of the
  repository either.

### Evaluating as a principal

`EvaluateSets`, and `ListDocuments` with `principal`, answer what a grantee
other than the caller can read, which is what persistent document sets need.
They require `docset_evaluate`, and every principal named must be the caller's
own subject or one of its units unless the caller also has `doc_read_all` or
`doc_admin`, in which case it can read everything anyway. Otherwise the call is
`permission_denied`. The ACL check is made as the principal alone, never with
the caller's scopes, so a `doc_admin` caller gets the principal's view.

elephant-collab holds `docset_evaluate` and `doc_admin` and evaluates sets for
many units in one call. The repository cannot see who collab then serves the
results to; collab checks that each of its callers carries the set's
principal.

## Schemas

| Method | Scopes (any of) |
|---|---|
| `Get` | `schema_read`, `schema_admin` |
| `GetAllActive` | `schema_read`, `schema_admin` |
| `ListGenerations` | `schema_read`, `schema_admin` |
| `GetExemplars` | `schema_read`, `schema_admin` |
| `GetTypeConfiguration` | `schema_read`, `schema_admin` |
| `ConfigureType` | `schema_admin` |
| `RegisterGeneration` | `schema_admin` |
| `SetActive` | `schema_admin` |
| `RegisterMetaType` | `schema_admin` |
| `RegisterMetaTypeUse` | `schema_admin` |
| `GetDeprecations` | `schema_admin` |
| `UpdateDeprecation` | `schema_admin` |
| `GetDocumentTypes` | `doc_read`, `schema_read`, `schema_admin` |
| `GetMetaTypes` | `schema_read`, `schema_admin` |
| `ListActive` | `schema_read`, `schema_admin` |

`GetTypeConfiguration` used to require `schema_admin`, unlike every other read
in this service. It accepts `schema_read` since v1.12.1, so
that a client holding read scopes only, such as elephant-environment planning
a configuration commit, can read a type's configuration without a scope that
could change it. `ConfigureType` still requires `schema_admin`.

`GetDocumentTypes` also accepts `doc_read`, unlike the other two enumerations.
Knowing which document types exist is part of reading documents, so a client
with `doc_read` gets the list without being granted a schema scope.

`Validate` and `Prune` live on the `Documents` service but read the schemas, so
a client that only validates still needs a *write* scope rather than
`schema_read`. That asymmetry is deliberate — they are dry runs of the write
path — but it is easy to trip over when granting scopes.

## Workflows

| Method | Scopes (any of) |
|---|---|
| `GetStatuses` | `doc_read`, `workflow_admin` |
| `GetWorkflow` | `doc_read`, `workflow_admin` |
| `GetStatusRules` | `workflow_admin` |
| `CreateStatusRule` | `workflow_admin` |
| `DeleteStatusRule` | `workflow_admin` |
| `UpdateStatus` | `workflow_admin` |
| `SetWorkflow` | `workflow_admin` |
| `DeleteWorkflow` | `workflow_admin` |

## Metrics

Document metrics, not Prometheus metrics.

| Method | Scopes (any of) |
|---|---|
| `GetMetrics` | `metrics_read`, `metrics_admin` |
| `GetKinds` | `metrics_read`, `metrics_write`, `metrics_admin` |
| `RegisterMetric` | `metrics_write`, `metrics_write:<kind>`, `metrics_admin` |
| `RegisterKind` | `metrics_admin` |
| `DeleteKind` | `metrics_admin` |

`RegisterMetric` accepts the `metrics_write:<kind>` subscope for the kind named
in the request, so a client can be granted writes to one metric kind without
being able to write any other.

## Streaming endpoints

| Endpoint | Scopes (any of) |
|---|---|
| `GET /sse` | A valid token, then `eventlog_read` or `doc_admin`. The token may be passed as a `token` query parameter as well as a bearer header — it is copied into the header before the middleware runs. A missing or invalid token is answered `401` with a Connect-shaped JSON error body. |
| `GET /websocket/:token` | A socket token from `Documents.GetSocketToken`, signed with the server's socket key. Bypasses the auth middleware; the session then authenticates with a JWT. |
| `GET /signing-keys` | None. Public by design — it is what makes independent archive verification possible. |

The socket session's calls check the scopes of the JWT the session
authenticated with, which need not be the token `GetSocketToken` was called
with:

| Socket call | Scopes (any of) | ACL check |
|---|---|---|
| `GetDocuments` | `doc_read`, `doc_read_all`, `doc_admin`, none of them restricted | Read, filters; `doc_read_all` bypasses it |
| `GetEventlog` | `eventlog_read` | Read, filters; `doc_read_all` bypasses it |

A document set checks read access for every event it sends, included documents
as well as the set's own, with the subscriber's identity at the time the event
is processed. An included document the subscriber may not read is announced in
the inclusion batch as a bare UUID, and no event about it is sent. When the
subscriber loses read access to an included document it is sent as removed, and
when they regain it, it is sent again in an inclusion batch with its current
state. ACL events are processed for this even when the set was opened without
`include_acls`; they are then only sent when they add a document to the set. A
change in the subscriber's units is not an event, so it re-checks nothing until
the document next changes.
