# Security policy

## Reporting a vulnerability

Please email bugbounty@databricks.com to report any security vulnerabilities. We will acknowledge receipt of your
vulnerability and strive to send you regular updates about our progress. If you're curious about the status of
your disclosure please feel free to email us again. If you want to encrypt your disclosure email, you can use
[this PGP key](https://keybase.io/arikfr/key.asc).

## Supported versions

Fixes go into the latest release. To pick one up, upload the new `.cdpk` as an update of the provider and restart
ArcGIS Server (see the README, "Upgrading").

## How the provider handles access

This is a summary for reviewers. The README covers the same ground for operators.

**Which Databricks identity runs the queries.** Each Databricks workspace is a `[NAME]` profile in the `.env`
inside the `.cdpk` or in a `.databrickscfg` on each ArcGIS Server machine. A profile holds either a service
principal (OAuth M2M, recommended) or a personal access token. Every query for the services that name that
profile runs as that one identity, so give it only `CAN USE` on the warehouse and `SELECT` (Lakebase:
`INSERT`/`UPDATE`/`DELETE` too, for editing) on the tables it serves. Service principal tokens are requested with
only the `sql` scope (plus `postgres` for Lakebase). If a workspace doesn't recognize that scope name
(`invalid_scope`), the provider asks for `all-apis` instead; a secret that lacks the scope is not retried.

**Where the credentials are.** A `.env` in the package is kept by ArcGIS in its config store and in backups, and
each upload stays under `arcgisuploads/` until it is deleted. ArcGIS administrators can read both. A
`.databrickscfg` stays on each machine and is written with mode `600` (Linux) or a restricted ACL (Windows) by the
helper scripts.

**Who can read a service.** A published Custom Data Feed service is readable by anyone who can reach ArcGIS Server
unless you restrict it. Restrict it in ArcGIS: mark the service private on a standalone server, or set the item
sharing in the portal on a federated server.

**What a client can send.** The `where` clause is the only SQL text a client sends. Field, table and schema names
must be plain identifiers. The `where` clause is checked: it must have balanced parentheses outside quoted text and no statements, subqueries,
semicolons or comments, and it is wrapped in parentheses before the provider adds its own filters. Lakebase values
travel as query parameters (`$1`, `$2`). Geometry filters are built from numbers. Page sizes are capped by the
service's Max Record Count, and `returnIdsOnly` and `returnDistinctValues` have their own ceilings.

**Writes.** Editing works only on Lakebase services published with `capabilities: "Query,Editing"`, on ArcGIS
Server 12.0 or later, and only when the service's `editingEnabled` parameter is `true`. Any other value, including
`-`, empty or a missing parameter, makes the service read-only: it refuses edits and advertises no editable fields.
Edits run as the profile's identity, so Lakebase grants decide what they can change.

**TLS.** Calls to the Databricks REST API verify certificates. Set `DATABRICKS_API_SSL_VERIFY=false` only behind a
TLS-intercepting proxy with a CA that Node doesn't trust. Lakebase connections are encrypted but don't verify the
certificate unless `LAKEBASE_SSL_VERIFY=true`.
