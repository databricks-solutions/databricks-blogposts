# Enabling user edits in Databricks Apps

Companion code for the blog post *Enabling user edits in Databricks Apps* (link to follow once the
post is published). It lets the users of a Databricks App record decisions about rows in a Lakebase
synced table, while the synced table stays read-only to the app.

The app reads and updates a view that joins the synced table to an app-owned decisions table. An
`INSTEAD OF UPDATE` trigger turns each update into a versioned save, records who made it, and refuses
changes to the synced columns. The app needs `SELECT` and `UPDATE` on the view, and nothing on the
synced table or the decisions table.

The example is a supermarket's head-office planners approving, adjusting or rejecting flagged store
orders. Rename the schema, tables and columns to suit your data.

## Files

| File | What it does |
|---|---|
| `sql/01_owner_role.sql` | A shared `NOLOGIN` owner role for the objects, with read access to the synced table |
| `sql/02_decisions_and_view.sql` | The decisions table, the view the app reads and updates, and the app's grants |
| `sql/03_save_trigger.sql` | The trigger that makes the view editable |
| `sql/04_decision_log.sql` | Optional: a log of every decision, which the app can read but not change |
| `sql/05_hand_over.sql` | Hands the objects to the owner role, where the SQL editor can't switch roles |
| `sql/06_save.sql` | The app's save: one transaction that sets the user, then updates the view |
| `app/save-decision.ts` | The same save with node-postgres, telling a stale save from a changed forecast |

## Before you start

- A Lakebase project with a synced table. The example uses `forecast.store_orders_synced`, keyed on
  `recommendation_id`.
- A Databricks App with Lakebase [added as a database resource](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/lakebase).
  This creates a Postgres role for the app, named after the **App ID** on the app's overview page.
  Replace `<app-service-principal-id>` in the SQL with it.

## Set-up

In the Lakebase SQL editor (**Lakebase Postgres → your project → SQL Editor**):

1. Run `01_owner_role.sql` as yourself.
2. Run `SET ROLE replenishment_owner;`, then `02`, `03` and `04`.
3. Where the editor can't switch roles, as in workspaces with private networking, run `02`, `03` and
   `04` as yourself instead, then `05_hand_over.sql`.

The app then saves with `06_save.sql`, or `app/save-decision.ts`, for each decision.

## Adapting it

- Keep the version and every value the user was shown in the save's `WHERE` clause. That is what stops
  a second user overwriting the first, and a decision being saved against a quantity that has changed.
- When a column is added to the view, add it to the trigger's list of synced columns too. An update to
  a column missing from that list is silently ignored.
- `app.user` is whatever the app passes. Take it from the `X-Forwarded-Email` header, refuse to save
  without one, and keep `UPDATE` on the view to the app's role.

Tested as of October 2026 on Databricks AWS, using Lakebase (Postgres 17), triggered incremental synced
tables, and Databricks Apps.

## Libraries

The SQL runs on Lakebase Postgres with nothing to install. `app/save-decision.ts` uses these, which
the app installs:

| Library | Licence |
|---|---|
| [node-postgres (`pg`)](https://github.com/brianc/node-postgres) | MIT |
| [`@types/pg`](https://github.com/DefinitelyTyped/DefinitelyTyped) | MIT |

## Licence

© 2026 Databricks, Inc. Released under the Databricks License. See `LICENSE` and `NOTICE`.

This is example code, not supported by Databricks. For questions or bugs, open a GitHub issue.
