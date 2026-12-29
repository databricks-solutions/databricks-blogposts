-- The app's save, for each decision. Both statements run in one transaction: app.user only lasts
-- until the transaction ends. No row back means the order changed since the user opened it.
BEGIN;
-- for the trigger: who is saving ($1 = the signed-in
-- user's email; each statement numbers its own parameters)
SELECT set_config('app.user', $1, true);
-- the save ($1 = the order, $2-$4 = the decision,
-- $5 and $6 = the version and quantity the planner saw)
UPDATE replenishment.order_review
SET decision = $2, approved_qty = $3, note = $4
WHERE recommendation_id = $1 AND version = $5 AND recommended_qty = $6
RETURNING version;
COMMIT;
