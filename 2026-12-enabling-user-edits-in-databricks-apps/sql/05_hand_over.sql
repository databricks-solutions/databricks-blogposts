-- For SQL editors that can't switch to the owner role (the Limited SQL Editor in workspaces with
-- private networking): run 02-04 as yourself, then this. The schema goes first, because an
-- object's new owner needs CREATE on its schema. Leave out the last two lines if you skipped 04.
ALTER SCHEMA replenishment OWNER TO replenishment_owner;
ALTER TABLE replenishment.order_decisions OWNER TO replenishment_owner;
ALTER VIEW replenishment.order_review OWNER TO replenishment_owner;
ALTER FUNCTION replenishment.save_order_decision() OWNER TO replenishment_owner;
ALTER TABLE replenishment.order_decision_log OWNER TO replenishment_owner;
ALTER FUNCTION replenishment.log_order_decision() OWNER TO replenishment_owner;
