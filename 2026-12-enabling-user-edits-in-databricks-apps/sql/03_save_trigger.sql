-- Makes the view editable. An UPDATE on replenishment.order_review becomes a save into the
-- decisions table, applied only on top of the version the user opened; otherwise nothing is
-- written and the UPDATE reports no row. Refuses changes to the synced columns (42501) and any
-- save that doesn't set app.user (28000). The list of synced columns must match the view's: a
-- column missing from it is silently ignored on update.
CREATE OR REPLACE FUNCTION replenishment.save_order_decision() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, replenishment AS $$
DECLARE
  who text := nullif(current_setting('app.user', true), '');
BEGIN
  IF who IS NULL THEN
    RAISE EXCEPTION 'app.user is not set' USING ERRCODE = '28000';
  END IF;
  IF (NEW.recommendation_id, NEW.store_id, NEW.sku, NEW.product_name, NEW.delivery_date,
      NEW.recommended_qty, NEW.flagged, NEW.flag_reason)
     IS DISTINCT FROM (OLD.recommendation_id, OLD.store_id, OLD.sku, OLD.product_name,
      OLD.delivery_date, OLD.recommended_qty, OLD.flagged, OLD.flag_reason) THEN
    RAISE EXCEPTION 'the forecast''s columns are read-only' USING ERRCODE = '42501';
  END IF;

  INSERT INTO replenishment.order_decisions AS d
    (recommendation_id, decision, approved_qty, note, recommended_qty_seen, decided_by)
  VALUES (OLD.recommendation_id, NEW.decision, NEW.approved_qty, NEW.note, OLD.recommended_qty, who)
  ON CONFLICT (recommendation_id) DO UPDATE
  SET decision = excluded.decision, approved_qty = excluded.approved_qty, note = excluded.note,
      recommended_qty_seen = excluded.recommended_qty_seen,
      version = d.version + 1, decided_by = excluded.decided_by, decided_at = now()
  WHERE d.version = OLD.version
  RETURNING d.version, d.decided_by, d.decided_at INTO NEW.version, NEW.decided_by, NEW.decided_at;

  IF NOT FOUND THEN
    RETURN NULL;  -- someone else saved first, so the UPDATE reports no row
  END IF;
  RETURN NEW;
END $$;

CREATE OR REPLACE TRIGGER save_order_decision
  INSTEAD OF UPDATE ON replenishment.order_review
  FOR EACH ROW EXECUTE FUNCTION replenishment.save_order_decision();
