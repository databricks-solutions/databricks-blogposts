// The app's save (sql/06_save.sql) with node-postgres. One transaction tells the trigger who is
// saving, then updates the view with the version and quantity the user was shown. When no row
// comes back, a second read says why, so the app can tell the user what to do.
import type { Pool } from 'pg';

export interface DecisionInput {
  decision: 'approved' | 'adjusted' | 'rejected';
  approvedQty: number | null;
  note: string | null;
  /** The version the user opened (0 for an undecided order). */
  version: number;
  /** The recommended quantity the user was shown. */
  recommendedQtySeen: number;
}

export type SaveResult =
  | { saved: true; version: number }
  | { saved: false; reason: 'not_found' | 'saved_by_someone_else' | 'forecast_changed' };

/** `user` must come from the X-Forwarded-Email header that Databricks Apps adds, never from the request body. */
export async function saveDecision(pool: Pool, user: string, recommendationId: string, input: DecisionInput): Promise<SaveResult> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query("SELECT set_config('app.user', $1, true)", [user]);
    const saved = await client.query<{ version: number }>(
      `UPDATE replenishment.order_review
       SET decision = $2, approved_qty = $3, note = $4
       WHERE recommendation_id = $1 AND version = $5 AND recommended_qty = $6
       RETURNING version`,
      [recommendationId, input.decision, input.approvedQty, input.note, input.version, input.recommendedQtySeen],
    );
    if (saved.rows.length > 0) {
      await client.query('COMMIT');
      return { saved: true, version: saved.rows[0].version };
    }
    // No row back: the order has gone, someone else saved first, or the forecast changed it.
    const current = await client.query<{ version: number }>(
      'SELECT version FROM replenishment.order_review WHERE recommendation_id = $1',
      [recommendationId],
    );
    await client.query('ROLLBACK');
    if (current.rows.length === 0) return { saved: false, reason: 'not_found' };
    return { saved: false, reason: current.rows[0].version !== input.version ? 'saved_by_someone_else' : 'forecast_changed' };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
}
