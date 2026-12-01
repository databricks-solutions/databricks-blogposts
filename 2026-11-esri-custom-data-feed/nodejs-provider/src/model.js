/**
 * model.js
 * Databricks Custom Data Provider Model
 *
 * Implements ArcGIS Custom Data Feed (CDF 12.0) interface for Databricks:
 *   getData(req, callback) — query features
 *   editData(req, editData) — add/update/delete features (async, Lakebase only)
 *   authorize(req) — user authentication (async)
 *   getMetadata() — idField + inputCrs for the CDF runtime
 *
 * Two backends:
 *   Lakehouse (Databricks SQL) — read-only, large-scale
 *   Lakebase (PostgreSQL + PostGIS) — read+write, low-latency
 *
 * Routing: if req.params.lakebaseHost is set → Lakebase, otherwise → Lakehouse.
 */

// Load the provider's .env (explicit path: the CDF runtime's working directory isn't the provider directory). Only the
// lines above its first [SECTION] are env vars; [SECTION]s are workspace profiles, read by workspaceResolver. Variables
// already set in the environment win.
try {
  const text = require('fs').readFileSync(require('path').join(__dirname, '..', '.env'), 'utf8');
  const vars = require('dotenv').parse(require('./modules/workspaceResolver').envVarsPart(text));
  for (const [k, v] of Object.entries(vars)) if (!(k in process.env)) process.env[k] = v;
} catch (e) { /* no .env, or dotenv not available */ }

const {
  translateToGeoJSON,
  runtimeRejectsFalsyIds,
  buildSqlQuery,
  generateFiltersApplied,
  getExtentFromGeoJson,
  getWorldExtent,
  getAuditLogger,
  getGeometryFieldExpression,
  resolveGeometryFormat,
  validateIdentifier,
  validateFieldName,
  parseMinScale,
} = require('./modules');
const { getPool, shutdownPool } = require('./modules/connectionPool');
const { getLakebasePool, shutdownLakebasePools } = require('./modules/lakebasePool');
const { buildInsertSql, buildUpdateSql, buildDeleteSql } = require('./modules/editSql');
const { buildLakebaseSelectSql } = require('./modules/lakebaseQuery');
const { resolveWorkspace } = require('./modules/workspaceResolver');

// Table name validation: must be catalog.schema.table or just a table name
const TABLE_NAME_PATTERN = /^[a-zA-Z0-9_]+(\.[a-zA-Z0-9_]+){0,2}$/;

// Configuration from environment variables
// Per-table settings (tableName, geometryColumn, idField, srid, maxRecordCount)
// are configured per-service via createService, not here.
const config = {
  databricks: {
    serverHostname: process.env.DATABRICKS_SERVER_HOSTNAME,
    httpPath: process.env.DATABRICKS_HTTP_PATH,
    accessToken: process.env.DATABRICKS_ACCESS_TOKEN,
    srid: parseInt(process.env.DATABRICKS_SRID) || 4326,
    maxRecordCount: parseInt(process.env.DATABRICKS_MAX_RECORD_COUNT) || 2000,
    queryTimeout: parseInt(process.env.DATABRICKS_QUERY_TIMEOUT) || 120000, // 2 minutes default
    // CloudFetch downloads large results from presigned cloud-storage URLs, which ArcGIS hosts often can't reach.
    // In @databricks/sql 1.12.0 a failed download (e.g. 403) is caught for the request, but the driver's other
    // concurrent downloads reject unhandled and Node exits the whole CDF process. Off by default: results come back
    // inline over the warehouse connection. Set DATABRICKS_USE_CLOUDFETCH=true only where the host can reach storage.
    useCloudFetch: /^(1|true|yes)$/i.test(process.env.DATABRICKS_USE_CLOUDFETCH || ''),
    // Feature-tile queries (resultType=tile) are cancelled after this many ms; 0 disables. ArcGIS Server doesn't pass a
    // browser's abort through to the CDF, so an abandoned tile otherwise runs to the session STATEMENT_TIMEOUT (default
    // 2 min) while holding a pool connection. Tiles are a drawing sample, so failing one fast is the better trade.
    // Fail-safe like maxReturnIds: an unparseable value ("", "30s") must not silently disable the timeout.
    tileQueryTimeout: (() => {
      const raw = process.env.DATABRICKS_TILE_QUERY_TIMEOUT;
      if (raw === undefined) return 30000;
      const n = Number(raw);
      if (raw.trim() !== '' && Number.isInteger(n) && n >= 0) return n;
      console.warn(`[CDF] Invalid DATABRICKS_TILE_QUERY_TIMEOUT="${raw}"; using default 30000 (milliseconds; 0 disables).`);
      return 30000;
    })(),
    // returnIdsOnly must return ALL matching object ids (clients page through them), so it carries no row limit.
    // On a huge table an unbounded ids-only query can return millions of ids inline (seen: 1.95M ids / ~559 MB RSS),
    // which — now that CloudFetch is off — all lands in the CDF process and can exhaust its memory. This is a hard
    // ceiling: the query fetches at most this many ids, and if the result would exceed it the request ERRORS (rather
    // than silently returning a truncated, wrong id set) telling the caller to narrow the query or raise the limit.
    // Set DATABRICKS_MAX_RETURN_IDS to the largest id set this box's memory can hold; 0 disables the ceiling.
    // Fail safe: a malformed value (NaN, negative) falls back to the default rather than silently disabling the
    // ceiling (fail-open), which would reintroduce the very OOM risk this guards against.
    maxReturnIds: (() => {
      const raw = process.env.DATABRICKS_MAX_RETURN_IDS;
      if (raw === undefined || raw.trim() === '') return 500000; // unset or blank: the default (Number(' ') is 0 = disabled)
      const n = Number(raw.trim()); // not parseInt: it read "1e6" as 1 and "30s" as 30, with no warning
      if (!Number.isInteger(n) || n < 0) {
        console.warn(`[CDF] Invalid DATABRICKS_MAX_RETURN_IDS="${raw}"; using default 500000 (a non-negative integer; 0 disables the ceiling).`);
        return 500000;
      }
      return n;
    })(),
    // returnDistinctValues has no page LIMIT either: the runtime dedupes, so the query returns one row per matching
    // table row. Its own, larger safety cap (a category list on a big table legitimately returns many rows) so an
    // unbounded distinct can't pull a whole huge table into the process. Same fail-safe parse; 0 disables.
    maxDistinctRows: (() => {
      const raw = process.env.DATABRICKS_MAX_DISTINCT_ROWS;
      if (raw === undefined || raw.trim() === '') return 1000000; // unset or blank: the default (Number(' ') is 0 = disabled)
      const n = Number(raw.trim()); // not parseInt: it read "1e6" as 1 and "30s" as 30, with no warning
      if (!Number.isInteger(n) || n < 0) {
        console.warn(`[CDF] Invalid DATABRICKS_MAX_DISTINCT_ROWS="${raw}"; using default 1000000 (a non-negative integer; 0 disables the cap).`);
        return 1000000;
      }
      return n;
    })()
  }
};

/**
 * returnIdsOnly / returnDistinctValues matched more rows than the ceiling: a 400 the client can act on.
 */
// Client IP for audit logs. For service-level applyEdits (Map Viewer, ArcGIS Pro) the CDF runtime passes a copy of
// the request, and reading req.ip / req.connection on it throws "TypeError: Illegal invocation" (seen live: every
// Map Viewer edit failed with 401 "Illegal invocation"). Never let the audit lookup fail the request.
function clientIp(req) {
  try { return req.ip || req.connection?.remoteAddress || 'unknown'; } catch { return 'unknown'; }
}

function tooManyRowsError(distinct, ceiling) {
  const err = new Error(
    (distinct
      ? `returnDistinctValues matched more than the configured maximum of ${ceiling} rows. `
      : `returnIdsOnly matched more than the configured maximum of ${ceiling} object ids. `) +
    `Narrow the request with where / time / geometry filters, or raise the ` +
    `${distinct ? 'DATABRICKS_MAX_DISTINCT_ROWS' : 'DATABRICKS_MAX_RETURN_IDS'} ` +
    `environment variable on the server (set it to 0 to disable the ceiling).`
  );
  err.code = 400; // client should narrow the query — a 4xx, not a generic server error
  return err;
}

/**
 * Edit attributes keyed the way Postgres sees them: unquoted identifiers fold to lowercase, and the idField and
 * geometry column are lowercased to match, so a client sending OBJECTID (the configured spelling) still hits objectid.
 */
function lowerKeys(attributes) {
  const out = {};
  for (const [k, v] of Object.entries(attributes || {})) out[k.toLowerCase()] = v;
  return out;
}

/**
 * applyEdits `deletes` arrives the way the REST parameter does: a single id (number), a comma-separated string
 * ("1,2,3"), sometimes bracketed ("[1,2]"), or an array. Treating only arrays as lists silently dropped every
 * delete sent by Pro, Field Maps and the JS SDK. Returns an array of trimmed, non-empty ids.
 */
function normalizeDeleteIds(raw) {
  if (raw === undefined || raw === null || raw === '') return [];
  let parts = raw;
  if (!Array.isArray(raw)) {
    const str = String(raw).trim();
    // A JSON array string ('[1,2]' or '["1","2"]'); otherwise a comma-separated list.
    if (str.startsWith('[')) { try { const a = JSON.parse(str); if (Array.isArray(a)) parts = a; } catch (e) { /* not JSON */ } }
    if (!Array.isArray(parts)) parts = str.replace(/^\[|\]$/g, '').split(',');
  }
  // Drop empty entries: Number('') and Number(null) are 0, which would otherwise delete the row with id 0.
  return parts.filter((v) => v !== null && v !== undefined && String(v).trim() !== '').map((v) => (typeof v === 'string' ? v.trim() : v));
}

// ArcGIS OBJECTIDs travel as JavaScript numbers, which can't hold integers above 2^53 - 1 exactly: 9007199254740993
// arrives as 9007199254740992. Editing with such an id would hit whichever row owns the rounded value, so edits refuse it.
function unsafeIdMessage(idField, id) {
  return `${idField}=${id} is above 2^53 - 1 (9007199254740991), so ArcGIS can't carry it exactly and the edit could hit the wrong row. Publish the layer with a unique integer idField below that limit.`;
}

// Options for every executeStatement call, so none of them can fall back to the driver's CloudFetch default.
// Per statement on purpose: in 1.12.0 the DBSQLClient constructor ignores a config argument.
function statementOptions() {
  return {
    runAsync: true,
    queryTimeout: config.databricks.queryTimeout,
    useCloudFetch: config.databricks.useCloudFetch
  };
}

// The ArcGIS CDF publish wizard makes EVERY declared service parameter required, so a
// Lakehouse service still has to put something in the Lakebase-only fields (and vice-versa).
// Publishers type a placeholder to get past the form; treat these as "not provided" so the
// value is ignored. Crucially, a placeholder in lakebaseHost must NOT flip routing to Lakebase.
// Sentinels (case-insensitive, after trimming): empty/whitespace, a run of dashes (-, --, ---),
// na, n/a, none.
const PARAM_SENTINEL_RE = /^(?:[\s-]*|na|n\/a|none)$/i;
function cleanParam(value) {
  if (value === undefined || value === null) return undefined;
  const trimmed = String(value).trim();
  return PARAM_SENTINEL_RE.test(trimmed) ? undefined : trimmed;
}

// Editing is opt-in per service. cdconfig's provider-level editingEnabled turns editData on for EVERY service of this
// provider, and the publish form tells publishers to enter '-' for read-only, which normalizeServiceParams turns into
// unset. So only an explicit true allows edits (and advertises editable fields); unset, '-' and false don't.
function editingAllowed(params) {
  return String(params.editingEnabled ?? '').trim().toLowerCase() === 'true';
}

// Service parameters that may legitimately be "not applicable" for the chosen backend.
const SERVICE_PARAM_KEYS = [
  'workspace', 'warehouseHttpPath', 'tableName', 'geometryColumn', 'idField',
  'geometryFormat', 'timeColumn', 'lakebaseHost', 'lakebasePort', 'lakebaseDatabase',
  'lakebaseSchema', 'lakebaseTable', 'maxRecordCount', 'srid', 'editingEnabled', 'minScale',
];

// supportedQueryFormats is deliberately never set: the runtime default 'JSON,geojson,PBF' applies, so clients get PBF
// feature tiles. Verified on the 12.1.0 CDF runtime: quantized PBF tiles carry a correct transform and render the same
// features as JSON in Map Viewer and the JS SDK, at roughly 3-9x smaller payloads. (v1.1.3-1.1.4 dropped PBF after
// large layers drew blank in Map Viewer; that was the provider's own Web Mercator tile-geometry bug, fixed in v1.1.3,
// not the runtime.) If it's ever needed again: the runtime's joi allow-list only accepts 'JSON' or 'JSON,geojson' —
// a string containing PBF fails validation and 500s the metadata request.

// Normalize sentinel placeholders to "absent" on req.params, so a '-' typed into an
// inapplicable-but-required publish field behaves exactly like leaving it blank would.
// minScale is a display hint: a malformed value is logged once and ignored rather than failing the service.
const warnedMinScale = new Set();
function minScaleFor(req, logger) {
  try {
    return parseMinScale(req.params.minScale);
  } catch (e) {
    const key = `${req.params.tableName}|${req.params.minScale}`;
    if (!warnedMinScale.has(key)) { warnedMinScale.add(key); logger.warn(`${req.params.tableName}: ${e.message}; ignoring it`); }
    return null;
  }
}

function normalizeServiceParams(req) {
  if (!req || !req.params) return;
  for (const key of SERVICE_PARAM_KEYS) {
    if (Object.prototype.hasOwnProperty.call(req.params, key)) {
      const cleaned = cleanParam(req.params[key]);
      if (cleaned === undefined) delete req.params[key];
      else req.params[key] = cleaned;
    }
  }
}

// Resolve the workspace + warehouse for a given service request.
// Throws with a clear message if neither a profile nor env-default is configured.
function resolveLakehouseTarget(req) {
  const workspaceConfig = resolveWorkspace(req.params.workspace);
  const httpPath = req.params.warehouseHttpPath || process.env.DATABRICKS_HTTP_PATH;
  if (!httpPath) {
    throw new Error(
      'No SQL warehouse configured. Set req.params.warehouseHttpPath on the service or DATABRICKS_HTTP_PATH env var.'
    );
  }
  return { workspaceConfig, httpPath };
}

// Initialize audit logger
const auditLogger = getAuditLogger();

// Sequence for request ids in log lines. Each request copies its own id: reading the shared counter after an await
// labelled lines with whichever request arrived last (seen live: one 'Query N' mixing several requests' lines).
let requestSeq = 0;

// Layer extent for metadata responses, per table. ST_Envelope_Agg is a full-table aggregate, so on a multi-billion-row
// table it runs for minutes and every metadata request (ArcGIS asks after each restart) piled one more onto the
// warehouse and onto the connection pool. Computed once, cached; if it doesn't finish inside the wait budget it's
// cancelled, the metadata advertises a whole-world extent for 4326/Web Mercator tables (otherwise none), and the table is
// remembered as too big to try again for a while. Concurrent cold-cache callers share one in-flight query (see
// getLayerExtent) so a burst of metadata requests doesn't fire N full scans.
const EXTENT_CACHE_MS = parseInt(process.env.CDF_EXTENT_CACHE_MS) || 24 * 3600 * 1000;
const EXTENT_WAIT_MS = parseInt(process.env.CDF_EXTENT_WAIT_MS) || 10000;
const EXTENT_RETRY_MS = parseInt(process.env.CDF_EXTENT_RETRY_MS) || 3600 * 1000;
const EXTENT_ERROR_RETRY_MS = parseInt(process.env.CDF_EXTENT_ERROR_RETRY_MS) || 60 * 1000;
const EXTENT_TIMED_OUT = Symbol("extent-timed-out");
// The time extent (min/max of the time column) is usually answered from file statistics in a few seconds, but on a
// very large table it can take longer than the metadata wait. Then the metadata goes out without it and the query keeps
// running in the background (capped here), filling the cache for the next metadata request.
const TIME_EXTENT_BG_MS = parseInt(process.env.CDF_TIME_EXTENT_BG_MS) || 120 * 1000;
const extentCache = new Map();    // key -> { extent: object|null, at: ms, ttl: ms }
const extentInFlight = new Map(); // key -> Promise<{ extent, unknown }> — in-flight compute, de-dupes concurrent callers
const warnedNoTimeColumn = new Set(); // tables already warned about having no timeColumn (once per process)
const warnedWorldExtent = new Set(); // tables already warned about advertising the world-extent fallback
// Lakebase date/timestamp columns per table, so edits can turn Esri epoch-ms dates into timestamps (see editSql.js).
const DATE_COLUMNS_TTL_MS = 10 * 60 * 1000;
const dateColumnsCache = new Map(); // `${host}|${database}|${schema}.${table}` -> { cols: Set<string>, at: ms }

/**
 * Lowercase names of a Lakebase table's date and timestamp columns, cached for 10 minutes. A failed lookup (for example
 * no access to information_schema) logs a warning and returns an empty set, so edits behave as before.
 */
async function lakebaseDateColumns(pool, lakebaseConfig, schema, table, logger) {
  const key = `${lakebaseConfig.host}|${lakebaseConfig.database}|${schema}.${table}`.toLowerCase();
  const hit = dateColumnsCache.get(key);
  if (hit && Date.now() - hit.at < DATE_COLUMNS_TTL_MS) return hit.cols;
  try {
    const r = await pool.query(
      `SELECT column_name FROM information_schema.columns
        WHERE table_schema = $1 AND table_name = $2
          AND data_type IN ('date', 'timestamp without time zone', 'timestamp with time zone')`,
      [schema.toLowerCase(), table.toLowerCase()]);
    const cols = new Set((r.rows || []).map((row) => String(row.column_name).toLowerCase()));
    dateColumnsCache.set(key, { cols, at: Date.now() });
    return cols;
  } catch (error) {
    logger?.warn?.(`Could not read date columns of ${schema}.${table} (dates in edits are passed as sent): ${error.message}`);
    return new Set();
  }
}
// Request parameters that say nothing about which features to return: output format, auth, JSONP, cache-busters, and
// the layer-info-only returnUpdates (refresh extent/time) and returnAdvancedSymbols. The runtime gives getData the same
// params for layer info and /query, so a /query carrying only these is answered as metadata (as bare ?f=json always was).
const NON_QUERY_PARAMS = new Set(["f", "token", "callback", "_", "_ts", "returnUpdates", "returnAdvancedSymbols"]);

// [min,max] epoch-ms from the time-extent query rows, or null if the table is empty / the column is all-NULL /
// values are non-finite. Guard against SQL NULL first: an empty table or all-NULL column makes min/max return NULL,
// and Number(null) === 0 would otherwise surface as a bogus [0, 0] (1970) time extent.
function timeRowsToRange(rows) {
  if (!rows || !rows.length) return null;
  const { t0, t1 } = rows[0];
  if (t0 == null || t1 == null) return null;
  const n0 = Number(t0), n1 = Number(t1);
  return Number.isFinite(n0) && Number.isFinite(n1) ? [n0, n1] : null;
}

// Graceful shutdown: release pooled connections on process exit
// Guard with try/catch — CDF runtime manages process lifecycle
try {
  process.on('SIGTERM', async () => {
    console.log('Received SIGTERM, shutting down connection pools...');
    await Promise.allSettled([shutdownPool(), shutdownLakebasePools()]);
  });
  process.on('SIGINT', async () => {
    console.log('Received SIGINT, shutting down connection pools...');
    await Promise.allSettled([shutdownPool(), shutdownLakebasePools()]);
  });
} catch (e) { /* signal handlers may not be available in CDF runtime */ }

/**
 * Model class - CDF runtime injects {logger} in the constructor.
 * The logger routes to ArcGIS Server's log system when deployed.
 */
class Model {
  constructor({ logger } = {}) {
    this.logger = logger || console;

    this.logger.info('Databricks Custom Data Provider initialized');
    this.logger.info(`  User auth: ${process.env.ENABLE_USER_AUTH === 'true' ? 'ENABLED' : 'disabled'}`);
    this.logger.info(`  Simple auth: ${process.env.ENABLE_SIMPLE_AUTH === 'true' ? 'ENABLED (testing only)' : 'disabled'}`);
    this.logger.info(`  Audit log: ${process.env.ENABLE_AUDIT_LOG === 'true' ? 'ENABLED' : 'disabled'}`);
    this.logger.info('  Lakehouse pools: lazily created per (workspace, warehouse) on first use');
  }

  /**
   * authorize() — Called by CDF runtime before getData() and editData().
   * Supports both calling conventions:
   *   11.4: authorize(req, callback) — callback(err, authorized)
   *   12.0: async authorize(req) — return to allow, throw to deny
   *
   * @param {object} req - Request object with user information
   * @param {function} [callback] - Optional callback for 11.4 compat
   */
  async authorize(req, callback) {
    try {
      const enableUserAuth = process.env.ENABLE_USER_AUTH === 'true';
      const enableSimpleAuth = process.env.ENABLE_SIMPLE_AUTH === 'true';

      // If no authentication is enabled, allow all requests
      if (!enableUserAuth && !enableSimpleAuth) {
        if (typeof callback === 'function') return callback(null, true);
        return;
      }

      // Read lazily and defensively: for service-level applyEdits (Map Viewer, ArcGIS Pro) the CDF runtime hands
      // authorize() a copy of the request, and touching req.ip / req.connection on that copy throws
      // "TypeError: Illegal invocation", which the runtime reports as a 401 on every edit.
      const ipAddress = clientIp(req);

      // Simple token authentication (for development/testing)
      if (enableSimpleAuth) {
        const authHeader = req.headers?.authorization;
        const expectedToken = process.env.SIMPLE_AUTH_TOKEN;

        if (!authHeader || !authHeader.startsWith('Bearer ')) {
          auditLogger.logAuthFailure('anonymous', 'simple_token', ipAddress, 'Missing or invalid authorization header');
          const err = new Error('Authorization required. Use: Authorization: Bearer <token>');
          if (typeof callback === 'function') return callback(err, false);
          throw err;
        }

        const token = authHeader.substring(7);
        if (token !== expectedToken) {
          auditLogger.logAuthFailure('anonymous', 'simple_token', ipAddress, 'Invalid token');
          const err = new Error('Invalid authentication token');
          if (typeof callback === 'function') return callback(err, false);
          throw err;
        }

        auditLogger.logAuthSuccess('simple_token_user', 'simple_token', ipAddress);
        if (typeof callback === 'function') return callback(null, true);
        return;
      }

      // ArcGIS user authentication (production)
      if (enableUserAuth) {
        const user = req._user;
        if (!user || !user.username) {
          auditLogger.logAuthFailure('anonymous', 'arcgis', ipAddress, 'No user information from ArcGIS');
          const err = new Error('User authentication required');
          if (typeof callback === 'function') return callback(err, false);
          throw err;
        }
        auditLogger.logAuthSuccess(user.username, 'arcgis', ipAddress);
        if (typeof callback === 'function') return callback(null, true);
        return;
      }
    } catch (err) {
      if (typeof callback === 'function') return callback(err, false);
      throw err;
    }
  }

  /**
   * Resolve the layer extent for a metadata request: serve a fresh value from the cache if one is valid, otherwise
   * compute it (de-duping concurrent cold-cache callers so a burst of metadata requests shares a single query).
   * Always resolves to { extent, unknown } — never rejects — so callers can serve metadata either way. `unknown` means
   * the extent query timed out or failed (as opposed to answering "no geometries"), so the bounds aren't known.
   */
  async getLayerExtent(pool, cacheKey, geomExpression, sourceConfig, requestCounter) {
    const cached = extentCache.get(cacheKey);
    if (cached && Date.now() - cached.at < cached.ttl) {
      return { extent: cached.extent, unknown: Boolean(cached.unknown) };
    }
    let inflight = extentInFlight.get(cacheKey);
    if (!inflight) {
      inflight = this._computeLayerExtent(pool, cacheKey, geomExpression, sourceConfig, requestCounter)
        .finally(() => extentInFlight.delete(cacheKey));
      extentInFlight.set(cacheKey, inflight);
    }
    return inflight;
  }

  /**
   * Resolve the layer's time extent ([startMs, endMs] of the time column) for timeInfo.timeExtent. Without it, clients
   * like Map Viewer have no range for a time slider and request every time at once — on a multi-year table each tile
   * then pulls every year, which is slow and saturates the CDF runtime. Same cache / de-dupe / time box as the spatial
   * extent; resolves to [start, end] or null, never rejects.
   */
  async getLayerTimeExtent(pool, cacheKey, sourceConfig, requestCounter) {
    const cached = extentCache.get(cacheKey);
    if (cached && Date.now() - cached.at < cached.ttl) {
      return cached.extent;
    }
    let inflight = extentInFlight.get(cacheKey);
    if (!inflight) {
      inflight = this._computeLayerTimeExtent(pool, cacheKey, sourceConfig, requestCounter)
        .finally(() => extentInFlight.delete(cacheKey));
      extentInFlight.set(cacheKey, inflight);
    }
    return inflight;
  }

  // Detached, best-effort cleanup of an extent operation and its borrowed connection. Deliberately fire-and-forget:
  // each of cancel()/close() is a warehouse round-trip, and awaiting them inline put two round-trips on the metadata
  // response's critical path on every extent timeout (10 s budget + 2 round-trips per extent, twice, sequentially).
  // The connection is destroyed — never recycled — when its state is unknown: close() failed, or the statement never
  // even opened (a failed open leaves the session suspect, mirroring getData's destroy-on-query-failure).
  _releaseExtentConnection(pool, conn, op, cancel, forceDestroy) {
    (async () => {
      let cancelFailed = false;
      if (cancel && op) {
        try { await op.cancel(); } catch (e) { cancelFailed = true; } // the aggregate may still be running
      }
      let clean = !forceDestroy && !cancelFailed;
      if (op) {
        try { await op.close(); } catch (e) { clean = false; }
      }
      if (conn) {
        try { pool.release(conn, { destroy: !clean }); } catch (e) { /* best-effort */ }
      }
    })();
  }

  // SQL for [min,max] of the time column as epoch-ms BIGINTs. CAST to TIMESTAMP so DATE and TIMESTAMP both work;
  // min/max is usually answered from Delta file statistics, so it's cheap even on huge tables.
  _timeExtentQuery(sourceConfig) {
    const col = validateFieldName(sourceConfig.timeColumn);
    return `
      SELECT CAST(unix_millis(CAST(min(${col}) AS TIMESTAMP)) AS BIGINT) AS t0,
             CAST(unix_millis(CAST(max(${col}) AS TIMESTAMP)) AS BIGINT) AS t1
      FROM ${sourceConfig.tableName}
    `;
  }

  async _computeLayerTimeExtent(pool, cacheKey, sourceConfig, requestCounter) {
    let timer;
    // Assigned by `work` as each stage materializes; the timeout path must clean up whatever exists by then.
    const handles = {};
    try {
      // Build the query (validateFieldName) inside the try: a bad timeColumn should degrade to a negative cache + null
      // like a SQL error, not throw out of this "never rejects" method and 500 every metadata request forever.
      const timeQuery = this._timeExtentQuery(sourceConfig);
      // A dedicated borrowed connection, never the request's: the time extent runs in PARALLEL with the spatial extent
      // (one session can't host both statements), and no live operation may ride the request's connection when
      // getData releases it back to the pool. The ENTIRE path — borrow, statement open, fetch — races the wait budget
      // (see _computeLayerExtent): a queued borrow or a slow session open can never push the metadata response past
      // EXTENT_WAIT_MS. `work` resolves when the statement is OPEN, returning a WRAPPER around the fetch promise —
      // never the promise itself (an async function ADOPTS a returned promise, which would make `work` settle only
      // when the fetch settles and leave a stuck fetch uncancellable past the budget).
      const work = (async () => {
        handles.conn = await pool.acquire();
        handles.op = await handles.conn.session.executeStatement(timeQuery, statementOptions());
        const fetchP = handles.op.fetchAll();
        fetchP.catch(() => {}); // see _computeLayerExtent: a cancelled op's pending fetch rejects later
        return { fetchP };
      })();
      const timedOut = new Promise((resolve) => { timer = setTimeout(() => resolve(EXTENT_TIMED_OUT), EXTENT_WAIT_MS); });
      const opened = await Promise.race([work, timedOut]);
      // Stage 2 only if the borrow/open made it inside the budget; then the fetch races whatever budget is left.
      const rows = opened === EXTENT_TIMED_OUT
        ? EXTENT_TIMED_OUT
        : await Promise.race([opened.fetchP, timedOut]);
      if (rows === EXTENT_TIMED_OUT) {
        // Too slow for the metadata budget — stop WAITING, not running: the min/max keeps going in the background on
        // its own dedicated connection (cancelling and re-running the identical query would waste its head start).
        // This covers both "still borrowing" and "fetch too slow": the background continuation waits for `work` to
        // settle (a queued borrow resolves or rejects within the pool's acquire timeout, so it can't hang), applies
        // the background cap, and releases whatever materialized — never a duplicate query. The negative cache
        // entry keeps concurrent/follow-up metadata requests from each spawning their own query — stamped NOW and
        // given the full background cap, so it stays valid for the entire background window.
        this.logger.warn(`Query ${requestCounter}: time extent of ${sourceConfig.tableName} not ready in ${EXTENT_WAIT_MS} ms — letting it finish in the background on its own connection (cap ${Math.round(TIME_EXTENT_BG_MS / 1000)} s)`);
        extentCache.set(cacheKey, { extent: null, at: Date.now(), ttl: TIME_EXTENT_BG_MS + EXTENT_WAIT_MS });
        this._finishTimeExtentInBackground(pool, work, handles, cacheKey, sourceConfig);
        return null;
      }
      const range = timeRowsToRange(rows);
      extentCache.set(cacheKey, { extent: range, at: Date.now(), ttl: EXTENT_CACHE_MS });
      this._releaseExtentConnection(pool, handles.conn, handles.op, false);
      return range;
    } catch (error) {
      this.logger.warn(`Query ${requestCounter}: Failed to calculate time extent for ${sourceConfig.tableName}: ${error.message}`);
      extentCache.set(cacheKey, { extent: null, at: Date.now(), ttl: EXTENT_ERROR_RETRY_MS });
      // If the statement never opened, the session's state is unknown — destroy instead of recycle.
      this._releaseExtentConnection(pool, handles.conn, handles.op, false, !handles.op);
      return null;
    } finally {
      clearTimeout(timer);
    }
  }

  // Background continuation of a slow time extent on its OWN borrowed connection: waits for the borrow/open to
  // settle, then keeps waiting on the already-running min/max (no duplicate query) up to TIME_EXTENT_BG_MS, writes
  // whatever lands to the cache, and always releases the connection. Detached from the metadata response's path.
  _finishTimeExtentInBackground(pool, work, handles, cacheKey, sourceConfig) {
    let timer;
    (async () => {
      // If the statement never even opened, the session's state is unknown — destroy rather than recycle.
      const release = (cancel) => this._releaseExtentConnection(pool, handles.conn, handles.op, cancel, !handles.op);
      try {
        const cap = new Promise((resolve) => { timer = setTimeout(() => resolve(EXTENT_TIMED_OUT), TIME_EXTENT_BG_MS); });
        const opened = await Promise.race([work, cap]);
        if (opened === EXTENT_TIMED_OUT) {
          // Gave up while STILL borrowing/opening — there is usually no op to cancel yet. `work` settles at
          // statement-open (a queued borrow resolves or rejects within the pool's acquire timeout, so it can't hang),
          // and the detached cleanup then cancels whatever materialized — a late borrow can never leak its connection
          // or run an orphaned query to completion.
          // Never got a connection/statement = pool contention, not a slow query: retry soon (as the spatial extent does).
          const ttl = handles.op ? EXTENT_RETRY_MS : EXTENT_ERROR_RETRY_MS;
          extentCache.set(cacheKey, { extent: null, at: Date.now(), ttl });
          this.logger.warn(`time extent of ${sourceConfig.tableName} gave up after ${Math.round(TIME_EXTENT_BG_MS / 1000)} s; retry in ${Math.round(ttl / 60000)} min`);
          work.catch(() => {}).then(() => release(true));
          return;
        }
        const rows = await Promise.race([opened.fetchP, cap]); // fetch vs whatever is left of the cap
        if (rows === EXTENT_TIMED_OUT) {
          let cancelFailed = false;
          try { await handles.op.cancel(); } catch (e) { cancelFailed = true; } // the min/max may still be running
          extentCache.set(cacheKey, { extent: null, at: Date.now(), ttl: EXTENT_RETRY_MS });
          this.logger.warn(`time extent of ${sourceConfig.tableName} gave up after ${Math.round(TIME_EXTENT_BG_MS / 1000)} s; retry in ${Math.round(EXTENT_RETRY_MS / 60000)} min`);
          this._releaseExtentConnection(pool, handles.conn, handles.op, false, cancelFailed);
          return;
        }
        extentCache.set(cacheKey, { extent: timeRowsToRange(rows), at: Date.now(), ttl: EXTENT_CACHE_MS });
        release(false);
      } catch (e) {
        extentCache.set(cacheKey, { extent: null, at: Date.now(), ttl: EXTENT_ERROR_RETRY_MS });
        this.logger.warn(`background time extent of ${sourceConfig.tableName} failed: ${e.message}`);
        release(false);
      } finally {
        if (timer) clearTimeout(timer);
      }
    })();
  }

  /**
   * Run the full-table ST_Envelope_Agg on its own borrowed connection, time-boxed by EXTENT_WAIT_MS. Caches the
   * result (long TTL), a timeout (medium TTL — "too big"), or an error (short TTL — often transient) so none
   * re-runs on every metadata request. The connection is borrowed rather than the request's so this runs in
   * PARALLEL with the time extent (see getData), and so a timed-out operation never rides the request's
   * connection when getData releases it. The ENTIRE path — borrow, statement open, fetch — races the wait budget:
   * the borrow used to sit outside the box, so under pool saturation a queued acquire stalled the metadata
   * response for the pool's full 30 s acquisition timeout (all while the request held its own connection, letting
   * a cold-cache burst pin every pool slot). Inside the box, a cold metadata response is bounded by
   * EXTENT_WAIT_MS no matter what the pool is doing.
   */
  async _computeLayerExtent(pool, cacheKey, geomExpression, sourceConfig, requestCounter) {
    // ST_Envelope_Agg computes the bounding box in a single aggregate pass
    const extentQuery = `
      SELECT ST_AsGeoJSON(ST_Envelope_Agg(${geomExpression})) AS extent
      FROM ${sourceConfig.tableName}
    `;
    let timer;
    // Assigned by `work` as each stage materializes; the timeout path cleans up whatever exists by then.
    const handles = {};
    try {
      // `work` resolves when the statement is OPEN — it returns a WRAPPER around the fetch promise, not the promise
      // itself: an async function returning a promise ADOPTS it, so `return fetchP` would make `work` settle only
      // when the fetch settles, and a timeout during statement-open would then wait out the entire (uncapped) scan
      // before cancelling. The wrapper keeps a stuck fetch cancellable at statement-open.
      const work = (async () => {
        handles.conn = await pool.acquire();
        if (handles.abandoned) return null; // budget expired while queued — don't open the statement at all
        handles.op = await handles.conn.session.executeStatement(extentQuery, statementOptions());
        // Promise.race doesn't cancel the loser. Once we cancel() a timed-out operation, the still-pending fetchAll()
        // rejects in the real @databricks/sql driver — attach a sink so that rejection isn't unhandled (which would
        // crash the process on Node >= 15). The test stub resolves it artificially, so this guard is only exercised live.
        const fetchP = handles.op.fetchAll();
        fetchP.catch(() => {});
        return { fetchP };
      })();
      const timedOut = new Promise((resolve) => { timer = setTimeout(() => resolve(EXTENT_TIMED_OUT), EXTENT_WAIT_MS); });
      const opened = await Promise.race([work, timedOut]);
      const extentRows = opened === EXTENT_TIMED_OUT
        ? EXTENT_TIMED_OUT
        : await Promise.race([opened.fetchP, timedOut]); // fetch vs whatever is left of the budget
      if (extentRows === EXTENT_TIMED_OUT) {
        this.logger.warn(`Query ${requestCounter}: extent of ${sourceConfig.tableName} not ready in ${EXTENT_WAIT_MS} ms — cancelling in the background; serving metadata without the computed extent (retry in ${Math.round(EXTENT_RETRY_MS / 60000)} min)`);
        // A slow FETCH means the table genuinely may be too big — retry in 1 h. But if the budget expired while still
        // BORROWING/opening, the table itself was never the problem (pool contention is transient) — retry in a minute.
        const timedOutWhileOpening = !handles.op;
        extentCache.set(cacheKey, {
          extent: null,
          unknown: true, // not computed (vs. computed as empty): metadata advertises a world extent meanwhile
          at: Date.now(),
          ttl: timedOutWhileOpening ? EXTENT_ERROR_RETRY_MS : EXTENT_RETRY_MS,
        });
        // Cancel off the critical path: this used to await cancel() + close() (two warehouse round-trips) before the
        // metadata response could go out. If the budget expired while STILL borrowing/opening, `work` settles later (at
        // statement-open — a queued borrow resolves or rejects within the pool's acquire timeout, so it can't hang;
        // it skips opening the statement entirely when the borrow itself was late) and the detached cleanup then
        // cancels/releases whatever materialized — a late borrow can never leak its connection.
        handles.abandoned = true;
        if (handles.op) {
          this._releaseExtentConnection(pool, handles.conn, handles.op, true);
        } else {
          work.catch(() => {}).then(() => this._releaseExtentConnection(pool, handles.conn, handles.op, true));
        }
        return { extent: null, unknown: true };
      }
      let extent = null;
      if (extentRows.length > 0 && extentRows[0].extent) {
        extent = getExtentFromGeoJson(JSON.parse(extentRows[0].extent), sourceConfig.dbWKID);
      }
      extentCache.set(cacheKey, { extent, at: Date.now(), ttl: EXTENT_CACHE_MS });
      this._releaseExtentConnection(pool, handles.conn, handles.op, false);
      return { extent, unknown: false };
    } catch (error) {
      this.logger.warn(`Query ${requestCounter}: Failed to calculate extent for ${sourceConfig.tableName}: ${error.message}`);
      // Negatively cache non-timeout failures too (short TTL — they're often transient) so a persistent error doesn't
      // re-run the full-table scan on every metadata request.
      extentCache.set(cacheKey, { extent: null, unknown: true, at: Date.now(), ttl: EXTENT_ERROR_RETRY_MS });
      // If the statement never opened, the session's state is unknown — destroy instead of recycle.
      this._releaseExtentConnection(pool, handles.conn, handles.op, false, !handles.op);
      return { extent: null, unknown: true };
    } finally {
      clearTimeout(timer); // always clear — every path lands here
    }
  }

  /**
   * Main getData method required by ArcGIS Custom Data Feeds
   * Fetches data from Databricks and returns GeoJSON with metadata
   *
   * @param {object} req - Request object with service parameters and query params
   * @param {function} callback - Callback function(error, geojson)
   */
  getData(req, callback) {
    const requestCounter = ++requestSeq;
    req._cdfRequestId = requestCounter;
    normalizeServiceParams(req); // '-', 'na', blanks etc. (publish-form placeholders) => unset

    // Route to Lakebase if this is an editable service
    if (req.params.lakebaseHost) {
      return this.getDataFromLakebase(req, callback);
    }

    // Resolve the workspace + warehouse for this service request.
    // Pool is created lazily on the first call per (workspace, warehouse) pair.
    let lakehouseTarget;
    try {
      lakehouseTarget = resolveLakehouseTarget(req);
    } catch (configError) {
      return callback(configError);
    }

    // Convert boolean strings to actual booleans
    Object.keys(req.query).forEach((key) => {
      const val = (req.query[key] + "").toLowerCase();
      if (val === "true") {
        req.query[key] = true;
      } else if (val === "false") {
        req.query[key] = false;
      }
    });

    const { query: geoserviceParams } = req;
    const { resultRecordCount, returnCountOnly } = geoserviceParams;

    // Extract service parameters (configured when creating Feature Service)
    // Validate user-provided column names to prevent SQL injection
    const rawGeometryColumn = req.params.geometryColumn || 'geometry';
    const rawIdField = req.params.idField || 'id';

    try {
      if (req.params.geometryColumn) validateIdentifier(rawGeometryColumn);
      if (req.params.idField) validateIdentifier(rawIdField);
    } catch (validationError) {
      this.logger.error(`Input validation failed: ${validationError.message}`);
      return callback(validationError);
    }

    const sourceConfig = {
      tableName: req.params.tableName,
      geometryColumn: rawGeometryColumn,
      geometryFormat: req.params.geometryFormat || null, // Optional: 'WKT' | 'WKB' | 'GEOJSON' | 'GEOMETRY'
      idField: rawIdField,
      timeColumn: req.params.timeColumn || null,
      dbWKID: parseInt(req.params.srid) || config.databricks.srid || 4326,
      maxRecordCountPerPage: parseInt(req.params.maxRecordCount) || config.databricks.maxRecordCount || 2000,
      minScale: minScaleFor(req, this.logger),
      name: req.params.tableName ? req.params.tableName.split('.').pop() : 'DatabricksLayer',
      description: `Databricks table: ${req.params.tableName}`
    };

    // Validate table name format to prevent SQL injection via misconfiguration
    if (!sourceConfig.tableName || !TABLE_NAME_PATTERN.test(sourceConfig.tableName)) {
      this.logger.error(`Invalid table name format: ${sourceConfig.tableName}`);
      return callback(new Error(`Invalid table name format: expected catalog.schema.table`));
    }

    // Check if this is a metadata-only request. Transport parameters don't count: on a secured or federated server
    // Map Viewer and the JS SDK send layer info as ?f=json&token=..., which used to be treated as a data request
    // (a full page fetched, no extent computed, the runtime deriving the extent from those rows).
    const isMetadataRequest = Object.keys(geoserviceParams).every((k) => NON_QUERY_PARAMS.has(k));

    // Set fetch size (1 for metadata, capped to configured max for data)
    const fetchSize = isMetadataRequest
      ? 1
      : Math.min(
          parseInt(resultRecordCount) || sourceConfig.maxRecordCountPerPage,
          sourceConfig.maxRecordCountPerPage
        );

    // Use connection pool (works with serverless and classic SQL warehouses)
    const pool = getPool(lakehouseTarget.workspaceConfig, lakehouseTarget.httpPath, {
      min: parseInt(process.env.DATABRICKS_POOL_MIN) || 2,
      max: parseInt(process.env.DATABRICKS_POOL_MAX) || 10,
      idleTimeout: 60000,
      connectionTimeout: 30000,
    });
    let connection = null;

    this.logger.info(`Query ${requestCounter}: Acquiring connection from pool ${pool.poolLabel()}...`);

    // A client that gives up (Map Viewer drops tiles on every pan and zoom) closes the response. Cancel its SQL and
    // free the connection instead of finishing work nobody will read, and skip queued requests whose client is gone.
    // `close` also fires after a normal response, hence the writableEnded check.
    const res = req.res;
    let clientGone = false;
    let onClientGone = null;
    const markClientGone = () => {
      if (clientGone || !res || res.writableEnded) return;
      clientGone = true;
      this.logger.info(`Query ${requestCounter}: client went away`);
      if (onClientGone) onClientGone();
    };
    if (res && typeof res.once === 'function') res.once('close', markClientGone);
    const stopWatchingClient = () => { if (res && typeof res.off === 'function') res.off('close', markClientGone); };
    // Answer exactly once: a callback that throws (e.g. writing to a dead socket) must not trigger a second callback
    // from the catch below.
    let responded = false;
    const respond = (err, data) => {
      if (responded) return;
      responded = true;
      try { callback(err, data); } catch (e) { this.logger.error(`Query ${requestCounter}: response callback threw: ${e.message}`); }
    };
    const isTile = String(geoserviceParams.resultType || '').toLowerCase() === 'tile';

    // Acquire connection and execute query
    pool.acquire()
      .then(async (conn) => {
        connection = conn;
        let queryOperation;
        let queryFailed = false;
        let cancelReason = null; // set when we cancel the statement ourselves (client gone, tile timeout)
        let cancelP = null;      // resolves true if that cancel succeeded

        if (clientGone) {
          stopWatchingClient();
          pool.release(connection);
          this.logger.info(`Query ${requestCounter}: client went away while queued; not running it`);
          return respond(new Error('Client closed the request'));
        }

        try {
          this.logger.info(`Query ${requestCounter}: Using pooled connection ${connection.id}`);

          // Resolve geometry format: uses explicit config, name hints, or
          // probes DESCRIBE TABLE once and caches for the process lifetime.
          const resolvedFormat = await resolveGeometryFormat(
            sourceConfig.tableName,
            sourceConfig.geometryColumn,
            sourceConfig.geometryFormat,
            async (sql) => {
              const op = await connection.session.executeStatement(sql, statementOptions());
              const rows = await op.fetchAll();
              await op.close();
              return rows;
            }
          );

          // Build SQL query using helper module
          const sqlQuery = buildSqlQuery(
            geoserviceParams,
            sourceConfig.idField,
            sourceConfig.geometryColumn,
            sourceConfig.tableName,
            sourceConfig.dbWKID,
            fetchSize,
            resolvedFormat,
            sourceConfig.timeColumn,
            config.databricks.maxReturnIds,
            config.databricks.maxDistinctRows
          );

          // The time and objectIds filters come after the (long) geometry filter, so a plain prefix hid them; log the
          // start plus the tail so the time window always shows.
          this.logger.info(`Query ${requestCounter}: ${sqlQuery.length > 400 ? `${sqlQuery.substring(0, 160)} … ${sqlQuery.slice(-240)}` : sqlQuery}`);

          // Calculate extent for metadata requests (cached, time-boxed, de-duped — see getLayerExtent)
          if (isMetadataRequest && !sourceConfig.timeColumn && !warnedNoTimeColumn.has(sourceConfig.tableName)) {
            warnedNoTimeColumn.add(sourceConfig.tableName);
            this.logger.warn(`${sourceConfig.tableName}: no timeColumn configured — the layer isn't time-enabled, so clients (Map Viewer) request every date in each tile. Set timeColumn for any table with more than one record per place over time.`);
          }
          let dbExtent = null;
          let extentUnknown = false; // the extent query timed out or failed, so we don't know the table's bounds
          // timeInfo goes out on every response; outside metadata requests use whatever is cached, never compute
          const timeKey = `${pool.poolLabel()}|${sourceConfig.tableName}|time|${sourceConfig.timeColumn}`;
          const cachedTime = sourceConfig.timeColumn ? extentCache.get(timeKey) : null;
          let dbTimeExtent = cachedTime && Date.now() - cachedTime.at < cachedTime.ttl ? cachedTime.extent : null;
          if (isMetadataRequest) {
            // Handle all geometry formats (WKT, WKB, GeoJSON, native GEOMETRY)
            const geomExpression = getGeometryFieldExpression(sourceConfig.geometryColumn, sourceConfig.dbWKID, resolvedFormat);
            // Key by connection identity (workspace|warehouse) so a same-named table in another workspace sharing this
            // process can't collide and serve the wrong extent (or inherit the wrong negative cache).
            const cacheKey = `${pool.poolLabel()}|${sourceConfig.tableName}|${geomExpression}|${sourceConfig.dbWKID}`;
            // Both extents run in PARALLEL, each on its own borrowed connection. They used to run sequentially on
            // the request's single connection (one session can't host both statements): two 10 s budgets stacked to
            // 20 s+ on a cold cache, and each timeout added awaited cancel()/close() round-trips before the metadata
            // response could go out (15–21 s observed live). De-duped per cache key, so a burst of cold metadata
            // requests still shares one query per extent — at most one extra connection per extent per table.
            const [layerExtent, computedTimeExtent] = await Promise.all([
              this.getLayerExtent(pool, cacheKey, geomExpression, sourceConfig, requestCounter),
              sourceConfig.timeColumn
                ? this.getLayerTimeExtent(pool, timeKey, sourceConfig, requestCounter)
                : null,
            ]);
            dbExtent = layerExtent.extent;
            extentUnknown = layerExtent.unknown;
            dbTimeExtent = sourceConfig.timeColumn ? computedTimeExtent : dbTimeExtent;
          }

          // Execute main query
          queryOperation = await connection.session.executeStatement(sqlQuery, statementOptions());
          const op = queryOperation;
          const cancelQuery = (reason) => {
            if (cancelP) return;
            cancelReason = reason;
            this.logger.info(`Query ${requestCounter}: cancelling its SQL (${reason})`);
            cancelP = op.cancel().then(() => true, (e) => {
              this.logger.warn(`Query ${requestCounter}: cancel failed: ${e.message}`);
              return false;
            });
          };
          onClientGone = () => cancelQuery('client went away');
          if (clientGone) onClientGone();
          const tileMs = config.databricks.tileQueryTimeout;
          const tileTimer = isTile && tileMs > 0
            ? setTimeout(() => cancelQuery(`tile query over ${Math.round(tileMs / 1000)} s`), tileMs)
            : null;
          let rows;
          try { rows = await queryOperation.fetchAll(); } finally { clearTimeout(tileTimer); }
          if (cancelReason) {
            // fetchAll finished before the cancel took effect; don't build a response for a client that's gone
            throw new Error(`Query cancelled: ${cancelReason}`);
          }
          // The rows are already fetched: a failing close() shouldn't fail the response, but the session's state is
          // unknown, so it is destroyed rather than recycled.
          try { await queryOperation.close(); } catch (e) {
            this.logger.warn(`Query ${requestCounter}: Error closing query operation: ${e.message}`);
            queryFailed = true;
          }
          queryOperation = null;

          this.logger.info(`Query ${requestCounter}: Received ${rows.length} rows`);

          // returnIdsOnly is fetched with LIMIT maxReturnIds + 1 (see buildSqlQuery). If we got the extra row the id
          // set is larger than the ceiling; return an actionable error rather than a silently-truncated (wrong) set.
          const idCeiling = geoserviceParams.returnIdsOnly ? config.databricks.maxReturnIds : config.databricks.maxDistinctRows;
          if ((geoserviceParams.returnIdsOnly || geoserviceParams.returnDistinctValues) && !geoserviceParams.returnCountOnly && idCeiling > 0 && rows.length > idCeiling) {
            this.logger.warn(`Query ${requestCounter}: ${geoserviceParams.returnIdsOnly ? 'returnIdsOnly' : 'returnDistinctValues'} exceeded the ${idCeiling}-row ceiling`);
            return respond(tooManyRowsError(!geoserviceParams.returnIdsOnly, idCeiling));
          }

          // Initialize GeoJSON response
          let geojson = { type: "FeatureCollection", features: [] };

          if (rows.length === 0) {
            return respond(null, geojson);
          }

          // Check if we exceeded transfer limit.
          // SQL fetched fetchSize + 1 rows; the extra row only signals that more
          // pages exist. Compare against fetchSize, not maxRecordCountPerPage —
          // resultRecordCount can request a smaller page. No LIMIT is applied
          // for returnIdsOnly/returnDistinctValues, so skip the pop there.
          const limitApplied =
            !returnCountOnly &&
            !geoserviceParams.returnIdsOnly &&
            !geoserviceParams.returnDistinctValues;
          let exceededTransferLimit = false;
          if (limitApplied && rows.length > fetchSize) {
            exceededTransferLimit = true;
            rows.pop(); // Remove extra row used for detection
          }

          // Build response based on query type
          if (returnCountOnly) {
            geojson.count = Number(rows[0]["count(1)"]);
          } else {
            geojson = translateToGeoJSON(rows, sourceConfig, { dropFalsyIds: !isMetadataRequest && runtimeRejectsFalsyIds() });
          }

          // Add filtersApplied
          geojson.filtersApplied = generateFiltersApplied(
            geoserviceParams,
            sourceConfig.idField,
            sourceConfig.geometryColumn
          );

          // Without an extent the runtime derives one from the few rows in this response (seen live: a single point in
          // Hawaii for a global 28B-row table), and clients zoom there. A world box is merely too wide.
          const worldExtent = !dbExtent && extentUnknown ? getWorldExtent(sourceConfig.dbWKID) : null;
          const worldWarnKey = `${pool.poolLabel()}|${sourceConfig.tableName}`;
          if (worldExtent && !warnedWorldExtent.has(worldWarnKey)) {
            warnedWorldExtent.add(worldWarnKey);
            this.logger.warn(`${sourceConfig.tableName}: extent not available yet — advertising the whole world (WKID ${sourceConfig.dbWKID}) until it computes`);
          }

          // Add metadata
          geojson.metadata = {
            name: sourceConfig.name,
            description: sourceConfig.description,
            geometryType: this.inferGeometryType(rows, sourceConfig.geometryColumn),
            maxRecordCount: sourceConfig.maxRecordCountPerPage,
            ...(sourceConfig.minScale && { minScale: sourceConfig.minScale }),
            exceededTransferLimit,
            idField: sourceConfig.idField,
            inputCrs: sourceConfig.dbWKID,
            fields: this.extractFields(rows, sourceConfig.geometryColumn, sourceConfig.idField),
            ...((dbExtent || worldExtent) && { extent: dbExtent || worldExtent }),
            ...(sourceConfig.timeColumn && {
              timeInfo: {
                startTimeField: sourceConfig.timeColumn,
                endTimeField: null,
                trackIdField: null,
                timeExtent: dbTimeExtent,
                timeReference: null,
                exportOptions: {
                  useTime: true,
                  timeDataCumulative: false
                }
              }
            }),
          };

          // Add CRS information
          geojson.crs = {
            type: `EPSG:${sourceConfig.dbWKID}`,
            properties: { name: `urn:ogc:def:crs:EPSG::${sourceConfig.dbWKID}` },
          };

          const recordCount = geojson.features ? geojson.features.length : (geojson.count || 0);
          this.logger.info(`Query ${requestCounter}: Returning ${recordCount} ${geojson.count ? 'count' : 'features'}`);

          // Log query to audit log
          const username = req._user?.username || 'anonymous';
          const ipAddress = clientIp(req);
          auditLogger.logQuery(username, sourceConfig.tableName, geoserviceParams, recordCount, ipAddress);

          respond(null, geojson);

        } catch (error) {
          if (cancelReason) {
            // our own cancel: the session is fine (destroyed below only if the cancel itself failed)
            this.logger.info(`Query ${requestCounter}: cancelled (${cancelReason})`);
            if (!clientGone) error = new Error(`Tile query cancelled: ${cancelReason}`);
          } else if (clientGone) {
            this.logger.info(`Query ${requestCounter}: ended after the client went away`);
          } else {
            queryFailed = true;
            this.logger.error(`Query ${requestCounter}: Error executing query: ${error.message}`);
          }
          respond(error);
        } finally {
          stopWatchingClient();
          onClientGone = null;
          // wait for our cancel to settle before closing/reusing the session; an uncertain cancel isn't reusable
          if (cancelP && !(await cancelP)) queryFailed = true;
          // Clean up operations independently (not connection - it goes back to pool).
          // The extent operation is opened and closed entirely within getLayerExtent, so it's not handled here.
          if (queryOperation) {
            try { await queryOperation.close(); } catch (e) {
              this.logger.error(`Query ${requestCounter}: Error closing query operation: ${e.message}`);
              queryFailed = true; // session state unknown — don't recycle it
            }
          }

          // Release connection back to pool (reused for next request).
          // On query failure the session may be dead (warehouse restart, network
          // drop) — destroy it instead of recycling so the next request gets a
          // fresh connection.
          if (connection) {
            pool.release(connection, { destroy: queryFailed });
            this.logger.info(
              `Query ${requestCounter}: Connection ${connection.id} ${queryFailed ? 'destroyed after error' : 'released back to pool'}`
            );
          }
        }
      })
      .catch((error) => {
        stopWatchingClient();
        this.logger.error(`Query ${requestCounter}: Error acquiring connection: ${error.message}`);
        respond(error);

        // Ensure connection is released even on acquisition error
        if (connection) {
          pool.release(connection);
        }
      });
  }

  /**
   * Infer geometry type from first row
   */
  inferGeometryType(rows, geometryColumn) {
    if (rows.length === 0 || !rows[0][geometryColumn]) {
      return 'Point';
    }

    try {
      const firstGeom = JSON.parse(rows[0][geometryColumn]);
      // Return GeoJSON type name — CDF FeatureServer handles Esri type mapping
      const validTypes = ['Point', 'MultiPoint', 'LineString', 'MultiLineString', 'Polygon', 'MultiPolygon'];
      return validTypes.includes(firstGeom.type) ? firstGeom.type : 'Point';
    } catch (error) {
      return 'Point';
    }
  }

  /**
   * Extract field definitions from first row
   * @param {object[]} rows - Data rows
   * @param {string} geometryColumn - Geometry column name (excluded from fields)
   * @param {string} idField - ID column name (never editable)
   * @param {boolean} [isEditable=false] - Whether this is an editable service
   */
  extractFields(rows, geometryColumn, idField, isEditable = false) {
    if (rows.length === 0) {
      return [];
    }

    const fields = [];
    const firstRow = rows[0];

    for (const key in firstRow) {
      if (key !== geometryColumn) {
        fields.push({
          name: key,
          type: this.inferFieldType(firstRow[key]),
          alias: key,
          editable: isEditable && key !== idField,
          // Unset, the runtime reports every field as required (nullable: false), and ArcGIS Pro then fills an empty
          // date with 1899-12-30 and an empty number with 0 on insert. Only the id is required.
          nullable: key !== idField
        });
      }
    }

    return fields;
  }

  /**
   * getMetadata() — Required by CDF 12.0 for editable providers.
   * Returns idField and inputCrs so the runtime knows which field is the OBJECTID
   * and what CRS the data is in.
   *
   * Uses the PER-SERVICE idField/srid from req.params when the runtime passes a request,
   * so a service whose idField isn't 'id' (or SRID isn't 4326) is described correctly.
   * Falls back to the defaults when called without a request (older runtime hooks).
   */
  async getMetadata(req) {
    if (req && req.params) normalizeServiceParams(req);
    const idField = req?.params?.idField || 'id';
    return {
      // Lakebase rows come back keyed in lowercase (unquoted Postgres identifiers), so report the same spelling.
      idField: req?.params?.lakebaseHost ? idField.toLowerCase() : idField,
      inputCrs: parseInt(req?.params?.srid) || config.databricks.srid || 4326,
    };
  }

  /**
   * Read data from Lakebase (PostgreSQL + PostGIS) for editable services.
   * Called by getData() when req.params.lakebaseHost is set.
   * Returns identical GeoJSON structure as the Databricks path.
   */
  async getDataFromLakebase(req, callback) {
    const requestCounter = req._cdfRequestId ?? ++requestSeq;
    // Convert boolean strings to actual booleans
    Object.keys(req.query).forEach((key) => {
      const val = (req.query[key] + "").toLowerCase();
      if (val === "true") {
        req.query[key] = true;
      } else if (val === "false") {
        req.query[key] = false;
      }
    });

    const { query: geoserviceParams } = req;
    const { returnCountOnly } = geoserviceParams;

    // Lakebase SQL uses unquoted identifiers, which Postgres folds to lowercase — so result rows are keyed in lowercase.
    // Use that spelling throughout, or an idField configured as "OBJECTID" never matches the returned "objectid".
    const rawGeometryColumn = (req.params.geometryColumn || 'geometry').toLowerCase();
    const rawIdField = (req.params.idField || 'id').toLowerCase();

    try {
      validateIdentifier(rawGeometryColumn);
      validateIdentifier(rawIdField);
    } catch (validationError) {
      this.logger.error(`Input validation failed: ${validationError.message}`);
      return callback(validationError);
    }

    const sourceConfig = {
      lakebaseSchema: req.params.lakebaseSchema || 'public',
      lakebaseTable: req.params.lakebaseTable,
      geometryColumn: rawGeometryColumn,
      idField: rawIdField,
      dbWKID: parseInt(req.params.srid) || config.databricks.srid || 4326,
      maxRecordCountPerPage: parseInt(req.params.maxRecordCount) || config.databricks.maxRecordCount || 2000,
      minScale: minScaleFor(req, this.logger),
      name: req.params.lakebaseTable || 'LakebaseLayer',
      description: `Lakebase table: ${req.params.lakebaseSchema || 'public'}.${req.params.lakebaseTable}`,
    };

    if (!sourceConfig.lakebaseTable) {
      return callback(new Error('lakebaseTable service parameter is required for editable services'));
    }
    if (!req.params.lakebaseDatabase) {
      return callback(new Error('lakebaseDatabase service parameter is required for editable services'));
    }

    let lakebaseConfig;
    try {
      lakebaseConfig = {
        workspaceConfig: resolveWorkspace(req.params.workspace),
        host: req.params.lakebaseHost,
        port: parseInt(req.params.lakebasePort) || 5432,
        database: req.params.lakebaseDatabase,
      };
    } catch (resolveError) {
      this.logger.error(`Workspace resolution failed: ${resolveError.message}`);
      return callback(resolveError);
    }

    let pool;
    try {
      pool = await getLakebasePool(lakebaseConfig);
    } catch (poolError) {
      this.logger.error(`Lakebase pool error: ${poolError.message}`);
      return callback(poolError);
    }

    this.logger.info(`Query ${requestCounter}: Executing Lakebase query...`);

    let sql, params, fetchSize;
    try {
      ({ sql, params, fetchSize } = buildLakebaseSelectSql(geoserviceParams, { ...sourceConfig, maxReturnIds: config.databricks.maxReturnIds }));
    } catch (validationError) {
      this.logger.error(`Query ${requestCounter}: Input validation failed: ${validationError.message}`);
      return callback(validationError);
    }
    this.logger.info(`Query ${requestCounter}: ${sql.length > 400 ? `${sql.substring(0, 160)} … ${sql.slice(-240)}` : sql}`);

    // Exactly one response, and a throwing callback can't re-enter via .catch (a second throw there would be an
    // unhandled rejection, which exits the one Node process serving every service). Same guard as the Lakehouse path.
    let responded = false;
    const respond = (err, data) => {
      if (responded) return;
      responded = true;
      try { callback(err, data); } catch (e) { this.logger.error(`Query ${requestCounter}: response callback threw: ${e.message}`); }
    };

    pool.query(sql, params)
      .then((result) => {
        const rows = result.rows;
        this.logger.info(`Query ${requestCounter}: Lakebase returned ${rows.length} rows`);

        // Same returnIdsOnly ceiling as the Lakehouse path (buildLakebaseSelectSql fetches maxReturnIds + 1).
        // Lakebase pages distinct requests like any other query, so only ids-only needs the ceiling.
        const idCeiling = config.databricks.maxReturnIds;
        if (geoserviceParams.returnIdsOnly && !returnCountOnly && idCeiling > 0 && rows.length > idCeiling) {
          this.logger.warn(`Query ${requestCounter}: returnIdsOnly exceeded the ${idCeiling}-id ceiling`);
          return respond(tooManyRowsError(false, idCeiling));
        }

        let geojson = { type: 'FeatureCollection', features: [] };

        if (rows.length === 0) {
          return respond(null, geojson);
        }

        if (returnCountOnly) {
          geojson.count = Number(rows[0].count);
        } else {
          // Check exceeded transfer limit — compare against fetchSize (the
          // requested page size), not maxRecordCountPerPage. No LIMIT is
          // applied for returnIdsOnly, so skip the pop there.
          let exceededTransferLimit = false;
          if (!geoserviceParams.returnIdsOnly && rows.length > fetchSize) {
            exceededTransferLimit = true;
            rows.pop();
          }

          // Layer info keeps every row (its first feature tells the runtime which field is the id); see translate.js.
          const isMetadataRequest = Object.keys(geoserviceParams).every((k) => NON_QUERY_PARAMS.has(k));
          geojson = translateToGeoJSON(rows, sourceConfig, { dropFalsyIds: !isMetadataRequest && runtimeRejectsFalsyIds() });

          const geometryType = this.inferGeometryType(rows, sourceConfig.geometryColumn);
          // Only a service published with editingEnabled=true advertises editable fields and templates.
          const editable = editingAllowed(req.params);
          const fields = this.extractFields(rows, sourceConfig.geometryColumn, sourceConfig.idField, editable);

          geojson.metadata = {
            name: sourceConfig.name,
            description: sourceConfig.description,
            geometryType,
            maxRecordCount: sourceConfig.maxRecordCountPerPage,
            ...(sourceConfig.minScale && { minScale: sourceConfig.minScale }),
            exceededTransferLimit,
            idField: sourceConfig.idField,
            inputCrs: sourceConfig.dbWKID,
            fields,
            ...(editable && { templates: [this.buildEditTemplate(geometryType, fields, sourceConfig.idField)] }),
          };
        }

        geojson.filtersApplied = generateFiltersApplied(
          geoserviceParams,
          sourceConfig.idField,
          sourceConfig.geometryColumn
        );

        geojson.crs = {
          type: `EPSG:${sourceConfig.dbWKID}`,
          properties: { name: `urn:ogc:def:crs:EPSG::${sourceConfig.dbWKID}` },
        };

        respond(null, geojson);
      })
      .catch((error) => {
        this.logger.error(`Query ${requestCounter}: Lakebase error: ${error.message}`);
        respond(error);
      });
  }

  /**
   * Apply edits (add/update/delete) via Lakebase.
   * Called by CDF 12.0 runtime when editingEnabled is true.
   *
   * CDF 12.0 async pattern: async editData(req, data) → returns result
   *
   * Error codes follow Esri convention:
   *   1003 = operation rolled back
   *   1017 = insert failure
   *   1018 = delete failure
   *   1019 = update failure
   *
   * @param {object} req  - Request with params (lakebaseHost, lakebaseSchema, etc.)
   * @param {object} data - { adds: [...], updates: [...], deletes: [...], rollbackOnFailure: bool }
   * @param {function} [callback] - Optional callback for 11.4 compat: callback(err, result)
   * @returns {Promise<{addResults, updateResults, deleteResults}>}
   */
  async editData(req, data, callback) {
    try {
      normalizeServiceParams(req); // '-', 'na', blanks etc. (publish-form placeholders) => unset
      // Lowercase for the same reason as getDataFromLakebase: RETURNING keys come back folded to lowercase.
      const rawGeometryColumn = (req.params.geometryColumn || 'geometry').toLowerCase();
      const rawIdField = (req.params.idField || 'id').toLowerCase();
      const schema = req.params.lakebaseSchema || 'public';
      const table = req.params.lakebaseTable;
      const srid = parseInt(req.params.srid) || config.databricks.srid || 4326;

      validateIdentifier(rawGeometryColumn);
      validateIdentifier(rawIdField);

      if (!req.params.lakebaseHost) {
        throw new Error('Editing requires lakebaseHost service parameter');
      }
      // Only editingEnabled=true allows edits (see editingAllowed).
      if (!editingAllowed(req.params)) {
        const readOnly = new Error('Editing is not enabled for this service. Set its editingEnabled parameter to true to allow edits.');
        readOnly.code = 400;
        throw readOnly;
      }
      if (!table) {
        throw new Error('Editing requires lakebaseTable service parameter');
      }
      if (!req.params.lakebaseDatabase) {
        throw new Error('Editing requires lakebaseDatabase service parameter');
      }

      const lakebaseConfig = {
        workspaceConfig: resolveWorkspace(req.params.workspace),
        host: req.params.lakebaseHost,
        port: parseInt(req.params.lakebasePort) || 5432,
        database: req.params.lakebaseDatabase,
      };

      const pool = await getLakebasePool(lakebaseConfig);
      const dateColumns = await lakebaseDateColumns(pool, lakebaseConfig, schema, table, this.logger);

      const adds = data.adds || [];
      const updates = data.updates || [];
      const deletes = normalizeDeleteIds(data.deletes);
      const rollbackOnFailure = data.rollbackOnFailure === true ||
        data.rollbackOnFailure === 'true';

      this.logger.info(`Edit: ${adds.length} adds, ${updates.length} updates, ${deletes.length} deletes (rollback=${rollbackOnFailure})`);

      const addResults = [];
      const updateResults = [];
      const deleteResults = [];

      // Use a dedicated client for transaction support
      const client = rollbackOnFailure ? await pool.connect() : null;
      let clientBroken = null;
      const query = client
        ? (sql, params) => client.query(sql, params)
        : (sql, params) => pool.query(sql, params);

      try {
        if (client) {
          await client.query('BEGIN');
        }

        // Process adds
        for (const feature of adds) {
          try {
            const attributes = lowerKeys(feature.attributes || feature.properties);
            const geometry = feature.geometry || null;
            const { sql, params } = buildInsertSql(schema, table, attributes, geometry, rawGeometryColumn, rawIdField, srid, dateColumns);
            const result = await query(sql, params);
            const newId = result.rows[0] && result.rows[0][rawIdField];
            if (newId === undefined || newId === null) throw new Error(`INSERT returned no ${rawIdField}`);
            if (!Number.isSafeInteger(Number(newId))) {
              // Its id can't be reported exactly, so undo the insert (exact id as a text parameter) and report the
              // failure: a committed row reported as failed would be duplicated by the client's retry.
              await query(`DELETE FROM ${schema}.${table} WHERE ${rawIdField} = $1`, [String(newId)]);
              addResults.push({ success: false, error: { code: 1017, description: unsafeIdMessage(rawIdField, newId) } });
              continue;
            }
            addResults.push({ objectId: Number(newId), success: true });
          } catch (error) {
            this.logger.error(`Edit add failed: ${error.message}`);
            addResults.push({ success: false, error: { code: 1017, description: error.message } });
          }
        }

        // Process updates
        for (const feature of updates) {
          try {
            const attributes = lowerKeys(feature.attributes || feature.properties);
            const geometry = feature.geometry || null;
            const oid = Number(attributes[rawIdField]);
            if (!Number.isInteger(oid)) {
              updateResults.push({ success: false, error: { code: 1019, description: `Update needs an integer ${rawIdField}; got ${JSON.stringify(attributes[rawIdField])}` } });
              continue;
            }
            if (!Number.isSafeInteger(oid)) {
              updateResults.push({ objectId: oid, success: false, error: { code: 1019, description: unsafeIdMessage(rawIdField, oid) } });
              continue;
            }
            const { sql, params } = buildUpdateSql(schema, table, attributes, geometry, rawGeometryColumn, rawIdField, srid, dateColumns);
            const result = await query(sql, params);
            if (result.rowCount === 0) {
              updateResults.push({ objectId: oid, success: false, error: { code: 1019, description: `Feature with ${rawIdField}=${oid} not found` } });
            } else {
              updateResults.push({ objectId: oid, success: true });
            }
          } catch (error) {
            this.logger.error(`Edit update failed: ${error.message}`);
            const oid = Number(lowerKeys(feature.attributes || feature.properties)[rawIdField]);
            updateResults.push({ objectId: oid, success: false, error: { code: 1019, description: error.message } });
          }
        }

        // Process deletes — uses RETURNING to identify which rows were actually deleted
        // Results are written at each id's REQUEST index: clients pair deleteResults[i] with deletes[i]. Malformed and
        // unsafe (above 2^53 - 1) ids fail on their own and never reach the DELETE.
        const pending = []; // { i, id } for the ids that go into the DELETE
        deletes.forEach((raw, i) => {
          const id = Number(raw);
          if (!Number.isInteger(id)) {
            deleteResults[i] = { success: false, error: { code: 1018, description: `Invalid ${rawIdField} ${JSON.stringify(raw)}: not an integer` } };
          } else if (!Number.isSafeInteger(id)) {
            deleteResults[i] = { objectId: id, success: false, error: { code: 1018, description: unsafeIdMessage(rawIdField, raw) } };
          } else {
            pending.push({ i, id });
          }
        });
        if (pending.length > 0) {
          try {
            const { sql, params } = buildDeleteSql(schema, table, rawIdField, pending.map((p) => p.id));
            const result = await query(sql, params);
            const deletedIds = new Set(result.rows.map(r => Number(r[rawIdField])));
            for (const { i, id } of pending) {
              deleteResults[i] = deletedIds.has(id)
                ? { objectId: id, success: true }
                : { objectId: id, success: false, error: { code: 1018, description: `Feature with ${rawIdField}=${id} not found` } };
            }
          } catch (error) {
            this.logger.error(`Edit delete failed: ${error.message}`);
            for (const { i, id } of pending) {
              deleteResults[i] = { objectId: id, success: false, error: { code: 1018, description: error.message } };
            }
          }
        }

        // Handle rollbackOnFailure
        if (client) {
          const hasFailure = [...addResults, ...updateResults, ...deleteResults].some(r => !r.success);
          if (hasFailure) {
            await client.query('ROLLBACK');
            this.logger.warn('Edit rolled back due to failure(s)');
            // Rows that succeeded become 1003 (rolled back); the row that failed keeps its real error, or the client
            // can only show "rolled back" with no reason.
            const rollbackError = { code: 1003, description: 'Operation rolled back' };
            const roll = (r) => (r.success ? { ...r, success: false, error: rollbackError } : r);
            addResults.forEach((r, i) => { addResults[i] = roll(r); });
            updateResults.forEach((r, i) => { updateResults[i] = roll(r); });
            deleteResults.forEach((r, i) => { deleteResults[i] = roll(r); });
          } else {
            await client.query('COMMIT');
          }
        }

        const result = { addResults, updateResults, deleteResults };

        this.logger.info(`Edit complete: ${addResults.length} added, ${updateResults.length} updated, ${deleteResults.length} deleted`);

        // Log edit to audit
        const username = req._user?.username || 'anonymous';
        const ipAddress = clientIp(req);
        auditLogger.log('EDIT', {
          username,
          table: `${schema}.${table}`,
          adds: addResults.length,
          updates: updateResults.length,
          deletes: deleteResults.length,
          ipAddress,
        });

        if (typeof callback === 'function') return callback(null, result);
        return result;
      } catch (error) {
        if (client) {
          try { await client.query('ROLLBACK'); } catch (e) { clientBroken = e; } // dead or still in a transaction
        }
        this.logger.error(`Edit error: ${error.message}`);
        if (typeof callback === 'function') return callback(error);
        throw error;
      } finally {
        if (client) {
          client.release(clientBroken || undefined); // an Error discards the client instead of recycling it
        }
      }
    } catch (err) {
      if (typeof callback === 'function') return callback(err);
      throw err;
    }
  }

  /**
   * Build an editing template for ArcGIS clients (Pro, JS API Editor widget).
   * Templates define the drawing tool and default attribute values.
   */
  buildEditTemplate(geometryType, fields, idField) {
    const drawingToolMap = {
      Point: 'esriFeatureEditToolPoint',
      MultiPoint: 'esriFeatureEditToolPoint',
      LineString: 'esriFeatureEditToolLine',
      MultiLineString: 'esriFeatureEditToolLine',
      Polygon: 'esriFeatureEditToolPolygon',
      MultiPolygon: 'esriFeatureEditToolPolygon',
    };

    const prototype = {};
    for (const field of fields) {
      if (field.name !== idField) {
        prototype[field.name] = null;
      }
    }

    return {
      name: 'New Feature',
      drawingTool: drawingToolMap[geometryType] || 'esriFeatureEditToolPoint',
      prototype: { attributes: prototype },
    };
  }

  /**
   * Infer Esri field type from JavaScript value
   */
  inferFieldType(value) {
    if (value === null || value === undefined) {
      return 'esriFieldTypeString';
    }

    const jsType = typeof value;

    if (jsType === 'number') {
      return Number.isInteger(value) ? 'esriFieldTypeInteger' : 'esriFieldTypeDouble';
    } else if (jsType === 'boolean') {
      return 'esriFieldTypeInteger';
    } else if (value instanceof Date) {
      return 'esriFieldTypeDate';
    } else {
      return 'esriFieldTypeString';
    }
  }
}

module.exports = Model;
module.exports._extentCache = extentCache; // tests reset it between cases
module.exports._dateColumnsCache = dateColumnsCache; // tests reset it between cases
module.exports._config = config; // tests check the env parsing
