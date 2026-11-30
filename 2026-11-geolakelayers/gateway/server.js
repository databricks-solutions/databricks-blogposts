/*
  server.js — Databricks feature gateway for ArcGIS Experience Builder

  One process serves:
    /databricks/rest/services/<catalog.schema.table>/FeatureServer/0   any UC table as an ArcGIS layer (Koop)
    /api/catalog        tables the caller can see that the gateway can serve (geometry + integer id)
    /api/whoami         who the Databricks front door says is calling
    /api/spec/<table>   geometry/id the gateway resolved for a table
    /api/catalogs       catalogs the caller can see (widget settings)
    /api/warehouses     allow-listed warehouses the caller can use (widget settings)
    /api/optimize       write a map-optimized copy of a table (console), job status at /api/optimize/<id>
    /auth/handoff       popup page that hands the signed-in user's token to an allowed origin
    /                   GeoLakeLayers console (public/, built from console/)
    /api/info           gateway status and the workspace directory (console)
    /ogc/<service>/...  OGC API – Features (ogc/), services defined at /api/ogc (console)

  Every request has already been authenticated by the Databricks Apps front door. A request may name a
  warehouse (X-Databricks-Warehouse); only ALLOWED_WAREHOUSES (plus the bound one) are accepted. Queries run as the
  calling user (forwarded token, app user_api_scopes ["sql"]); set USE_OBO=false to run as the app.
  CORS is limited to ALLOWED_ORIGINS (comma-separated) instead of Koop's default "*".
*/

const path = require('path')
const os = require('os')
const v8 = require('v8')
const express = require('express')
const crypto = require('crypto')
const cors = require('cors')
const Koop = require('@koopjs/koop-core')

const provider = require('./provider')
const Model = require('./provider/model')
const connectionManager = require('./provider/connection')
const layerSpec = require('./provider/spec')
const { createOverrideStore, validateOverride, OverrideError } = require('./lib/overrides')
const { sendExplained, explain } = require('./lib/errors')
const access = require('./lib/access')
const { isTransientNetworkError, PLAIN, THREE_PART, list, parseDirectory, requestedCatalogs: scopedCatalogs, obo, selfOrigin, consoleOnly, normalizeOrigin, handoffPage } = require('./lib/http')
const { listingSql } = require('./lib/listing')

// Origins compare exactly, so a trailing slash or a stray space in the setting would never match
const allowedOrigins = list(process.env.ALLOWED_ORIGINS).map(normalizeOrigin).filter(Boolean)
// Catalogs to list: empty means every catalog the signed-in user can see, minus the excluded ones
const catalogs = list(process.env.CATALOGS)
const excludeCatalogs = list(process.env.EXCLUDE_CATALOGS === undefined ? 'system,samples,hive_metastore,__databricks_internal' : process.env.EXCLUDE_CATALOGS)
const catalogScope = catalogs.length ? catalogs.join(', ') : 'all catalogs you can see'

const koop = new Koop({ logLevel: process.env.LOG_LEVEL || 'info', disableCors: true })
const app = koop.server

// Console-only routes: refuse CORS preflights before the cors middleware below answers them
app.use('/api/optimize', consoleOnly('Optimize can only be started from the GeoLakeLayers console'))
app.use('/api/overrides', consoleOnly('Layer overrides can only be changed from the GeoLakeLayers console'))
app.use('/api/ogc', consoleOnly('OGC services can only be changed from the GeoLakeLayers console'))
app.use('/api/token', consoleOnly('A token can only be copied from the GeoLakeLayers console'))
app.use(cors({
  origin: (origin, cb) => cb(null, !origin || allowedOrigins.includes(origin)),
  methods: ['GET', 'POST'],
  allowedHeaders: ['authorization', 'content-type', 'x-databricks-warehouse'],
  exposedHeaders: ['Content-Crs'],
  // Every gateway request carries Authorization, so each new URL needs a preflight; browsers cache one per URL
  // for at most this long (Chrome caps it at 2 h), so a map panning back over the same tiles skips it
  maxAge: 7200
}))
// Lets an allowed page's PerformanceResourceTiming split a slow request into waiting in the browser and waiting
// on the gateway (without it, cross-origin timings read 0)
app.use((req, res, next) => {
  const origin = req.headers.origin
  if (origin && allowedOrigins.includes(origin)) res.setHeader('Timing-Allow-Origin', origin)
  next()
})

// Warehouses apps may use. The widget picks one per request (X-Databricks-Warehouse); anything not on
// this list is refused, so a page can't move queries onto a bigger warehouse. Default: the bound one.
const defaultWarehouse = process.env.DATABRICKS_WAREHOUSE_ID || ''
// Allowed warehouses may include Lakehouse//RT ones (recognized by type): reads go there, metadata and writes
// to the bound warehouse, which has to be a regular one
const allowedWarehouses = list(process.env.ALLOWED_WAREHOUSES).concat(defaultWarehouse ? [defaultWarehouse] : [])
  .filter((v, i, a) => a.indexOf(v) === i)

app.use((req, res, next) => {
  const requested = String(req.headers['x-databricks-warehouse'] || '').trim()
  if (!requested) return next()
  if (!/^[a-f0-9]{8,32}$/i.test(requested) || !allowedWarehouses.includes(requested)) {
    return res.status(403).json({ error: { code: 403, message: `Warehouse ${requested.slice(0, 32)} is not allowed on this gateway` } })
  }
  req.warehouseId = requested
  next()
})

// Requests being answered right now, for the console's load gauge
let inFlight = 0
app.use((req, res, next) => {
  if (req.path === '/api/load') return next()
  inFlight++
  res.once('close', () => { inFlight-- })
  next()
})

// Editing: off unless EDITING=true (bundle variable `editing`). Apps turn it on per layer in the widget.
const editingEnabled = process.env.EDITING === 'true'
const edits = require('./edits')

app.post('/databricks/rest/services/:id/FeatureServer/:layer/applyEdits', async (req, res) => {
  const fail = (code, message) => res.status(code === 403 ? 403 : 200).json({ error: { code, message, details: [] } })
  if (!editingEnabled) return fail(403, 'Editing is turned off on this gateway')
  // Edits run as the caller, so only allow-listed apps (or the gateway's own pages) may send them. Browsers
  // always send Origin on cross-site POSTs, so a form post from another site is refused here. (The Apps
  // front door strips Authorization before the request reaches the app, so it can't be checked.)
  const self = `https://${req.headers['x-forwarded-host'] || req.headers.host}`
  const origin = req.headers.origin
  if (!origin || (origin !== self && !allowedOrigins.includes(origin))) return fail(403, 'Edits are accepted only from allow-listed apps')
  const table = req.params.id
  if (!/^[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+$/.test(table)) return fail(400, 'catalog.schema.table expected')
  req.glProtocol = 'esri'
  try {
    const who = layerSpec.whoOf(obo(req))
    const spec = await layerSpec.resolveSpec(table, sql => runSql(req, sql), who)
    if (!edits.editableSpec(spec)) return fail(400, `${table} can't be edited through the gateway (needs an integer id column; map-optimized copies are read-only)`)
    const columns = layerSpec.describeColumns(await runSql(req, `DESCRIBE ${table}`))
    const body = req.body || {}
    const plan = edits.planEdits({
      table, spec, columns,
      adds: edits.parseList(body.adds),
      updates: edits.parseList(body.updates),
      deletes: edits.parseList(body.deletes)
    })
    const { results, changed } = await edits.applyPlan(plan, (sql, params) => runSql(req, sql, 120, params), explain)
    // Make the next map refresh read the table again
    if (changed) Model.forgetTable(table)
    res.json(results)
  } catch (err) {
    const e = explain(err)
    fail(e.status, e.message)
  }
})

// OGC API – Features: named sets of tables defined in the console and kept in a Unity Catalog table
// (OGC_SERVICES_TABLE, '-' = off). Same caller token, warehouse allow-list and caches as the Esri layers.
const ogc = require('./ogc')
const ogcTable = list(process.env.OGC_SERVICES_TABLE)[0] || null
const ogcStore = ogcTable ? ogc.createStore({
  table: ogcTable,
  // A warehouse the request names wins over the service's engine, as for the service's reads
  run: (req, sql, params, warehouse) => runSql(Object.assign(Object.create(req), { glProtocol: 'ogc' }), sql, 60, params, req.warehouseId || warehouse),
  obo,
  allowed: w => allowedWarehouses.includes(w)
}) : null
const ogcDeps = {
  model: Model,
  preflight: (req, res, action, name) => refusedByPreflight(req, res, action, name),
  store: ogcStore,
  obo,
  selfOrigin,
  defaultLimit: parseInt(process.env.OGC_DEFAULT_LIMIT) || 100,
  maxLimit: Math.min(parseInt(process.env.OGC_MAX_LIMIT) || Infinity, parseInt(process.env.MAX_ROWS) || 10000),
  // Each service picks its engine; one that's no longer allowed falls back to the bound warehouse
  allowedWarehouses
}
app.use('/ogc', ogc.ogcRouter(ogcDeps))
app.use('/api/ogc', ogc.consoleApi(ogcDeps))

koop.register(provider)

// The console's built assets have a content hash in their names, so they never change: cache them for a year.
// Pages (and the demos, which aren't hashed) revalidate, so a deploy shows up on reload
const HASHED_ASSETS = path.join(__dirname, 'public', 'assets') + path.sep
app.use(express.static(path.join(__dirname, 'public'), {
  setHeaders: (res, file) => {
    if (file.startsWith(HASHED_ASSETS)) res.set('Cache-Control', 'max-age=31536000, immutable')
    else if (file.endsWith('.html')) res.set('Cache-Control', 'no-cache')
  }
}))

app.get('/health', (req, res) => res.json({ status: 'ok' }))

// Other GeoLakeLayers gateways (one per workspace), so authors can pick a workspace instead of pasting a URL.
// DIRECTORY = "name=url;name=url"
const directory = parseDirectory(process.env.DIRECTORY)
const { version } = require('./package.json')

// Everything the console needs to describe this gateway
app.get('/api/info', (req, res) => {
  const host = (process.env.DATABRICKS_HOST || process.env.DATABRICKS_SERVER_HOSTNAME || '').replace(/^https?:\/\//, '').replace(/\/$/, '')
  res.json({
    name: process.env.DATABRICKS_APP_NAME || 'geolakelayers',
    version,
    user: req.headers['x-forwarded-email'] || null,
    workspaceHost: host || null,
    gatewayUrl: `https://${req.headers['x-forwarded-host'] || req.headers.host}`,
    runAs: obo(req) ? 'user' : 'app',
    openTables: layerSpec.openTables(),
    defaultWarehouse: defaultWarehouse || null,
    allowedWarehouses,
    allowedOrigins,
    catalogCap: catalogs,
    excludeCatalogs,
    directory,
    overrides: { enabled: !!overrideStore, table: overridesTable },
    editing: editingEnabled,
    ogc: { enabled: !!ogcStore, table: ogcTable },
    widgetSource: /^https:\/\//.test(process.env.WIDGET_SOURCE || '') ? process.env.WIDGET_SOURCE : null,
    cdfSource: /^https:\/\//.test(process.env.CDF_SOURCE || '') ? process.env.CDF_SOURCE : null
  })
})

// Lakehouse//RT activity: queries served, refusals that fell back to the regular warehouse
app.get('/api/realtime', (req, res) => res.json(connectionManager.realtimeStatus()))

app.get('/api/whoami', (req, res) => {
  res.json({ user: req.headers['x-forwarded-email'] || null, origin: req.headers.origin || null })
})

// The signed-in user's token for this app, so QGIS and scripts can send it as a Bearer header. Same token the
// sign-in popup hands the widget. POST from the console only (consoleOnly: same-origin JSON), never cached.
app.post('/api/token', (req, res) => {
  res.set('Cache-Control', 'no-store')
  const token = req.headers['x-forwarded-access-token']
  if (!token) return res.status(500).json({ error: 'No user token forwarded. Enable user authorization (user_api_scopes) on this app.' })
  let expiresAt = null
  try { expiresAt = JSON.parse(Buffer.from(token.split('.')[1], 'base64url').toString()).exp * 1000 || null } catch (_) {}
  res.json({ token, expiresAt })
})

// Can the caller do this? A hint from the grants in information_schema (lib/access.js), for the console to
// show before a write. Cached briefly per caller: grants change rarely, and the write itself still decides.
const accessCache = new Map()
async function accessFor (req, action, name) {
  const key = `${whoKey(req)}|${action}|${name}`
  const hit = accessCache.get(key)
  if (hit && Date.now() - hit.at < 60000) return hit.value
  const value = await access.check((sql, params) => runSql(req, sql, 30, params), action, name)
  accessCache.set(key, { value, at: Date.now() })
  if (accessCache.size > 5000) accessCache.delete(accessCache.keys().next().value)
  return value
}
app.get('/api/access', async (req, res) => {
  try { res.json(await accessFor(req, String(req.query.action || ''), String(req.query.name || ''))) } catch (err) { sendExplained(res, err) }
})
// Before a slow or partly-irreversible write: stop if no grant allows it, unless the console says "try anyway"
// (metastore admins and some indirect grants don't show in information_schema)
async function refusedByPreflight (req, res, action, name) {
  if ((req.body || {}).force === true) return false
  let result
  try { result = await accessFor(req, action, name) } catch (_) { return false }
  if (result.ok !== false) return false
  res.status(403).json({ error: `GeoLakeLayers found no grant that lets you do this: you need ${result.missing.join(', ')}. Ask an owner or admin to grant it, or try anyway if you have access another way.`, code: 'preflight', missing: result.missing })
  return true
}

// Can the caller read what the gateway depends on? Runs as the caller, like every other query.
app.get('/api/health', async (req, res) => {
  const tables = [['OGC services table', ogcTable], ['Layer overrides table', overridesTable]].filter(([, t]) => t && THREE_PART.test(t))
  const checks = await Promise.all(tables.map(async ([name, table]) => {
    try {
      await runSql(req, `SELECT 1 FROM ${table} LIMIT 1`, 30)
      return { name, table, ok: true }
    } catch (err) {
      return { name, table, ok: false, detail: String(err.message || err).split('\n')[0].slice(0, 300) }
    }
  }))
  res.json({ checks })
})

// Server load for the console header: memory against the limits, requests in flight, CPU since the last call
let lastCpu = { usage: process.cpuUsage(), at: Date.now() }
// The container's memory limit (cgroup v2, then v1); null when it can't be read (the host's total would mislead)
const containerMemory = (() => {
  for (const file of ['/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory/memory.limit_in_bytes']) {
    try {
      const v = require('fs').readFileSync(file, 'utf8').trim()
      if (/^\d+$/.test(v) && Number(v) < os.totalmem()) return Number(v)
    } catch (_) {}
  }
  return null
})()
app.get('/api/load', (req, res) => {
  const now = Date.now()
  const usage = process.cpuUsage()
  const cores = os.availableParallelism ? os.availableParallelism() : os.cpus().length
  const cpuMs = (usage.user - lastCpu.usage.user + usage.system - lastCpu.usage.system) / 1000
  const cpu = now > lastCpu.at ? Math.min(1, cpuMs / ((now - lastCpu.at) * cores)) : 0
  lastCpu = { usage, at: now }
  const mem = process.memoryUsage()
  res.set('Cache-Control', 'no-store')
  res.json({
    heapUsed: mem.heapUsed,
    heapLimit: v8.getHeapStatistics().heap_size_limit,
    rss: mem.rss,
    memoryLimit: containerMemory,
    inFlight,
    cpu,
    cores,
    uptime: Math.round(process.uptime()),
    // The runtime's Node.js, to check against security releases (e.g. CVE-2026-111497, fixed in 22.23.4 / 24.22.1)
    node: process.version
  })
})

// Statements are tagged with the protocol they serve (see taggedSession in provider/model.js): edits are
// esri, the OGC service table is ogc, and everything else here is the console's
async function runSql (req, sql, timeout = 60, namedParameters, warehouseId = req.warehouseId) {
  const session = Model._internals.taggedSession(await connectionManager.getSession(obo(req), warehouseId), req.glProtocol || 'console')
  try {
    const op = await session.executeStatement(sql, namedParameters ? { queryTimeout: timeout, namedParameters } : { queryTimeout: timeout })
    try {
      return await op.fetchAll()
    } finally {
      await op.close().catch(err => console.warn(`Closing a statement failed: ${err.message}`))
    }
  } finally {
    await session.close()
  }
}

const requestedCatalogs = req => scopedCatalogs(req, catalogs)

// Reads of open tables (OPEN_TABLES) run as the app on its bound warehouse: a request with no forwarded token
const AS_APP = { headers: {}, query: {} }
const readerFor = (req, table) => layerSpec.isOpenTable(table) ? AS_APP : req

const catalogCache = new Map() // sha256(user token) or 'app' -> { tables, at }
const CATALOG_TTL_MS = 300000
// Tables a "Scan schema" found (text/binary geometry), per caller: who -> Map(table -> entry)
const scanned = new Map()
const SCAN_TTL_MS = 3600000
const whoKey = req => layerSpec.whoOf(obo(req))

// Layer overrides (authors' geometry/id choices) in a Unity Catalog table; '-' = none
const overridesTable = list(process.env.LAYER_OVERRIDES_TABLE)[0] || null
const overrideStore = overridesTable ? createOverrideStore({ table: overridesTable }) : null
layerSpec.setOverrideSource(async (table, exec) => overrideStore ? overrideStore.get(sql => exec(sql, 'overrides'), table) : null)

const entryOf = (table, extra) => {
  const [catalog, schema, name] = table.split('.')
  return { table, catalog, schema, name, ...extra }
}

// Tables the caller can map, found from metadata only (a metastore-wide scan can't read values):
// every table with a GEOMETRY/GEOGRAPHY column (by type, whatever it's called), with its primary key as the
// id when it has a single-column integer one; plus tables with an override, and tables a schema scan found
async function listTables (req) {
  const userToken = obo(req)
  const scoped = requestedCatalogs(req)
  // Asked for catalogs but none were valid/allowed: nothing to list (don't fall back to everything)
  if (req.query.catalogs && !scoped.length) return []
  const key = [userToken ? crypto.createHash('sha256').update(userToken).digest('hex') : 'app', req.warehouseId || '', scoped.join(',')].join('|')
  const hit = catalogCache.get(key)
  if (hit && Date.now() - hit.at < CATALOG_TTL_MS) return hit.tables
  for (const [k, v] of catalogCache) if (Date.now() - v.at >= CATALOG_TTL_MS) catalogCache.delete(k)
  // A retried or repeated request (the widget retries a lookup that hasn't answered) joins the listing
  // already running for the same caller, warehouse and catalogs instead of starting another
  const running = listingsInFlight.get(key)
  if (running) return running
  const listing = buildListing(req, key, scoped).finally(() => listingsInFlight.delete(key))
  listingsInFlight.set(key, listing)
  return listing
}

const listingsInFlight = new Map()
let listingGeneration = 0 // bumped by forgetListings, so a listing started before an override change isn't cached
async function buildListing (req, key, scoped) {
  const generation = listingGeneration
  // The key column counts as the id only when it is a single integer column, the rule spec.js applies too
  const sql = listingSql({ scoped, excludeCatalogs })
  const inScope = t => {
    const cat = t.split('.')[0]
    return (!scoped.length || scoped.includes(cat)) && !excludeCatalogs.includes(cat)
  }
  const [rows, overrides] = await Promise.all([
    runSql(req, sql),
    overrideStore ? overrideStore.all(q => runSql(req, q)).catch(() => new Map()) : new Map()
  ])
  const byTable = new Map()
  for (const r of rows) {
    if (!layerSpec.PLAIN_IDENTIFIER.test(r.geom)) continue
    byTable.set(`${r.cat}.${r.sch}.${r.tbl}`, entryOf(`${r.cat}.${r.sch}.${r.tbl}`, { idField: r.pk || 'derived', geometry: r.geom, detectedBy: 'type' }))
  }
  for (const [t, e] of scanned.get(whoKey(req)) || []) if (inScope(t) && Date.now() - e.at < SCAN_TTL_MS) byTable.set(t, e.entry)
  for (const [t, o] of overrides) {
    if (!inScope(t)) continue
    const prev = byTable.get(t)
    byTable.set(t, entryOf(t, {
      idField: o.idColumn || prev?.idField || 'derived',
      geometry: o.geometryColumn || (o.lonColumn ? `${o.lonColumn}/${o.latColumn}` : prev?.geometry || '?'),
      detectedBy: 'override'
    }))
  }
  // Open tables are listed for everyone; the app reads them, so their spec is resolved as the app
  await Promise.all(layerSpec.openTables().filter(inScope).map(async t => {
    const prev = byTable.get(t)
    if (prev) return byTable.set(t, { ...prev, open: true })
    try {
      const spec = await layerSpec.resolveSpec(t, sql => runSql(AS_APP, sql), 'app')
      if (spec) byTable.set(t, entryOf(t, { idField: spec.idSource === 'derived' ? 'derived' : spec.objectId, geometry: spec.geometryColumn || spec.geometrySource, detectedBy: spec.geometryDetectedBy, open: true }))
    } catch (err) {
      console.error(`Open table ${t} unreadable as the app: ${err.message.split('\n')[0]}`)
    }
  }))
  const tables = Array.from(byTable.values()).sort((a, b) => a.table.localeCompare(b.table))
  if (generation === listingGeneration) catalogCache.set(key, { tables, at: Date.now() })
  return tables
}

const forgetListings = () => { listingGeneration++; catalogCache.clear(); listingsInFlight.clear() }

// "Scan schema": sample the STRING/BINARY columns of a schema's tables that have no native geometry, to
// find WKT/WKB/GeoJSON stored as text. Runs as the caller; capped per request.
const SCAN_MAX_TABLES = parseInt(process.env.SCAN_MAX_TABLES) || 40
app.get('/api/scan', async (req, res) => {
  const schema = String(req.query.schema || '')
  if (!/^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$/.test(schema)) return res.status(400).json({ error: 'schema must be catalog.schema' })
  const [cat, sch] = schema.split('.')
  try {
    const rows = await runSql(req, `
      SELECT table_name tbl,
        max(CASE WHEN lower(data_type) LIKE 'geometry%' OR lower(data_type) LIKE 'geography%' THEN 1 ELSE 0 END) AS native,
        max(CASE WHEN lower(data_type) IN ('string', 'binary') OR lower(data_type) LIKE 'varchar%' THEN 1 ELSE 0 END) AS text
      FROM ${cat}.information_schema.columns WHERE table_schema = '${sch}' GROUP BY table_name ORDER BY table_name`, 60)
    const candidates = rows.filter(r => !Number(r.native) && Number(r.text) && layerSpec.PLAIN_IDENTIFIER.test(r.tbl)).map(r => `${schema}.${r.tbl}`)
    const batch = candidates.slice(0, SCAN_MAX_TABLES)
    const found = []
    const failed = []
    const mine = scanned.get(whoKey(req)) || new Map()
    // A few at a time: each is a DESCRIBE plus a 200-row sample
    for (let i = 0; i < batch.length; i += 4) {
      await Promise.all(batch.slice(i, i + 4).map(async table => {
        try {
          const spec = await layerSpec.resolveSpec(table, sql => runSql(req, sql), whoKey(req))
          if (!spec) return
          const entry = entryOf(table, { idField: spec.idSource === 'derived' ? 'derived' : spec.objectId, geometry: spec.geometryColumn || spec.geometrySource, detectedBy: spec.geometryDetectedBy })
          mine.set(table, { entry, at: Date.now() })
          found.push({ ...entry, geometrySource: spec.geometrySource })
        } catch (err) {
          failed.push({ table, error: err.message.split('\n')[0].slice(0, 200) })
        }
      }))
    }
    scanned.set(whoKey(req), mine)
    if (scanned.size > 2000) scanned.delete(scanned.keys().next().value)
    forgetListings()
    res.json({ schema, checked: batch.length, skipped: candidates.length - batch.length, found, failed })
  } catch (err) {
    sendExplained(res, err)
  }
})

// Layer overrides for one table (console): read, set (needs MODIFY on the overrides table), clear
app.use('/api/overrides', express.json())
app.get('/api/overrides', (req, res) => res.json({ enabled: !!overrideStore, table: overridesTable, missing: overrideStore?.missing || false }))
app.post('/api/overrides/setup', async (req, res) => {
  if (!overrideStore) return res.status(404).json({ error: 'Layer overrides are off (bundle variable layer_overrides_table)' })
  if (await refusedByPreflight(req, res, 'CREATE_TABLE', overridesTable.split('.').slice(0, 2).join('.'))) return
  try { res.json({ ready: true, ...await overrideStore.setup(q => runSql(req, q)) }) } catch (err) { sendExplained(res, err) }
})
app.put('/api/overrides/:table', async (req, res) => {
  const table = req.params.table
  if (!overrideStore) return res.status(404).json({ error: 'Layer overrides are off (bundle variable layer_overrides_table)' })
  if (!THREE_PART.test(table)) return res.status(400).json({ error: 'catalog.schema.table expected' })
  try {
    const o = validateOverride(req.body)
    // The columns must exist and fit their role, for the person saving
    const cols = layerSpec.describeColumns(await runSql(req, `DESCRIBE ${table}`))
    const check = (name, ok, what) => {
      if (!name) return
      const c = cols.find(x => x.lname === name.toLowerCase())
      if (!c) throw new OverrideError(400, `${table} has no column ${name}`)
      if (!ok(c.type)) throw new OverrideError(400, `${name} (${c.type}) can't be ${what}`)
    }
    check(o.geometryColumn, t => /^(geometry|geography|string|binary|varchar)/.test(t), 'a geometry column')
    check(o.lonColumn, t => /^(double|float|decimal|int|bigint|smallint)/.test(t), 'longitude')
    check(o.latColumn, t => /^(double|float|decimal|int|bigint|smallint)/.test(t), 'latitude')
    check(o.idColumn, t => /^(tinyint|smallint|int|integer|bigint|string)$/.test(t), 'the object id (integer or string)')
    await overrideStore.put((q, p) => runSql(req, q, 60, p), table, o)
    afterOverrideChange(table)
    const spec = await layerSpec.resolveSpec(table, sql => runSql(req, sql), whoKey(req))
    res.json({ override: o, spec })
  } catch (err) {
    sendExplained(res, err)
  }
})
app.delete('/api/overrides/:table', async (req, res) => {
  if (!overrideStore) return res.status(404).json({ error: 'Layer overrides are off' })
  try {
    await overrideStore.remove((q, p) => runSql(req, q, 60, p), req.params.table)
    afterOverrideChange(req.params.table)
    res.status(204).end()
  } catch (err) {
    sendExplained(res, err)
  }
})

// An override changes how a table draws for everyone: drop every cached spec, page and listing for it
function afterOverrideChange (table) {
  overrideStore?.forget()
  Model.forgetTable(table)
  for (const m of scanned.values()) m.delete(table)
  forgetListings()
}

app.get('/api/catalog', async (req, res) => {
  try {
    res.json({ catalogs: requestedCatalogs(req), excludeCatalogs, runAs: obo(req) ? 'user' : 'app', tables: await listTables(req) })
  } catch (err) {
    sendExplained(res, err)
  }
})

// Spec the gateway resolved for one table (geometry source, id, geometry type)
app.get('/api/spec/:table', async (req, res) => {
  const table = req.params.table
  if (!/^[a-zA-Z0-9_]+(\.[a-zA-Z0-9_]+){2}$/.test(table)) return res.status(400).json({ error: 'catalog.schema.table expected' })
  try {
    const reader = readerFor(req, table)
    const spec = await layerSpec.resolveSpec(table, sql => runSql(reader, sql), layerSpec.whoOf(obo(reader)))
    // No geometry found: still list the columns, so an author can pick them as an override
    const columns = spec ? spec.columns : layerSpec.describeColumns(await runSql(reader, `DESCRIBE ${table}`)).map(c => ({ name: c.name, type: c.type }))
    const override = overrideStore ? await overrideStore.get(q => runSql(req, q), table).catch(() => null) : null
    res.json({ table, spec, columns, override, url: `/databricks/rest/services/${table}/FeatureServer/0` })
  } catch (err) {
    sendExplained(res, err)
  }
})

// "Optimize for maps": write a copy of a table with native GEOMETRY, per-row bounding-box columns and
// liquid clustering on them, so tile queries skip files instead of parsing every row. Runs as the caller
// (needs CREATE TABLE on the target schema) as a background job the console polls.
const optimizeJobs = new Map() // id -> { state, source, target, startedAt, finishedAt, rows, error }
app.post('/api/optimize', express.json(), async (req, res) => {
  // Writes a table as the caller, so only the console may ask (consoleOnly above: same-origin JSON)
  const { table, target } = req.body || {}
  const name = String((req.body || {}).name || '')
  const three = /^[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+$/
  if (!three.test(table || '')) return res.status(400).json({ error: 'table must be catalog.schema.table' })
  if (!/^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$/.test(target || '')) return res.status(400).json({ error: 'target must be catalog.schema' })
  if (!PLAIN.test(name)) return res.status(400).json({ error: 'name must be a plain identifier' })
  if (await refusedByPreflight(req, res, 'CREATE_TABLE', target)) return
  let spec
  try {
    spec = await layerSpec.resolveSpec(table, sql => runSql(req, sql), layerSpec.whoOf(obo(req)))
    // Never replace a table GeoLakeLayers didn't write: CREATE OR REPLACE on a name the author typed
    // could otherwise wipe an unrelated table
    const [cat, sch] = target.split('.')
    const existing = await runSql(req, `SHOW TABLES IN ${cat}.${sch} LIKE '${name}'`, 60)
    if (existing.length) {
      const props = await runSql(req, `SHOW TBLPROPERTIES ${target}.${name}`, 60)
      // lakegate.optimized: copies written before the rename to GeoLakeLayers
      const ours = props.some(p => ['geolakelayers.optimized', 'lakegate.optimized'].includes(p.key || Object.values(p)[0]))
      if (!ours) return res.status(409).json({ error: `${target}.${name} already exists and was not written by GeoLakeLayers; pick another name` })
    }
  } catch (err) {
    return sendExplained(res, err)
  }
  if (!spec) return res.status(400).json({ error: `${table} has no usable geometry or id` })
  const geomExpr = spec.geometryExpr
  const out = `${target}.${name}`
  const except = spec.geometryColumn ? ` EXCEPT (${spec.geometryColumn})` : ''
  const sql = `
    CREATE OR REPLACE TABLE ${out}
    CLUSTER BY (_xmin, _ymin)
    COMMENT 'Map-optimized copy of ${table}, written by GeoLakeLayers'
    TBLPROPERTIES ('geolakelayers.optimized' = 'true', 'geolakelayers.source' = '${table}')
    AS SELECT *, ST_XMin(geom) AS _xmin, ST_YMin(geom) AS _ymin, ST_XMax(geom) AS _xmax, ST_YMax(geom) AS _ymax
    FROM (SELECT *${except}, ${geomExpr} AS geom FROM ${spec.source || table}) AS src
    WHERE geom IS NOT NULL`
  const id = crypto.randomBytes(6).toString('hex')
  const job = { id, state: 'running', source: table, target: out, startedAt: Date.now() }
  optimizeJobs.set(id, { ...job, owner: layerSpec.whoOf(obo(req)), live: job })
  for (const [k, j] of optimizeJobs) if (Date.now() - j.live.startedAt > 24 * 3600 * 1000) optimizeJobs.delete(k)
  res.status(202).json(job)
  try {
    await runSql(req, sql, 3600)
    Model.forgetTable(out)
    const n = await runSql(req, `SELECT COUNT(*) AS n FROM ${out}`, 120)
    Object.assign(job, { state: 'done', finishedAt: Date.now(), rows: Number(n[0]?.n || 0) })
  } catch (err) {
    Object.assign(job, { state: 'failed', finishedAt: Date.now(), error: explain(err).message })
  }
})

app.get('/api/optimize/:id', (req, res) => {
  const job = optimizeJobs.get(req.params.id)
  // Only the user who started a job can see it
  if (!job || job.owner !== layerSpec.whoOf(obo(req))) return res.status(404).json({ error: 'No such job' })
  res.json(job.live)
})

// Short per-user cache for the settings panel's lookups (catalog list, warehouses)
const lookupCache = new Map()
async function cached (req, name, ttlMs, fn) {
  const key = `${name}|${crypto.createHash('sha256').update(obo(req) || 'app').digest('hex')}|${req.warehouseId || ''}`
  const hit = lookupCache.get(key)
  if (hit && Date.now() - hit.at < ttlMs) return hit.value
  const value = await fn()
  lookupCache.set(key, { value, at: Date.now() })
  if (lookupCache.size > 2000) lookupCache.delete(lookupCache.keys().next().value)
  return value
}

// Catalogs the caller can see (for the widget's settings), minus the excluded ones
app.get('/api/catalogs', async (req, res) => {
  try {
    const rows = await cached(req, 'catalogs', 5 * 60 * 1000, () => runSql(req, 'SHOW CATALOGS', 30))
    const names = rows.map(r => r.catalog || Object.values(r)[0]).filter(c => c && !excludeCatalogs.includes(c))
    res.json({ catalogs: catalogs.length ? names.filter(c => catalogs.includes(c)) : names })
  } catch (err) {
    sendExplained(res, err)
  }
})

// Allowed warehouses the caller can use (for the widget's settings). Listed with the caller's own token,
// so a warehouse they have no access to doesn't appear.
app.get('/api/warehouses', async (req, res) => {
  const token = obo(req)
  const host = (process.env.DATABRICKS_HOST || process.env.DATABRICKS_SERVER_HOSTNAME || '').replace(/^https?:\/\//, '').replace(/\/$/, '')
  if (!token || !host) return res.status(400).json({ error: 'No user token or workspace host' })
  try {
    const d = await cached(req, 'warehouses', 60 * 1000, async () => {
      const r = await fetch(`https://${host}/api/2.0/sql/warehouses`, { headers: { Authorization: `Bearer ${token}` } })
      const body = await r.json()
      if (!r.ok) throw new Error(body.message || `HTTP ${r.status}`)
      return body
    })
    const warehouses = (d.warehouses || [])
      .filter(w => allowedWarehouses.includes(w.id))
      .map(w => {
        connectionManager.noteWarehouseType(w.id, w.warehouse_type)
        return { id: w.id, name: w.name, state: w.state, size: w.cluster_size, serverless: !!w.enable_serverless_compute, realtime: w.warehouse_type === 'REALTIME' }
      })
    res.json({ default: defaultWarehouse || null, warehouses })
  } catch (err) {
    sendExplained(res, err)
  }
})

// Popup handoff: the user signs in to the gateway in a popup (first-party, so the
// Databricks login works), and this page posts their token back to the opener.
// It only ever posts to an origin on the allow-list.
app.get('/auth/handoff', (req, res) => {
  const origin = String(req.query.origin || '')
  // resume=1: the console sent a sign-in popup back here after a first Databricks login dropped the
  // handoff address (and its origin). Offer the token to each allowed origin; the browser delivers it only
  // to an opener at one of them, the same guarantee as an explicit origin.
  const resume = req.query.resume === '1'
  res.set('Cache-Control', 'no-store')
  res.set('X-Frame-Options', 'DENY')
  if (resume ? !allowedOrigins.length : !allowedOrigins.includes(origin)) {
    return res.status(403).send('Origin not allowed. Add it to ALLOWED_ORIGINS on the gateway.')
  }
  const token = req.headers['x-forwarded-access-token']
  if (!token) {
    return res.status(500).send('No user token forwarded. Enable user authorization (user_api_scopes) on this app.')
  }
  // The settings panel asks for the catalog list right after sign-in; start it now (SHOW CATALOGS is slow cold)
  cached(req, 'catalogs', 5 * 60 * 1000, () => runSql(req, 'SHOW CATALOGS', 30)).catch(() => {})
  const message = { type: 'databricks-gateway-token', token, user: req.headers['x-forwarded-email'] || null }
  res.type('html').send(handoffPage(message, resume ? allowedOrigins : [origin]))
})

// Log and keep serving on stray network errors from the SQL driver; anything else is a real bug, so exit and
// let Databricks Apps restart the app
process.on('uncaughtException', err => {
  if (isTransientNetworkError(err)) return console.error(`Ignored a dropped connection in the SQL driver: ${err.message.split('?')[0]}`)
  console.error(err)
  process.exit(1)
})

function start (port = process.env.DATABRICKS_APP_PORT || process.env.PORT || 8080) {
  const server = app.listen(port, '0.0.0.0', () => {
    console.log(`Databricks feature gateway listening on :${server.address().port}; origins=${allowedOrigins.join(' ') || '(none)'}; catalogs=${catalogScope}; warehouses=${allowedWarehouses.join(',') || '(none)'}`)
  })
  // The Databricks Apps proxy keeps connections to the app open and reuses them. Node's default 5 s
  // keep-alive closes idle sockets first, so a request racing that close comes back as a 502 (seen as
  // bursts of failed map tiles). Keep sockets open longer than the proxy does.
  server.keepAliveTimeout = 65000
  server.headersTimeout = 66000
  return server
}

if (require.main === module) start()

module.exports = { app, start }

