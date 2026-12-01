// lib/overrides.js and the /api/overrides + /api/scan routes in server.js
process.env.LOG_LEVEL = 'ERROR'
process.env.LAYER_OVERRIDES_TABLE = 'c.s.layer_overrides'
process.env.ALLOWED_ORIGINS = 'https://portal.example'
process.env.DATABRICKS_HOST = 'example.cloud.databricks.com'
process.env.DATABRICKS_WAREHOUSE_ID = 'abcdef1234567890'
const test = require('node:test')
const assert = require('node:assert/strict')
const { validateOverride, createOverrideStore, createTableSql } = require('../lib/overrides')

test('validateOverride: plain names, one geometry source, lon/lat together, EPSG srid', () => {
  assert.deepEqual(validateOverride({ geometryColumn: 'shape', srid: '2263' }), { geometryColumn: 'shape', lonColumn: null, latColumn: null, idColumn: null, srid: 2263 })
  assert.deepEqual(validateOverride({ lonColumn: 'x', latColumn: 'y', idColumn: 'k' }), { geometryColumn: null, lonColumn: 'x', latColumn: 'y', idColumn: 'k', srid: null })
  for (const [body, re] of [
    [{}, /Nothing to override/],
    [{ geometryColumn: 'a b' }, /plain column name/],
    [{ idColumn: "x'; DROP" }, /plain column name/],
    [{ geometryColumn: 'g', lonColumn: 'x', latColumn: 'y' }, /either/],
    [{ lonColumn: 'x' }, /go together/],
    [{ lonColumn: 'x', latColumn: 'x' }, /different/],
    [{ geometryColumn: 'g', srid: 'abc' }, /EPSG/],
    [{ geometryColumn: 'g', srid: -1 }, /EPSG/]
  ]) assert.throws(() => validateOverride(body), re)
})

test('store: reads all overrides once (cached), treats a missing table as empty, writes with parameters', async () => {
  const calls = []
  let rows = [{ table_name: 'a.b.c', geometry_column: 'shape', geometry_srid: 2263, id_column: 'k', updated_by: 'me', updated_at: '2026-10-14T00:00:00Z' }, { table_name: 'bad name', geometry_column: 'x' }]
  const run = async (sql, params) => { calls.push({ sql, params }); return /^SELECT/.test(sql) ? rows : [] }
  const store = createOverrideStore({ table: 'c.s.o' })
  assert.deepEqual(await store.get(run, 'a.b.c'), { geometryColumn: 'shape', srid: 2263, lonColumn: null, latColumn: null, idColumn: 'k', updatedBy: 'me', updatedAt: '2026-10-14T00:00:00.000Z' })
  assert.equal(await store.get(run, 'x.y.z'), null)
  assert.equal((await store.all(run)).size, 1, 'rows with bad table names are dropped')
  assert.equal(calls.length, 1, 'one read, cached')
  await store.put(run, 'a.b.c', { geometryColumn: null, srid: null, lonColumn: 'x', latColumn: 'y', idColumn: null })
  const put = calls.at(-1)
  assert.match(put.sql, /^MERGE INTO c\.s\.o AS t USING \(SELECT :name AS table_name\)/)
  assert.deepEqual(put.params, { name: 'a.b.c', geom: '', srid: '', lon: 'x', lat: 'y', id: '' })
  assert.ok(!put.sql.includes("'x'"), 'values are parameters, not SQL text')
  rows = []
  assert.equal(await store.get(run, 'a.b.c'), null, 'a write clears the cache')
  await store.remove(run, 'a.b.c')
  assert.deepEqual(calls.at(-1), { sql: 'DELETE FROM c.s.o WHERE table_name = :name', params: { name: 'a.b.c' } })
  await assert.rejects(store.put(run, 'nope', {}), /catalog.schema.table/)
  assert.deepEqual(await store.setup(run), { granted: true })
  assert.match(calls.at(-2).sql, /^CREATE TABLE IF NOT EXISTS c\.s\.o/)
  assert.equal(calls.at(-1).sql, 'GRANT SELECT ON TABLE c.s.o TO `account users`')
  const missing = createOverrideStore({ table: 'c.s.o' })
  assert.equal((await missing.all(async () => { throw new Error('[TABLE_OR_VIEW_NOT_FOUND] c.s.o') })).size, 0)
  assert.equal(missing.missing, true)
  await assert.rejects(createOverrideStore({ table: 'c.s.o2' }).all(async () => { throw new Error('PERMISSION_DENIED') }), /PERMISSION_DENIED/)
  assert.throws(() => createOverrideStore({ table: 'x' }), /catalog.schema.table/)
  assert.match(createTableSql('a.b.c'), /geometry_column STRING, geometry_srid INT, lon_column STRING, lat_column STRING, id_column STRING/)
})

// Routes, with Databricks SQL answered by a fake session
const connectionManager = require('../provider/connection')
const overrideRows = new Map()
const log = []
// The caller's grants, as information_schema would return them (lib/access.js), and a GRANT that may fail
let grantRows = []
let grantFails = false
connectionManager.getSession = async () => ({
  async executeStatement (tagged, opts) {
    // The protocol tag (taggedSession) is logged apart, so the assertions below look at the SQL itself
    const [, sql, tag] = /^([\s\S]*?)(?: \/\* geolakelayers:([^*]*) \*\/)?$/.exec(tagged)
    log.push({ sql, tag, params: opts.namedParameters })
    const rows = (() => {
      if (/is_account_group_member/.test(sql)) return grantRows
      if (/^GRANT /.test(sql) && grantFails) throw new Error("PERMISSION_DENIED: User does not have MANAGE on Table 'c.s.layer_overrides'.")
      if (/^DESCRIBE c\.s\.points/.test(sql)) return [{ col_name: 'pid', data_type: 'bigint' }, { col_name: 'x', data_type: 'double' }, { col_name: 'y', data_type: 'double' }, { col_name: 'note', data_type: 'string' }]
      if (/^DESCRIBE c\.s\.texty/.test(sql)) return [{ col_name: 'k', data_type: 'int' }, { col_name: 'footprint', data_type: 'string' }]
      if (/^DESCRIBE/.test(sql)) return [{ col_name: 'n', data_type: 'int' }]
      if (/FROM c\.s\.layer_overrides$/.test(sql)) return [...overrideRows.values()]
      if (/^MERGE INTO c\.s\.layer_overrides/.test(sql)) { const p = opts.namedParameters; overrideRows.set(p.name, { table_name: p.name, geometry_column: p.geom || null, lon_column: p.lon || null, lat_column: p.lat || null, id_column: p.id || null, geometry_srid: p.srid ? Number(p.srid) : null }); return [] }
      if (/^DELETE FROM c\.s\.layer_overrides/.test(sql)) { overrideRows.delete(opts.namedParameters.name); return [] }
      if (/information_schema\.columns WHERE table_schema = 's'/.test(sql)) return [{ tbl: 'texty', native: 0, text: 1 }, { tbl: 'points', native: 0, text: 1 }, { tbl: 'geo', native: 1, text: 1 }, { tbl: 'nums', native: 0, text: 0 }]
      if (/AS sample$/.test(sql)) return [/c\.s\.texty/.test(sql) ? { n0: 20, g0: 20, j0: 0, s0: 0 } : { n0: 20, g0: 0, j0: 0, s0: 0 }]
      if (/system\.information_schema\.columns/.test(sql)) return [{ cat: 'c', sch: 's', tbl: 'geo', geom: 'shape', dt: 'geometry(4326)', pk: null }]
      return []
    })()
    // The listing for catalog d is slow, so two requests for it overlap
    if (/system\.information_schema\.columns/.test(sql) && /IN \('d'\)/.test(sql)) await new Promise(r => setTimeout(r, 100))
    return { fetchAll: async () => rows, close: async () => {} }
  },
  close: async () => {}
})

const { start } = require('../server')
let base, server
test.before(async () => { server = start(0); await new Promise(r => server.once('listening', r)); base = `http://127.0.0.1:${server.address().port}` })
test.after(() => server.close())
const call = (path, { method = 'GET', body, origin, type = 'application/json' } = {}) => fetch(base + path, {
  method, body: body === undefined ? undefined : JSON.stringify(body),
  headers: { 'x-forwarded-access-token': 'tok', 'x-forwarded-host': `127.0.0.1:${server.address().port}`, ...(type ? { 'content-type': type } : {}), ...(origin ? { origin } : {}) }
}).then(async r => { const text = await r.text(); return { status: r.status, body: text ? JSON.parse(text) : null } })

test('a table with only lon/lat columns has no geometry until an author picks them; then it lists and reads', async () => {
  let r = await call('/api/spec/c.s.points')
  assert.equal(r.body.spec, null)
  assert.deepEqual(r.body.columns.map(c => c.name), ['pid', 'x', 'y', 'note'])
  r = await call('/api/overrides/c.s.points', { method: 'PUT', body: { lonColumn: 'x', latColumn: 'y', idColumn: 'pid' } })
  assert.equal(r.status, 200, JSON.stringify(r.body))
  assert.equal(r.body.spec.geometryExpr, 'ST_Point(x, y, 4326)')
  assert.equal(r.body.spec.objectId, 'pid')
  assert.equal(r.body.spec.idSource, 'override')
  r = await call('/api/catalog?catalogs=c')
  assert.deepEqual(r.body.tables.map(t => [t.table, t.detectedBy, t.idField]), [['c.s.geo', 'type', 'derived'], ['c.s.points', 'override', 'pid']])
  r = await call('/api/overrides/c.s.points', { method: 'DELETE' })
  assert.equal(r.status, 204)
  r = await call('/api/spec/c.s.points')
  assert.equal(r.body.spec, null, 'removing the override takes effect at once')
})

test('overrides are checked against the table: missing columns and wrong types are refused', async () => {
  for (const [body, re] of [
    [{ geometryColumn: 'nope' }, /no column nope/],
    [{ lonColumn: 'note', latColumn: 'y' }, /can't be longitude/],
    [{ geometryColumn: 'pid' }, /can't be a geometry column/],
    [{ geometryColumn: 'note', idColumn: 'x' }, /can't be the object id/],
    [{}, /Nothing to override/]
  ]) {
    const r = await call('/api/overrides/c.s.points', { method: 'PUT', body })
    assert.equal(r.status, 400, JSON.stringify(body))
    assert.match(r.body.error, re)
  }
  assert.equal((await call('/api/overrides/bad', { method: 'PUT', body: { idColumn: 'x' } })).status, 400)
})

test('override writes are console-only: foreign origin, non-JSON and preflight are refused', async () => {
  assert.equal((await call('/api/overrides/c.s.points', { method: 'PUT', body: { idColumn: 'pid' }, origin: 'https://evil.example' })).status, 403)
  assert.equal((await call('/api/overrides/c.s.points', { method: 'PUT', body: { idColumn: 'pid' }, type: 'text/plain' })).status, 403)
  assert.equal((await call('/api/overrides/c.s.points', { method: 'OPTIONS' })).status, 403)
  const r = await call('/api/overrides')
  assert.deepEqual(r.body, { enabled: true, table: 'c.s.layer_overrides', missing: false })
})

test('scan schema: samples text tables without native geometry and lists what it finds', async () => {
  let r = await call('/api/scan?schema=c.s')
  assert.equal(r.status, 200)
  assert.equal(r.body.checked, 2, 'texty and points; geo has native geometry, nums has no text')
  assert.deepEqual(r.body.found.map(f => [f.table, f.geometry, f.detectedBy, f.idField]), [['c.s.texty', 'footprint', 'content', 'derived']])
  r = await call('/api/catalog?catalogs=c')
  assert.ok(r.body.tables.some(t => t.table === 'c.s.texty' && t.detectedBy === 'content'), 'scanned tables join the listing')
  assert.equal((await call('/api/scan?schema=c')).status, 400)
  assert.equal((await call("/api/scan?schema=c.s'--")).status, 400)
})

test('OGC console writes refuse preflights too', async () => {
  assert.equal((await call('/api/ogc/services', { method: 'OPTIONS', origin: 'https://portal.example' })).status, 403)
})

test('/api/token returns the forwarded token and its expiry, only to a same-origin JSON POST', async () => {
  const exp = Math.floor(Date.now() / 1000) + 3600
  const jwt = ['e30', Buffer.from(JSON.stringify({ exp })).toString('base64url'), 'sig'].join('.')
  const host = `127.0.0.1:${server.address().port}`
  let r = await fetch(base + '/api/token', { method: 'POST', body: '{}', headers: { 'x-forwarded-access-token': jwt, 'x-forwarded-host': host, 'content-type': 'application/json', origin: `https://${host}` } })
  assert.equal(r.status, 200)
  assert.equal(r.headers.get('cache-control'), 'no-store')
  assert.deepEqual(await r.json(), { token: jwt, expiresAt: exp * 1000 })
  r = await call('/api/token', { method: 'POST', body: {}, origin: 'https://evil.example.com' })
  assert.equal(r.status, 403)
  r = await call('/api/token', { method: 'POST', body: {}, type: 'text/plain' })
  assert.equal(r.status, 403)
})

test('/api/health reads each settings table as the caller', async () => {
  const r = await call('/api/health')
  assert.equal(r.status, 200)
  assert.ok(r.body.checks.length >= 1)
  for (const c of r.body.checks) assert.equal(typeof c.ok, 'boolean')
  assert.ok(r.body.checks.some(c => c.name === 'Layer overrides table'))
})

test('/api/load reports memory against its limits, requests in flight and CPU, uncached', async () => {
  const r = await call('/api/load')
  assert.equal(r.status, 200)
  for (const k of ['heapUsed', 'heapLimit', 'rss', 'inFlight', 'cpu', 'cores', 'uptime']) assert.equal(typeof r.body[k], 'number', k)
  assert.ok(r.body.memoryLimit === null || r.body.memoryLimit > 0)
  assert.ok(r.body.heapUsed < r.body.heapLimit)
  assert.ok(r.body.cpu >= 0 && r.body.cpu <= 1)
  assert.equal(r.body.inFlight, 0)
})

const levels = list => list.map(([level, privilege_type]) => ({ level, privilege_type }))

test('/api/access: what the caller\'s grants allow, cached briefly; bad input is a 400', async () => {
  grantRows = levels([['catalog', 'USE_CATALOG'], ['schema', 'USE_SCHEMA'], ['table', 'SELECT']])
  let r = await call('/api/access?action=SELECT&name=c.s.roads')
  assert.deepEqual([r.status, r.body], [200, { ok: true }])
  r = await call('/api/access?action=MODIFY&name=c.s.roads')
  assert.deepEqual(r.body, { ok: false, missing: ['MODIFY on table c.s.roads'] })
  grantRows = []
  r = await call('/api/access?action=SELECT&name=c.s.roads')
  assert.deepEqual(r.body, { ok: true }, 'cached for a minute')
  r = await call('/api/access?action=DROP&name=c.s.roads')
  assert.equal(r.status, 400)
  r = await call('/api/access?action=CREATE_TABLE&name=c.s.t')
  assert.equal(r.status, 400)
})

test('setup and optimize check grants first, say what is missing, and can be tried anyway', async () => {
  grantRows = []
  let r = await call('/api/overrides/setup', { method: 'POST', body: {} })
  assert.equal(r.status, 403)
  assert.equal(r.body.code, 'preflight')
  assert.deepEqual(r.body.missing, ['CREATE TABLE on schema c.s', 'USE SCHEMA on schema c.s', 'USE CATALOG on catalog c'])
  assert.ok(!log.some(l => /^CREATE TABLE IF NOT EXISTS c\.s\.layer_overrides/.test(l.sql)), 'nothing was created')
  r = await call('/api/overrides/setup', { method: 'POST', body: { force: true } })
  assert.deepEqual([r.status, r.body.ready, r.body.granted], [200, true, true])
  grantFails = true
  r = await call('/api/overrides/setup', { method: 'POST', body: { force: true } })
  assert.equal(r.status, 200, 'the table exists even when the grant fails')
  assert.equal(r.body.granted, false)
  assert.equal(r.body.grant, 'GRANT SELECT ON TABLE c.s.layer_overrides TO `account users`')
  assert.match(r.body.warning, /couldn't let everyone read it/)
  grantFails = false
  r = await call('/api/optimize', { method: 'POST', body: { table: 'c.s.geo', target: 'c.other', name: 'geo_map' } })
  assert.deepEqual([r.status, r.body.code], [403, 'preflight'])
  assert.match(r.body.error, /CREATE TABLE on schema c\.other/)
  r = await call('/api/optimize', { method: 'POST', body: { table: 'c.s.geo', target: 'c.other', name: 'geo_map', force: true } })
  assert.notEqual(r.status, 403, 'force goes past the grant check')
})

test('route errors from Databricks are explained: a missing grant is a 403 that names it', async () => {
  const original = connectionManager.getSession
  connectionManager.getSession = async () => ({
    async executeStatement () { throw new Error("PERMISSION_DENIED: User does not have SELECT on Table 'c.s.secret'.") },
    close: async () => {}
  })
  try {
    const r = await call('/api/spec/c.s.secret')
    assert.equal(r.status, 403)
    assert.deepEqual(r.body, { error: "You don't have SELECT on table c.s.secret. Ask its owner or a Databricks admin to grant it.", code: 'permission' })
  } finally { connectionManager.getSession = original }
})

test('a repeated listing request joins the one already running for the same caller and catalogs', async () => {
  const listings = () => log.filter(l => /system\.information_schema\.columns/.test(l.sql) && /IN \('d'\)/.test(l.sql)).length
  const [a, b] = await Promise.all([call('/api/catalog?catalogs=d'), call('/api/catalog?catalogs=d')])
  assert.equal(a.status, 200)
  assert.deepEqual(a.body.tables, b.body.tables)
  assert.equal(listings(), 1, 'one listing statement for two overlapping requests')
  await call('/api/catalog?catalogs=d')
  assert.equal(listings(), 1, 'then served from the cache')
})

test('allowed origins may read resource timings; other origins may not', async () => {
  const get = origin => fetch(base + '/api/catalog?catalogs=c', { headers: { 'x-forwarded-access-token': 'tok', origin } })
  assert.equal((await get('https://portal.example')).headers.get('timing-allow-origin'), 'https://portal.example')
  assert.equal((await get('https://evil.example')).headers.get('timing-allow-origin'), null)
})
