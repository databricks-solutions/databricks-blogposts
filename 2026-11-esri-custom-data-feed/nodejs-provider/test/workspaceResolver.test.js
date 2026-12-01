const path = require('path');
const fs = require('fs');
const { expect } = require('chai');

const TMP_DIR = path.join(__dirname, '_tmp_workspace_resolver');
const TMP_CFG = path.join(TMP_DIR, '.databrickscfg');
const TMP_ENV = path.join(TMP_DIR, '.env'); // stands in for the provider's packaged .env

describe('workspaceResolver', () => {
  let resolver;
  let originalConfigEnv;
  let originalHostnameEnv;
  let originalTokenEnv;

  before(() => {
    if (!fs.existsSync(TMP_DIR)) fs.mkdirSync(TMP_DIR, { recursive: true });
    resolver = require('../src/modules/workspaceResolver');
    originalConfigEnv = process.env.DATABRICKS_CONFIG_FILE;
    originalHostnameEnv = process.env.DATABRICKS_SERVER_HOSTNAME;
    originalTokenEnv = process.env.DATABRICKS_ACCESS_TOKEN;
  });

  after(() => {
    if (fs.existsSync(TMP_CFG)) fs.unlinkSync(TMP_CFG);
    if (fs.existsSync(TMP_ENV)) fs.unlinkSync(TMP_ENV);
    if (fs.existsSync(TMP_DIR)) fs.rmdirSync(TMP_DIR);
    resolver._internal.setProviderEnvFile(path.join(__dirname, '..', '.env')); // back to the real location

    if (originalConfigEnv === undefined) delete process.env.DATABRICKS_CONFIG_FILE;
    else process.env.DATABRICKS_CONFIG_FILE = originalConfigEnv;
    if (originalHostnameEnv === undefined) delete process.env.DATABRICKS_SERVER_HOSTNAME;
    else process.env.DATABRICKS_SERVER_HOSTNAME = originalHostnameEnv;
    if (originalTokenEnv === undefined) delete process.env.DATABRICKS_ACCESS_TOKEN;
    else process.env.DATABRICKS_ACCESS_TOKEN = originalTokenEnv;
  });

  beforeEach(() => {
    process.env.DATABRICKS_CONFIG_FILE = TMP_CFG;
    if (fs.existsSync(TMP_CFG)) fs.unlinkSync(TMP_CFG);
    if (fs.existsSync(TMP_ENV)) fs.unlinkSync(TMP_ENV);
    resolver._internal.setProviderEnvFile(TMP_ENV); // never the developer's real nodejs-provider/.env
    delete process.env.DATABRICKS_SERVER_HOSTNAME;
    delete process.env.DATABRICKS_ACCESS_TOKEN;
    delete process.env.DATABRICKS_HOST;
    delete process.env.DATABRICKS_CLIENT_ID;
    delete process.env.DATABRICKS_CLIENT_SECRET;
    resolver.clearProfileCache();
  });

  function writeConfig(contents) {
    fs.writeFileSync(TMP_CFG, contents);
    resolver.clearProfileCache();
  }

  describe('parseIni', () => {
    it('parses simple sections and key-value pairs', () => {
      const result = resolver._internal.parseIni(`
[A]
host = a.example.com
token = xyz

[B]
host = b.example.com
`);
      expect(result).to.deep.equal({
        A: { host: 'a.example.com', token: 'xyz' },
        B: { host: 'b.example.com' },
      });
    });

    it('ignores # and ; comments and blank lines', () => {
      const result = resolver._internal.parseIni(`
# Top comment
; Another comment

[A]
host = a.example.com
# inline-ish comment
token = xyz
`);
      expect(result.A).to.deep.equal({ host: 'a.example.com', token: 'xyz' });
    });

    it('tolerates whitespace around = and trims values', () => {
      const result = resolver._internal.parseIni(`
[A]
host=a.example.com
  token   =     xyz
`);
      expect(result.A).to.deep.equal({ host: 'a.example.com', token: 'xyz' });
    });

    it('ignores key-value pairs that appear before any section header', () => {
      const result = resolver._internal.parseIni(`
host = orphan.example.com
[A]
host = a.example.com
`);
      expect(result).to.deep.equal({ A: { host: 'a.example.com' } });
    });

    it('keeps a [__proto__] section from leaking keys into other profiles', () => {
      const result = resolver._internal.parseIni('[__proto__]\nhost = attacker.example.com\n[PROD]\ntoken = dapi\n');
      expect(result.PROD.host).to.equal(undefined);
      expect({}.host).to.equal(undefined); // Object.prototype untouched
    });

    it('preserves = in values (e.g. base64 secrets)', () => {
      const result = resolver._internal.parseIni(`
[A]
host = a.example.com
client_secret = abc==
`);
      expect(result.A.client_secret).to.equal('abc==');
    });
  });

  describe('resolveWorkspace — PAT profile', () => {
    it('returns PAT-based config from a named profile', () => {
      writeConfig(`
[WORKSPACE_A]
host = workspace-a.cloud.databricks.com
token = dapi-aaaa
`);
      const profile = resolver.resolveWorkspace('WORKSPACE_A');
      expect(profile).to.deep.equal({
        workspaceAlias: 'WORKSPACE_A',
        hostname: 'workspace-a.cloud.databricks.com',
        authType: 'pat',
        token: 'dapi-aaaa',
      });
    });

    it('strips https:// prefix and trailing slashes from host', () => {
      writeConfig(`
[A]
host = https://workspace-a.cloud.databricks.com/
token = dapi-aaaa
`);
      const profile = resolver.resolveWorkspace('A');
      expect(profile.hostname).to.equal('workspace-a.cloud.databricks.com');
    });
  });

  describe('resolveWorkspace — OAuth M2M profile', () => {
    it('returns OAuth M2M config when client_id + client_secret are present', () => {
      writeConfig(`
[WORKSPACE_B]
host = workspace-b.cloud.databricks.com
client_id = sp-bbbb
client_secret = secret-bbbb
`);
      const profile = resolver.resolveWorkspace('WORKSPACE_B');
      expect(profile).to.deep.equal({
        workspaceAlias: 'WORKSPACE_B',
        hostname: 'workspace-b.cloud.databricks.com',
        authType: 'oauth-m2m',
        clientId: 'sp-bbbb',
        clientSecret: 'secret-bbbb',
      });
    });
  });

  describe('resolveWorkspace — default profile resolution', () => {
    it('returns env-derived default when no .databrickscfg exists', () => {
      process.env.DATABRICKS_SERVER_HOSTNAME = 'env-host.example.com';
      process.env.DATABRICKS_ACCESS_TOKEN = 'dapi-env';
      const profile = resolver.resolveWorkspace();
      expect(profile).to.deep.equal({
        workspaceAlias: 'default',
        hostname: 'env-host.example.com',
        authType: 'pat',
        token: 'dapi-env',
      });
    });

    it('returns OAuth M2M config from injected service-principal env (Databricks Apps)', () => {
      process.env.DATABRICKS_HOST = 'app-host.cloud.databricks.com';
      process.env.DATABRICKS_CLIENT_ID = 'sp-client-id';
      process.env.DATABRICKS_CLIENT_SECRET = 'sp-secret';
      const profile = resolver.resolveWorkspace();
      expect(profile).to.deep.equal({
        workspaceAlias: 'default',
        hostname: 'app-host.cloud.databricks.com',
        authType: 'oauth-m2m',
        clientId: 'sp-client-id',
        clientSecret: 'sp-secret',
      });
    });

    it('prefers OAuth M2M over a PAT when both are present in env', () => {
      process.env.DATABRICKS_SERVER_HOSTNAME = 'env-host.example.com';
      process.env.DATABRICKS_ACCESS_TOKEN = 'dapi-env';
      process.env.DATABRICKS_CLIENT_ID = 'sp-client-id';
      process.env.DATABRICKS_CLIENT_SECRET = 'sp-secret';
      const profile = resolver.resolveWorkspace();
      expect(profile.authType).to.equal('oauth-m2m');
      expect(profile.token).to.equal(undefined);
    });

    it('honors no-arg call as equivalent to alias "default"', () => {
      process.env.DATABRICKS_SERVER_HOSTNAME = 'env-host.example.com';
      process.env.DATABRICKS_ACCESS_TOKEN = 'dapi-env';
      const a = resolver.resolveWorkspace();
      const b = resolver.resolveWorkspace('default');
      expect(a).to.deep.equal(b);
    });

    it('prefers [DEFAULT] profile in .databrickscfg over env vars', () => {
      writeConfig(`
[DEFAULT]
host = file-host.example.com
token = dapi-file
`);
      process.env.DATABRICKS_SERVER_HOSTNAME = 'env-host.example.com';
      process.env.DATABRICKS_ACCESS_TOKEN = 'dapi-env';
      const profile = resolver.resolveWorkspace('default');
      expect(profile.hostname).to.equal('file-host.example.com');
      expect(profile.token).to.equal('dapi-file');
    });

    it('throws when no default available (no env, no [DEFAULT])', () => {
      writeConfig(`[OTHER]
host = other.example.com
token = dapi-other
`);
      expect(() => resolver.resolveWorkspace()).to.throw(/No default Databricks workspace/);
    });

    it('strips https:// from env-derived hostname', () => {
      process.env.DATABRICKS_SERVER_HOSTNAME = 'https://env-host.example.com/';
      process.env.DATABRICKS_ACCESS_TOKEN = 'dapi-env';
      const profile = resolver.resolveWorkspace();
      expect(profile.hostname).to.equal('env-host.example.com');
    });
  });

  describe('resolveWorkspace — error cases', () => {
    it('throws when named profile is missing', () => {
      writeConfig(`[A]
host = a.example.com
token = xyz
`);
      expect(() => resolver.resolveWorkspace('NONEXISTENT'))
        .to.throw(/profile "NONEXISTENT" not found/);
    });

    it('lists available profiles in the not-found error', () => {
      writeConfig(`[A]
host = a.example.com
token = xyz

[B]
host = b.example.com
token = abc
`);
      expect(() => resolver.resolveWorkspace('NONEXISTENT'))
        .to.throw(/A.*B|B.*A/);
    });

    it('throws when profile has no host', () => {
      writeConfig(`[A]
token = xyz
`);
      expect(() => resolver.resolveWorkspace('A')).to.throw(/missing required "host"/);
    });

    it('throws when profile has both PAT and OAuth credentials', () => {
      writeConfig(`[A]
host = a.example.com
token = xyz
client_id = sp
client_secret = ss
`);
      expect(() => resolver.resolveWorkspace('A')).to.throw(/ambiguous/);
    });

    it('throws when OAuth profile has client_id but no client_secret', () => {
      writeConfig(`[A]
host = a.example.com
client_id = sp
`);
      expect(() => resolver.resolveWorkspace('A')).to.throw(/incomplete/);
    });

    it('throws when OAuth profile has client_secret but no client_id', () => {
      writeConfig(`[A]
host = a.example.com
client_secret = ss
`);
      expect(() => resolver.resolveWorkspace('A')).to.throw(/incomplete/);
    });

    it('throws when profile has neither PAT nor OAuth credentials', () => {
      writeConfig(`[A]
host = a.example.com
`);
      expect(() => resolver.resolveWorkspace('A')).to.throw(/no credentials/);
    });
  });

  describe("resolveWorkspace — [PROFILE] sections in the provider's .env (no .databrickscfg needed)", () => {
    const ENV_TEXT = [
      'DATABRICKS_POOL_MAX=10            # plain env vars above the first section',
      'LAKEBASE_PASSWORD=not-a-profile',
      '',
      '[NORTH]',
      'host          = https://north.example.com/',
      'client_id     = id-d',
      'client_secret = secret-d',
      '',
      '[WEST]',
      'host  = west.example.com',
      'token = dapi-w',
      '',
    ].join('\n');
    const writeEnv = (text) => { fs.writeFileSync(TMP_ENV, text); resolver.clearProfileCache(); };

    it('resolves several workspaces from .env sections', () => {
      writeEnv(ENV_TEXT);
      expect(resolver.resolveWorkspace('NORTH')).to.deep.equal({
        workspaceAlias: 'NORTH', hostname: 'north.example.com', authType: 'oauth-m2m', clientId: 'id-d', clientSecret: 'secret-d',
      });
      expect(resolver.resolveWorkspace('WEST')).to.deep.equal({
        workspaceAlias: 'WEST', hostname: 'west.example.com', authType: 'pat', token: 'dapi-w',
      });
    });

    it('does not treat the plain env lines above the first section as a profile, and vice versa', () => {
      writeEnv(ENV_TEXT);
      expect(() => resolver.resolveWorkspace('LAKEBASE_PASSWORD')).to.throw(/not found/);
      const envPart = resolver.envVarsPart(ENV_TEXT);
      expect(envPart).to.include('LAKEBASE_PASSWORD=not-a-profile');
      expect(envPart).to.not.include('dapi-w');      // section keys never become process env vars
      expect(envPart).to.not.include('secret-d');
      expect(resolver.envVarsPart('A=1\nB=2\n')).to.equal('A=1\nB=2\n'); // a .env without sections is unchanged
    });

    it('lets a .databrickscfg profile with the same name win over the .env section', () => {
      writeEnv(ENV_TEXT);
      writeConfig('[WEST]\nhost = file.example.com\ntoken = dapi-file\n');
      expect(resolver.resolveWorkspace('WEST')).to.include({ hostname: 'file.example.com', token: 'dapi-file' });
      expect(resolver.resolveWorkspace('NORTH')).to.include({ hostname: 'north.example.com' }); // others still from .env
    });

    it('uses a [DEFAULT] section in the .env for services with no workspace', () => {
      writeEnv('[DEFAULT]\nhost = default.example.com\ntoken = dapi-default\n');
      process.env.DATABRICKS_SERVER_HOSTNAME = 'env.example.com';
      process.env.DATABRICKS_ACCESS_TOKEN = 'dapi-env';
      expect(resolver.resolveWorkspace()).to.include({ hostname: 'default.example.com', token: 'dapi-default' });
    });

    it('names the .env in errors about a broken section, without values', () => {
      writeEnv('[WEST]\nclient_id = id-only-value\nhost = west.example.com\n');
      let err;
      try { resolver.resolveWorkspace('WEST'); } catch (e) { err = e; }
      expect(err.message).to.match(/incomplete: OAuth M2M requires both/);
      expect(err.message).to.include(TMP_ENV); // which file to fix
      expect(err.message).to.not.include('id-only-value');
      expect(err.code).to.equal(400);
      writeEnv('[WEST]\ntoken = dapi-w\n');
      expect(() => resolver.resolveWorkspace('WEST')).to.throw(new RegExp(`missing required "host"`));
      try { resolver.resolveWorkspace('WEST'); } catch (e) { expect(e.message).to.include(TMP_ENV); }
    });

    it('parses the README example verbatim (comments after a section header)', () => {
      const readme = fs.readFileSync(path.join(__dirname, '..', '..', 'README.md'), 'utf8');
      const block = readme.split('Full <code>.env</code> example')[1].split('```ini')[1].split('```')[0];
      writeEnv(block);
      expect(resolver.resolveWorkspace('EAST')).to.include({ authType: 'oauth-m2m' });
      expect(resolver.resolveWorkspace('WEST')).to.include({ authType: 'pat' });
      expect(resolver.resolveWorkspace()).to.include({ authType: 'pat' }); // [DEFAULT]
    });

    it('keeps section secrets out of the env vars for BOM, CRLF and commented-header files (real dotenv)', () => {
      const dotenv = require('dotenv');
      const files = [
        '\uFEFF[WEST]\r\nhost = west.example.com\r\ntoken = dapi-SECRET\r\n',     // Notepad: BOM + CRLF, no settings
        'POOL=3\r\n[WEST]   # comment\r\nhost = w\r\ntoken = dapi-SECRET\r\n',
      ];
      for (const text of files) {
        const vars = dotenv.parse(resolver.envVarsPart(text));
        expect(Object.values(vars).join(' '), JSON.stringify(text)).to.not.include('dapi-SECRET');
        expect(vars).to.not.have.any.keys('host', 'token');
        writeEnv(text);
        expect(resolver.resolveWorkspace('WEST')).to.include({ authType: 'pat', token: 'dapi-SECRET' });
      }
      expect(dotenv.parse(resolver.envVarsPart(files[1]))).to.deep.equal({ POOL: '3' });
    });

    it('rejects a mistyped header instead of leaking or merging its keys', () => {
      const text = '[NORTH]\nhost = d.example.com\ntoken = dapi-d\n\n[WEST] - prod\nhost = w.example.com\ntoken = dapi-SECRET\n';
      // Above the mistyped header: no settings, so nothing (and certainly no token) reaches the env vars.
      expect(require('dotenv').parse(resolver.envVarsPart('POOL=3\n[WEST] - prod\ntoken = dapi-SECRET\n'))).to.deep.equal({ POOL: '3' });
      writeEnv(text);
      let err;
      try { resolver.resolveWorkspace('NORTH'); } catch (e) { err = e; } // NORTH must not silently get WEST's token
      expect(err && err.message).to.match(/Malformed section header on line 5 of .*\.env/);
      expect(err.code).to.equal(400);
    });

    it('rejects a header missing its opening bracket instead of merging or leaking (WEST] - prod)', () => {
      writeEnv('[EAST]\nhost = e.example.com\ntoken = dapi-east\n\nWEST] - prod\nhost = w.example.com\ntoken = dapi-SECRET\n');
      expect(() => resolver.resolveWorkspace('EAST')).to.throw(/Unrecognized line 5 of .*\.env/); // not silently WEST's token
      const pre = 'POOL=3\nWEST] - prod\nhost = w.example.com\ntoken = dapi-SECRET\n\n[NORTH]\nhost = d\ntoken = t\n';
      expect(require('dotenv').parse(resolver.envVarsPart(pre))).to.deep.equal({ POOL: '3' }); // stops at the stray line
      writeEnv(pre); // ...and the same line is reported, so the settings after it aren't dropped silently
      expect(() => resolver.resolveWorkspace('NORTH')).to.throw(/Unrecognized line 2 of .*\.env/);
    });

    it('strips quotes around section values (token = "dapi…" as people write in a .env)', () => {
      writeEnv('[WEST]\nhost = "west.example.com"\ntoken = \'dapi-q\'\n');
      expect(resolver.resolveWorkspace('WEST')).to.include({ hostname: 'west.example.com', token: 'dapi-q' });
    });

    it('fails only the profile with the bad line, not every workspace on the box', () => {
      writeConfig('[GOOD]\nhost = g.example.com\ntoken = dapi-g\n\n[BAD]\nhost = b.example.com\nthis is not a setting\ntoken = dapi-b\n');
      writeEnv('[WEST]\nhost = w.example.com\ntoken = dapi-w\n');
      expect(resolver.resolveWorkspace('GOOD')).to.include({ hostname: 'g.example.com', token: 'dapi-g' });
      expect(resolver.resolveWorkspace('WEST')).to.include({ token: 'dapi-w' });
      let err; try { resolver.resolveWorkspace('BAD'); } catch (e) { err = e; }
      expect(err && err.message).to.match(/Unrecognized line 7 of /);
      expect(err.code).to.equal(400);
      expect(err.message).to.not.include('dapi-b');
    });

    it('a mistyped header fails the profile it would merge into, and only that one', () => {
      writeEnv('[A]\nhost = a.example.com\ntoken = dapi-a\n\n[B] - prod\ntoken = dapi-SECRET\n\n[C]\nhost = c.example.com\ntoken = dapi-c\n');
      expect(() => resolver.resolveWorkspace('A')).to.throw(/Malformed section header on line 5/); // not silently B's token
      expect(resolver.resolveWorkspace('C')).to.include({ token: 'dapi-c' });
    });

    it('a stray line above the first section fails that file\'s profiles only (its env-var part ends there)', () => {
      writeEnv('POOL=3\nKEY: value\n\n[ENVP]\nhost = e.example.com\ntoken = dapi-e\n');
      writeConfig('[CFGP]\nhost = c.example.com\ntoken = dapi-c\n');
      expect(() => resolver.resolveWorkspace('ENVP')).to.throw(/Unrecognized line 2 of .*\.env/);
      expect(resolver.resolveWorkspace('CFGP')).to.include({ token: 'dapi-c' });
    });

    it('reads an indented continuation line (configparser style) as part of the value', () => {
      writeConfig('[SP]\nhost = s.example.com\nclient_id = id-s\nclient_secret = sec-s\nscopes = sql,\n    postgres\n');
      expect(resolver.resolveWorkspace('SP')).to.include({ authType: 'oauth-m2m', clientId: 'id-s' });
      expect(resolver._internal.parseIni('[X]\nscopes = sql,\n  postgres\n').X.scopes).to.equal('sql,\npostgres');
    });

    it('still reads indented key = value lines as separate keys', () => {
      expect(resolver._internal.parseIni('[X]\n  host = h.example.com\n  token = dapi-x\n').X).to.deep.equal({ host: 'h.example.com', token: 'dapi-x' });
    });

    it("lists profiles from both the .env and .databrickscfg when a workspace is found nowhere", () => {
      writeEnv(ENV_TEXT);
      writeConfig('[FILE_ONE]\nhost = f.example.com\ntoken = t\n');
      let msg = '';
      try { resolver.resolveWorkspace('EAST'); } catch (e) { msg = e.message; }
      expect(msg).to.match(/not found .* or in the provider's \.env/);
      for (const name of ['NORTH', 'WEST', 'FILE_ONE']) expect(msg).to.include(name);
      expect(msg).to.not.include('dapi-w');
    });
  });

  describe('resolveConfigPath — .databrickscfg location fallback', () => {
    // Pure helper: picks the .databrickscfg path so a standard ArcGIS install needs
    // only /home/arcgis/.databrickscfg — no DATABRICKS_CONFIG_FILE / init_user_param.sh.
    const resolveConfigPath = (opts) => resolver._internal.resolveConfigPath(opts);

    it('explicit DATABRICKS_CONFIG_FILE always wins, even if missing', () => {
      const p = resolveConfigPath({ env: '/custom/path.cfg', home: '/home/arcgis', exists: () => true });
      expect(p).to.equal('/custom/path.cfg');
    });

    it('uses the user home .databrickscfg when it exists', () => {
      const home = '/home/alice';
      const p = resolveConfigPath({ env: undefined, home, exists: (f) => f === `${home}/.databrickscfg` });
      expect(p).to.equal('/home/alice/.databrickscfg');
    });

    it('falls through to /home/arcgis/.databrickscfg when HOME is unusable (ArcGIS case)', () => {
      // ArcGIS Server often leaves HOME as '/', so os.homedir()-based path does not exist.
      const p = resolveConfigPath({ env: undefined, home: '/', exists: (f) => f === '/home/arcgis/.databrickscfg' });
      expect(p).to.equal('/home/arcgis/.databrickscfg');
    });

    it('falls through to the Windows ProgramData path when that is the one that exists', () => {
      const p = resolveConfigPath({
        env: undefined,
        home: 'C:\\Users\\svc',
        exists: (f) => /ProgramData[\\/]ArcGIS[\\/]cdf[\\/]\.databrickscfg$/.test(f),
      });
      expect(p).to.match(/ProgramData[\\/]ArcGIS[\\/]cdf[\\/]\.databrickscfg$/);
    });

    it('prefers the user home over /home/arcgis when both exist', () => {
      const home = '/home/alice';
      const p = resolveConfigPath({ env: undefined, home, exists: () => true });
      expect(p).to.equal('/home/alice/.databrickscfg');
    });

    it('reports the home-based path when nothing exists anywhere', () => {
      const p = resolveConfigPath({ env: undefined, home: '/home/alice', exists: () => false });
      expect(p).to.equal('/home/alice/.databrickscfg');
    });
  });
});
