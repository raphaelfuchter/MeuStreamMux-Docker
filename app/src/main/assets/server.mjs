import http from 'node:http';
import { isIPv4 } from 'node:net';
import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { execFile, spawn as nativeSpawn } from 'node:child_process';
import { inspect, promisify } from 'node:util';
import { readFile, writeFile, rename, mkdtemp, open, readdir, rm, stat, statfs, copyFile } from 'node:fs/promises';
import { createReadStream, existsSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { tmpdir, networkInterfaces, freemem } from 'node:os';
import { fileURLToPath } from 'node:url';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createInterface } from 'node:readline';

const root = fileURLToPath(new URL('.', import.meta.url));
function logRuntimeError(stage, error) {
  const detail = String(error?.message || error).replace(/https?:\/\/[^\s"'<>]+|\/hls\/[\w.-]+/gi, '[URL privada]');
  console.error('[%s] %s: %s', stage, error?.code || error?.name || 'erro', detail.slice(0, 500));
}
let checkpointVocalTelemetry = () => {};
const runtimeFaults = { uncaughtException: 0, unhandledRejection: 0, last: null };
function handleRuntimeFault(stage, error) {
  // Last-resort guard for recoverable JS failures. Never log FFmpeg arguments,
  // response bodies or headers here, and never throw from the error handler.
  try {
    runtimeFaults[stage]++;
    const code = String(error?.code || error?.name || 'Error');
    runtimeFaults.last = { stage, code: /^[A-Za-z0-9_]+$/.test(code) ? code : 'Error', at: Date.now() };
    console.error('[%s] %s', stage, runtimeFaults.last.code);
  } catch { /* A diagnostic failure must not throw another exception. */ }
  try { checkpointVocalTelemetry(); } catch { /* Best effort only. */ }
}
process.on('uncaughtException', error => handleRuntimeFault('uncaughtException', error));
process.on('unhandledRejection', error => handleRuntimeFault('unhandledRejection', error));
const pendingChildren = new Set();
let shuttingDown = false;
const runFile = promisify(execFile);
const rememberChild = child => {
  pendingChildren.add(child);
  child.once('close', () => pendingChildren.delete(child));
  return child;
};
const mediaEnv = { ...process.env };
for (const name of ['LD_LIBRARY_PATH', 'SSL_CERT_FILE', 'CURL_CA_BUNDLE', 'NODE_EXTRA_CA_CERTS', 'TMPDIR']) {
  if (process.env[name]) mediaEnv[name] = process.env[name];
}
const spawn = (file, args, options) => {
  if (shuttingDown) throw new Error('Servidor encerrando');
  return rememberChild(nativeSpawn(file, args, { ...options, env: mediaEnv }));
};
function exec(file, args, options) {
  if (shuttingDown) return Promise.reject(new Error('Servidor encerrando'));
  const result = runFile(file, args, { ...options, env: mediaEnv });
  rememberChild(result.child);
  return result;
}
process.once('SIGTERM', () => {
  shuttingDown = true;
  const children = [...pendingChildren];
  const fallback = setTimeout(() => {
    for (const child of pendingChildren) child.kill('SIGKILL');
    process.exit(0);
  }, 2500);
  Promise.all(children.map(child => new Promise(done => {
    child.once('close', done);
    child.kill();
  }))).then(() => {
    clearTimeout(fallback);
    process.exit(0);
  });
});
let port = Number(process.env.PORT || 7000);
function binary(name) {
  const executable = join(root, 'bin', name + '.exe');
  return existsSync(executable) ? executable : name;
}
const configuredFfmpeg = process.env.FFMPEG_PATH || process.env.FFMPEG;
const ffmpeg = configuredFfmpeg && /[\\/]/.test(configuredFfmpeg)
  ? resolve(configuredFfmpeg) : configuredFfmpeg || binary('ffmpeg');
const ffprobe = process.env.FFPROBE_PATH || process.env.FFPROBE || binary('ffprobe');
const lan = process.env.STREAMMUX_IP || Object.values(networkInterfaces()).flat().find(
  item => item.family === 'IPv4' && !item.internal
)?.address || '127.0.0.1';
let lanOrigin = 'http://' + lan + ':' + port;
let localOrigin = 'http://localhost:' + port;
let publicOrigin = process.env.STREAMMUX_ORIGIN ? new URL(process.env.STREAMMUX_ORIGIN).origin : lanOrigin;
// Essencial Docker: libera o painel /configure via LAN e proxy HTTPS (STREAMMUX_ALLOW_LAN).
const allowLanPanel = ['1', 'true', 'yes'].includes(String(process.env.STREAMMUX_ALLOW_LAN || '').toLowerCase());
const dataDir = process.env.DATA_DIR || root;
const stateFile = join(dataDir, 'config.local.json');
const key = () => randomBytes(24).toString('hex');
let config = { addons: [], language: 'pt-BR', token: key() };
try {
  config = JSON.parse(await readFile(stateFile, 'utf8'));
} catch (error) {
  if (error.code !== 'ENOENT') throw error;
  await writeFile(stateFile, JSON.stringify(config, null, 2), { mode: 0o600, flag: 'wx' });
}
if (config.ptBrOnlyMode === undefined) {
  config.ptBrOnlyMode = true;
  const temporary = stateFile + '.' + process.pid + '.tmp';
  try {
    await writeFile(temporary, JSON.stringify(config, null, 2), { mode: 0o600 });
    await rename(temporary, stateFile);
  } catch (error) {
    await rm(temporary, { force: true }).catch(() => {});
    console.warn('[config] modo PT-BR nao gravado: %s', error.code || error.name);
  }
}
const toolsReady = Promise.all([['ffprobe', ffprobe], ['ffmpeg', ffmpeg]].map(async ([name, binary]) => {
  try {
    const { stdout } = await exec(binary, ['-version'], { timeout: 5000, windowsHide: true });
    mediaLog(name, stdout.split(/\r?\n/, 1)[0]);
    return true;
  } catch (error) {
    mediaLog(name, error.stderr || failureReason(error));
    return false;
  }
})).then(results => results.every(Boolean));
const manifest = {
  id: 'local.meustreammux', version: '1.6.0', name: 'MeuStreamMux',
  description: 'Uma opção de reprodução com áudio em português.',
  resources: ['stream'], types: ['movie', 'series'], catalogs: [], idPrefixes: ['tt'],
  behaviorHints: { configurable: true, configurationRequired: false }
};
const streamTimeoutMs = 9500;
const progressIntervalMs = 150;
const streamCardLimit = 30;
const greenCardReserve = 8;
const vocalQueueLimit = 12;
const vocalConcurrency = 1;
const formatList = 'matroska,webm,mov,mp4,m4a,3gp,3g2,mj2,mpegts,mpeg,avi,flv,hls';
const playback = new Map();
const searches = new Map(); // Completed results only, in LRU order.
const activeSearches = new Map();
const maxActiveSearches = 12;
const readySearchLimit = 32;

function lookupSearch(id) {
  const active = activeSearches.get(id);
  if (active) return active;
  const ready = searches.get(id);
  if (!ready) return;
  searches.delete(id);
  if (ready.expiry <= Date.now() || (ready.preview.length && !ready.preview.some(pairAvailable))) return;
  searches.set(id, ready);
  return ready;
}

function cacheSearch(id, entry) {
  searches.delete(id);
  searches.set(id, entry);
  while (searches.size > readySearchLimit) searches.delete(searches.keys().next().value);
}

function forgetSearch(id) {
  searches.delete(id);
  const entry = activeSearches.get(id);
  activeSearches.delete(id);
  entry?.cancel();
}

function clearSearches() {
  for (const id of activeSearches.keys()) forgetSearch(id);
  searches.clear();
}
// Retain displayed pair descriptors independently of the short discovery cache.
// The durable audio-sync cache remains the authority for confirmed offsets.
const displayedPairs = new Map();
const displayedPairTTL = 24 * 60 * 60 * 1000;
const displayedTitleLimit = 64;
function rememberedPairs(identifier) {
  const entry = displayedPairs.get(identifier);
  if (!entry || entry.expiry <= Date.now()) {
    displayedPairs.delete(identifier);
    return [];
  }
  return [...entry.pairs.values()];
}
// Only confirmed external audio may return from history. Keep pending cards
// in selection order and never publish two alternatives for the same video.
function pollingSelection(latest, history, promoted) {
  const mode = selectedAudioMode(config);
  const confirmed = pair => cardSyncState(pair) === cardSyncStates.confirmed;
  const candidates = [...new Set([...(promoted ? [promoted] : []),
    ...latest.filter(confirmed), ...history.filter(confirmed), ...latest])];
  const eligible = visiblePairs(candidates.filter(pair => playablePair(pair) && finalCardEligible(pair) &&
    audioPriority(pair.audio.track, mode) > 0), config.profile);
  return distinctVideoPairs(eligible, false).slice(0, streamCardLimit);
}

function rememberDisplayed(identifier, options, promoted) {
  const pairs = new Map(rememberedPairs(identifier).map(pair =>
    [videoFingerprint(pair.video) + '/' + audioCardKey(pair.audio), pair]));
  for (const {pair} of options) {
    const key = videoFingerprint(pair.video) + '/' + audioCardKey(pair.audio);
    pairs.delete(key);
    pairs.set(key, pair);
  }
  const ranked = [...pairs].reverse().filter(([, pair]) => pairAvailable(pair))
    .sort((a, b) => Number(cardSyncState(b[1]) === cardSyncStates.confirmed) -
      Number(cardSyncState(a[1]) === cardSyncStates.confirmed));
  const history = new Map(ranked.slice(0, streamCardLimit * 3));
  const previous = displayedPairs.get(identifier)?.latest || [];
  const greens = [...previous].filter(pair => cardSyncState(pair) === cardSyncStates.confirmed);
  const latest = pollingSelection([...greens, ...options.map(option => option.pair)], [...history.values()], promoted);
  displayedPairs.delete(identifier);
  displayedPairs.set(identifier, { expiry: Date.now() + displayedPairTTL, pairs: history, latest: new Set(latest) });
  while (displayedPairs.size > displayedTitleLimit) displayedPairs.delete(displayedPairs.keys().next().value);
}
const episodePrefetches = new Map();
let episodeCollection, episodeSondage;
const quarantined = new Map();
const quarantineDuration = 12 * 60 * 60 * 1000;
let activeJobs = 0;
let activeProbes = 0;
const probeBatchSize = 4;
const probeConcurrency = () => hasActiveHls() ? 1 : probeBatchSize;
const audioProviderTarget = 4;
// Filename clues prioritize discovery. Only track metadata can confirm the new aliases.
function audioProbeTier(label) {
  const text = label.replaceAll('_', ' ');
  if (/🇧🇷|\b(?:pt[ .-]?br|dub(?:lad[oa]s?)?|bludv|comando|lapumia)\b/iu.test(text)) return 4;
  if (/\b(?:ptb|bra|en[ .-]+pt|dual(?:[ .-]?audio)?|portugu[eê]s|portuguese|brazil|brazuca|mico[ .-]?le[aã]o(?:dublado)?)\b/iu.test(text)) return 3;
  if (/\b(?:multi(?:[ .-]?audio)?|tri[ .-]?audio|latam)\b/i.test(text)) return 2;
  return dubbedAudioHint.test(text) ? 1 : 0;
}
const probeWaiters = new Set();
const probeFlights = new Map();
const pendingCleanup = new Set();
const pendingSegmentCleanup = new Set();
const hlsReaders = new Map();
let hlsUsageSample;
const maxStreams = () => [1, 2, 4, 6].includes(config.maxConcurrentStreams) ? config.maxConcurrentStreams : 4;
const sessionIdle = 15 * 60 * 1000;
const segmentIdleMs = 2 * 60 * 1000;
const sweepInterval = 15000;
let saving = false;
let lastBackgroundPairAt = 0;

const probeCachePath = join(dataDir, 'probe-cache.json');
const probeCacheTTL = 24 * 60 * 60 * 1000;
const probeCacheLimit = 1000;
const probeCache = new Map();
let probeCacheGeneration = 0;
let probeCacheTimer;
let probeCacheWrite = Promise.resolve();

function pruneProbeCache() {
  let changed = false;
  for (const [key, item] of probeCache) {
    if (item.expires > Date.now()) continue;
    probeCache.delete(key);
    changed = true;
  }
  return changed;
}

async function writeCacheAtomically(path, entries) {
  const temporary = path + '.' + process.pid + '.' + randomBytes(6).toString('hex') + '.tmp';
  try {
    const file = await open(temporary, 'wx', 0o600);
    try {
      await file.writeFile(JSON.stringify(entries), 'utf8');
      await file.sync();
    } finally { await file.close(); }
    for (let attempt = 0; ; attempt++) {
      try { await rename(temporary, path); break; }
      catch (error) {
        if (attempt >= 2 || !['EBUSY', 'EPERM', 'EACCES'].includes(error.code)) throw error;
        await new Promise(resolve => setTimeout(resolve, 50 * (attempt + 1)));
      }
    }
  } finally { await rm(temporary, { force: true }).catch(() => {}); }
}

async function readCacheEntries(path, maxBytes, initial = []) {
  try {
    if ((await stat(path)).size > maxBytes) throw new SyntaxError('cache too large');
    const entries = JSON.parse((await readFile(path, 'utf8')).replace(/^\uFEFF/, ''));
    if (!Array.isArray(entries) || entries.some(row => !Array.isArray(row) ||
        row.length !== 2 || typeof row[0] !== 'string' || row[1] == null)) {
      throw new SyntaxError('invalid cache entries');
    }
    return entries;
  } catch (error) {
    if (error.code === 'ENOENT') return initial;
    if (!(error instanceof SyntaxError)) throw error;
    const backup = path + '.corrupt-' + Date.now() + '-' + randomBytes(4).toString('hex') + '.bak';
    await copyFile(path, backup);
    await writeCacheAtomically(path, initial);
    console.warn('[cache] arquivo corrompido preservado e recriado');
    return initial;
  }
}

function flushProbeCache() {
  clearTimeout(probeCacheTimer);
  probeCacheTimer = undefined;
  const write = probeCacheWrite.then(async () => {
    await writeCacheAtomically(probeCachePath, [...probeCache]);
  });
  probeCacheWrite = write.catch(error => console.warn('[sonda] cache: %s', error.code || error.name));
  return write;
}

function scheduleProbeCacheWrite() {
  probeCacheTimer ??= setTimeout(() => flushProbeCache().catch(() => {}), 500).unref();
}

try {
  const entries = await readCacheEntries(probeCachePath, 12 * 1024 * 1024);
  if (!Array.isArray(entries)) throw new Error('cache inválido');
  for (const [key, item] of entries.slice(-probeCacheLimit)) {
    if (/^[a-f0-9]{64}$/.test(key) && Number.isFinite(item?.expires) &&
        ((Number.isFinite(item.duration) && item.duration > 0 && Array.isArray(item.tracks)) ||
         (item.vocalOffsets && typeof item.vocalOffsets === 'object' && !Array.isArray(item.vocalOffsets)))) {
      probeCache.set(key, item);
    }
  }
  if (pruneProbeCache() || entries.length !== probeCache.size) scheduleProbeCacheWrite();
} catch (error) {
  if (error.code !== 'ENOENT') console.warn('[sonda] cache ignorado: %s', error.code || error.message);
}

// Discovery creates new source objects and rank creates fresh tracks/pairs each round.
// Only cache immutable projections. Never memoize availability, sync results or scores.
function memoByIdentity(project) {
  const values = new WeakMap();
  return object => {
    if (!values.has(object)) values.set(object, project(object));
    return values.get(object);
  };
}

const probeCacheKey = memoByIdentity(stream =>
  createHash('sha256').update(JSON.stringify([stream.url, Object.entries(stream.headers).sort()])).digest('hex'));

function retainProbeTracks(tracks) {
  return tracks.filter(track => ['audio', 'video', 'subtitle'].includes(track.codec_type)).map(track => {
    const { index, codec_type, codec_name, profile, width, height, duration, color_transfer, avg_frame_rate,
      r_frame_rate, channels, channel_layout, sample_rate, tags, disposition, side_data_list } = track;
    return { index, codec_type, codec_name, profile, width, height, duration, color_transfer, avg_frame_rate,
      r_frame_rate, channels, channel_layout, sample_rate, bit_rate: track.bit_rate, color_primaries: track.color_primaries,
      tags: { language: tags?.language, title: tags?.title?.slice(0, 256), DURATION: tags?.DURATION, duration: tags?.duration },
      disposition: { attached_pic: disposition?.attached_pic, comment: disposition?.comment, default: disposition?.default,
        forced: Number(disposition?.forced) === 1 ? 1 : 0 },
      side_data_list: side_data_list?.map(({ side_data_type, dv_profile, bl_present_flag, dv_bl_signal_compatibility_id }) =>
        ({ side_data_type, dv_profile, bl_present_flag, dv_bl_signal_compatibility_id })) };
  });
}


function sourceURL(value) {
  const url = new URL(value);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) {
    throw new Error('Use uma URL HTTP ou HTTPS sem usuário e senha.');
  }
  url.hash = '';
  return url;
}

async function collect(body, limit) {
  return JSON.parse(await collectText(body, limit));
}

async function collectText(body, limit) {
  let bytes = 0;
  const chunks = [];
  for await (const chunk of body) {
    bytes += chunk.length;
    if (bytes > limit) throw new Error('Resposta ou formulário acima do limite.');
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString('utf8');
}

function logAddonError(host, stage, error) {
  const redact = value => value.replace(/https?:\/\/[^\s"'<>]+/gi, '[URL privada]');
  console.warn('[addon] %s etapa=%s\n%s\nCausa: %s', host, stage,
    redact(String(error.stack || error)),
    redact(inspect(error.cause, { depth: null, maxArrayLength: null, colors: false })));
}

const addonHeaders = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
  Accept: 'application/json, text/plain, */*',
  'Accept-Language': 'pt-BR,pt;q=0.9,en;q=0.8'
};

function fetchAddon(url, signal) {
  const headers = addonRole(url.hostname) === 'proxy' && /\/stream\//.test(url.pathname)
    ? { ...addonHeaders, Accept: 'application/json', 'Cache-Control': 'no-cache' }
    : addonHeaders;
  return fetch(url, { method: 'GET', headers, signal });
}

// Key health by origin and configuration, never store a provider credential in diagnostics.
const providerHealth = new Map();
const negativeMedia = new Map();
const healthKey = (...parts) => createHash('sha256').update(JSON.stringify(parts)).digest('hex');
const mediaFailureKey = memoByIdentity(source => healthKey(source.addonManifest, probeCacheKey(source)));

function rememberNegative(key, ms = 30000) {
  negativeMedia.delete(key);
  negativeMedia.set(key, Date.now() + ms);
  if (negativeMedia.size > 2048) negativeMedia.delete(negativeMedia.keys().next().value);
}
function negativeHit(key) {
  const until = negativeMedia.get(key);
  if (!until) return false;
  if (until > Date.now()) return true;
  negativeMedia.delete(key);
  return false;
}
function providerError(response) {
  const error = new Error('HTTP ' + response.status);
  error.status = response.status;
  const retry = response.headers.get('retry-after')?.trim();
  if (retry) error.retryAt = /^\d+$/.test(retry) ? Date.now() + Number(retry) * 1000 : Date.parse(retry);
  return error;
}

async function guardedProvider(key, signal, request) {
  let state = providerHealth.get(key);
  if (state && (state.until > Date.now() || state.testing)) throw new Error('Provedor em recuo temporário');
  // Only one recovery request may pass. Require two successes before full concurrency.
  if (state) state.testing = true;
  try {
    const result = await request();
    if (state && providerHealth.get(key) === state) {
      state.successes++;
      if (state.successes >= 2) providerHealth.delete(key);
    }
    return result;
  } catch (error) {
    const status = error.status;
    const transient = [429, 502, 503, 504].includes(status) ||
      error.name === 'TimeoutError' || (error instanceof TypeError && error.cause);
    if (transient && (!signal?.aborted || signal.reason?.name === 'TimeoutError')) {
      const current = providerHealth.get(key);
      const failures = Math.min(6, (current?.failures || 0) + 1);
      const delay = status === 429 ? 30000 : Math.min(120000, 5000 * 2 ** (failures - 1));
      const until = Number.isFinite(error.retryAt) && error.retryAt > Date.now()
        ? error.retryAt : Date.now() + delay;
      providerHealth.set(key, { failures, until: Math.max(until, current?.until || 0), successes: 0, testing: false });
      if (providerHealth.size > 512) providerHealth.delete(providerHealth.keys().next().value);
    }
    throw error;
  } finally {
    if (state) state.testing = false;
  }
}

async function upstream(url, signal, manifest) {
  const provider = healthKey(manifest ? 'streams' : 'meta', url.origin, manifest || url.pathname.split('/meta/')[0] + url.search);
  const negative = healthKey('response', url.href);
  if (negativeHit(negative)) throw new Error('Resposta inválida recente');
  return guardedProvider(provider, signal, async () => {
    try {
      const data = await readUpstream(url, signal, manifest ? 8 * 1024 * 1024 : undefined);
      if (manifest && !Array.isArray(data?.streams)) throw new SyntaxError('Resposta de addon inválida');
      return data;
    } catch (error) {
      if (error instanceof SyntaxError || [202, 204].includes(error.status)) rememberNegative(negative);
      throw error;
    }
  });
}

async function readUpstream(url, signal, maxBytes = 2 * 1024 * 1024) {
  let response;
  try {
    response = await fetchAddon(url, signal);
  } catch (error) {
    logAddonError(url.hostname, 'HTTP', error);
    if (signal.aborted || !(error instanceof TypeError) || !error.cause) throw error;
    await pause(300);
    signal.throwIfAborted();
    try {
      response = await fetchAddon(url, signal);
    } catch (retryError) {
      logAddonError(url.hostname, 'HTTP retry', retryError);
      throw retryError;
    }
  }
  try {
    if (!response.ok || response.status === 202 || !response.body) {
      await response.body?.cancel();
      throw providerError(response);
    }
    return await collect(Readable.fromWeb(response.body), maxBytes);
  } catch (error) {
    logAddonError(url.hostname, 'resposta', error);
    throw error;
  }
}

function inputOptions(probeSize = 4000000, analyzeDuration = 2500000, readTimeout = 6500000) {
  return ['-protocol_whitelist', 'http,https,tcp,tls,crypto,httpproxy', '-format_whitelist', formatList,
    '-rw_timeout', String(readTimeout), '-analyzeduration', String(analyzeDuration), '-probesize', String(probeSize)];
}

function mediaHeaders(supplied = {}) {
  const headers = { 'user-agent': addonHeaders['User-Agent'] };
  for (const [rawName, value] of Object.entries(supplied || {})) {
    const name = rawName.toLowerCase();
    if (!/^[a-z0-9!#$%&'*+.^_|~-]+$/.test(name) ||
        /^(?:host|connection|content-length|transfer-encoding|upgrade|keep-alive|te|trailer|range|accept-encoding|proxy-.+)$/.test(name) ||
        typeof value !== 'string' || !value.trim() || value.length > 8192 || /[^\t\x20-\x7e\x80-\xff]/.test(value)) continue;
    headers[name] = value.trim();
  }
  return headers;
}

function inputHeaders(stream) {
  return mediaHeaders(stream.behaviorHints?.proxyHeaders?.request);
}

const exclusiveAudioModes = ['pt-BR', 'es-419', 'en'];

function selectedAudioMode(settings) {
  if ([...exclusiveAudioModes, 'all'].includes(settings.audioMode)) return settings.audioMode;
  return settings.ptBrOnlyMode === false ? 'all' : 'pt-BR';
}

function audioLanguage(track) {
  const tag = String(track.tags?.language || '').trim().toLowerCase().replaceAll('_', '-');
  const title = String(track.tags?.title || '').toLowerCase().normalize('NFD').replace(/\p{Diacritic}/gu, '');
  if (/^(?:pt-pt)$/.test(tag) || /\b(?:portugal|pt[ -]pt)\b/.test(title)) return 'pt-PT';
  if (/^es-es$/.test(tag) || /\b(?:es[ -]es|espana)\b/.test(title)) return 'es-ES';
  if (/^(?:por|pt|pt-br|por-br|ptb|pob|bra|portugues|portuguese|dublado|nacional)$/.test(tag)) return 'pt-BR';
  if (/^(?:spa|es(?:-\w+)?|lat|latino|espanol|spanish|castellano)$/.test(tag)) return 'es-419';
  if (/^(?:eng|en(?:-\w+)?|english|original)$/.test(tag)) return 'en';
  if (/^[a-z]{2,3}(?:-[a-z0-9]{2,8})*$/.test(tag) && !/^(?:und|mis|mul|zxx)$/.test(tag)) {
    return ({ fra: 'fr', fre: 'fr', deu: 'de', ger: 'de', jpn: 'ja', ita: 'it' })[tag] || tag;
  }
  if (/\b(?:es[ ._-]?lat|es[ ._-]?419|espanol|spanish|castellano|latino|latam)\b/.test(title)) return 'es-419';
  if (/\b(?:pt[ ._-]?br|ptb|bra|portugues|portuguese|brasil|brazil|dublad[oa]|nacional)\b/.test(title)) return 'pt-BR';
  if (/\b(?:ingles|english|original)\b/.test(title)) return 'en';
  return 'und';
}

function audioLanguageName(code) {
  return ({ 'pt-BR': 'Português (PT-BR)', 'pt-PT': 'Português (PT-PT)', 'es-419': 'Español Latino',
    'es-ES': 'Español (España)', en: 'Inglês', und: 'Idioma não identificado' })[code] || code.toUpperCase();
}

function muxTrackLanguage(track) {
  const code = audioLanguage(track);
  return ({ 'pt-BR': 'por', 'pt-PT': 'por', 'es-419': 'spa', 'es-ES': 'spa', en: 'eng' })[code] ||
    (/^[a-z]{3}$/i.test(track.tags?.language || '') ? track.tags.language.toLowerCase() : 'und');
}

function audioPriority(track, mode) {
  const title = String(track.tags?.title || '').toLowerCase().normalize('NFD').replace(/\p{Diacritic}/gu, '');
  if (/commentary|comentario|audiodescri/.test(title) || track.disposition?.comment) return 0;
  const code = audioLanguage(track);
  if (mode === 'all') return code === 'pt-BR' ? 5 : code === 'und' ? 1 : 4;
  return code === mode ? 5 : 0;
}

const brazilianAddon = /\b(?:king[\s._-]*cine|fast[\s._-]*cine|best[\s._-]*cine|kydra(?:[\s._-]*web)?)\b/i;
const brazilianPlayerLabel = /\b(?:ligeirinho|bike|zap[\s._-]*zap|carnaval|pomfy|kairou|prime[\s._-]*flix|watch[\s._-]*play|embed[\s._-]*movies|rede[\s._-]*canais[\s._-]*builders)\b/i;
const explicitBrazilianDub = /\b(?:pt[\s._-]*br|dublad[oa]s?)\b/i;

function informationalStream(stream, url) {
  if (/(?:^|\.)(?:discord\.gg|discord(?:app)?\.com)$/i.test(url.hostname)) return true;
  const notice = /^\s*[^\p{L}\p{N}]*\s*(?:apoie\s+o\s+projeto|servidor\s+(?:do\s+)?discord|discord\s+do\s+servidor)\b/iu;
  return [stream.name, stream.title].some(value => typeof value === 'string' && notice.test(value));
}

const ptBrGroupLabel = /\bpt[\s._-]*br[ \t]+group\b/i;

function descriptionBrazilianAudio(description) {
  if (typeof description !== 'string') return false;
  return description.split(/\r?\n/).some(line =>
    /^[^\p{L}\p{N}]*(?:(?:audio|\u00e1udio|idiomas?)\s*[:\-]\s*)?pt[\s._-]*br\b/iu.test(line) &&
    !ptBrGroupLabel.test(line) && !/\b(?:legendas?|legendado|subs?|subtitles?)\b/i.test(line));
}

function inferBrazilianAudio(stream, tracks) {
  if (!stream.brazilianAudioHint) return tracks;
  const audio = tracks.filter(track => track.codec_type === 'audio' &&
    !track.disposition?.comment && !/commentary|coment[aá]rio|audiodescri/i.test(track.tags?.title || ''));
  const unknown = audio.filter(track => audioLanguage(track) === 'und');
  if (unknown.length !== 1 || audio.some(track => audioLanguage(track) === 'pt-BR')) return tracks;
  if (audio.length !== 1 && !(stream.descriptionBrazilianAudio && audio.length === 2 &&
      audio.some(track => audioLanguage(track) === 'en'))) return tracks;
  return tracks.map(track => track === unknown[0]
    ? { ...track, inferredLanguage: true, tags: { ...track.tags, language: 'pt-br' } } : track);
}

function tlsInputOptions(url) {
  const ca = mediaEnv.SSL_CERT_FILE;
  return ca && /^https:\/\//i.test(url) ? ['-ca_file', ca, '-tls_verify', '1'] : [];
}

function mediaLog(stage, value) {
  for (const line of String(value || '').split(/\r?\n/).slice(-8)) {
    const safe = line.replace(/https?:\/\/[^\s"'<>]+/gi, '[URL privada]')
      .replace(/\b(?:authorization|proxy-authorization|cookie|set-cookie)\s*:[^\r\n]*/gi, '[cabeçalho privado]')
      .replace(/\/(?:a|hls)\/[\w.-]+/gi, '/[token]')
      .replace(/\b(?:token|api[_-]?key|password|secret|signature|username)=[^&\s]+/gi, '[credencial]')
      .replace(/\/data\/(?:user\/\d+|data)\/[^\s"'<>]+/g, '[arquivo local]').trim();
    if (safe) console.warn('[%s] %s', stage, safe.slice(0, 400));
  }
}
function ffHeaders(headers) {
  const lines = Object.entries(mediaHeaders(headers)).map(([name, value]) => name + ': ' + value + '\r\n');
  return lines.length ? ['-headers', lines.join('')] : [];
}

const rangeBypassHosts = new Set();

async function resolveMedia(source, signal, resolveTimeoutMs) {
  const key = mediaFailureKey(source);
  if (negativeHit(key)) throw new Error('Resposta de aviso ou download pendente');
  try {
    return await resolveMediaRequest(source, signal, resolveTimeoutMs);
  } catch (error) {
    if (error.mediaNotice || [202, 204].includes(error.status)) rememberNegative(key);
    throw error;
  }
}

async function resolveMediaRequest(source, signal, resolveTimeoutMs) {
  let url = sourceURL(source.url);
  const timeout = AbortSignal.timeout(resolveTimeoutMs ?? (url.pathname.includes('/resolve/') ? 18000 : 8000));
  const requestSignal = signal ? AbortSignal.any([signal, timeout]) : timeout;
  let headers = mediaHeaders(source.headers);
  let debrid = source.debrid === true;
  for (let hop = 0; hop <= 5; hop++) {
    debrid ||= debridOrDownload(url);
    const request = { method: 'GET', headers, redirect: 'manual', signal: requestSignal };
    // Give the addon's own resolver a plain GET. The redirected media can
    // still use Range, with the normal cross-origin header filtering.
    const addonResolver = hop === 0 && source.nativeProbePriority && url.hostname === source.addonHost;
    const ranged = !addonResolver && !rangeBypassHosts.has(url.hostname) && !/\.(?:m3u8|mpd)$/i.test(url.pathname);
    const provider = healthKey('media', url.origin, source.addonManifest || source.addonHost);
    const response = await guardedProvider(provider, requestSignal, async () => {
      let response = await fetch(url, ranged ? { ...request, headers: { ...headers, range: 'bytes=0-1023' } } : request);
      if (ranged && (debrid ? [400, 416] : [400, 403, 416]).includes(response.status)) {
        const remember = response.status !== 400;
        await response.body?.cancel();
        response = await fetch(url, request);
        if (remember && (response.ok || (response.headers.has('location') &&
            [301, 302, 303, 307, 308].includes(response.status)))) {
          if (rangeBypassHosts.size >= 256) rangeBypassHosts.delete(rangeBypassHosts.values().next().value);
          rangeBypassHosts.add(url.hostname);
        }
      }
      if ([429, 502, 503, 504].includes(response.status)) {
        await response.body?.cancel();
        throw providerError(response);
      }
      return response;
    });
    const location = response.headers.get('location');
    if (location && [301, 302, 303, 307, 308].includes(response.status)) {
      await response.body?.cancel();
      const next = sourceURL(new URL(location, url));
      if (source.audioReserve && debridOrDownload(next)) throw new Error('Reserva de áudio redirecionou para Debrid ou download');
      if (next.origin !== url.origin) {
        headers = Object.fromEntries(Object.entries(headers).filter(([name]) =>
          /^(referer|user-agent|origin|accept|accept-language|sec-fetch-.+)$/i.test(name)));
      }
      url = next;
      continue;
    }
    if (!response.ok || response.status === 202 || response.status === 204 ||
        (debrid && response.headers.has('retry-after'))) {
      await response.body?.cancel();
      const error = providerError(response);
      if (response.ok) error.mediaNotice = true;
      throw error;
    }
    await checkMediaPrefix(response);
    if (source.tracks) rejectDebridNotice({ debrid }, source.duration, source.tracks);
    return { ...source, debrid, url: url.href, headers, httpSize: responseSize(response, url) };
  }
  throw new Error('Limite de redirecionamentos');
}

async function checkMediaPrefix(response) {
  const reader = response.body?.getReader();
  if (!reader) throw new Error('Resposta sem midia');
  const prefix = Buffer.alloc(1024);
  let length = 0;
  try {
    while (length < prefix.length) {
      const { value, done } = await reader.read();
      if (done) break;
      const bytes = value.subarray(0, prefix.length - length);
      prefix.set(bytes, length);
      length += bytes.length;
      // A binary signature is sufficient. Text may arrive in several chunks.
      if (prefix.subarray(0, length).includes(0)) break;
    }
    const sample = prefix.subarray(0, length).toString('utf8').trimStart();
    const type = response.headers.get('content-type') || '';
    if (!length || /^(?:text\/html|application\/(?:[\w.+-]*\+)?json|application\/x-bittorrent)\b/i.test(type) ||
        /^(?:<!doctype\s+html|<html\b|<head\b|<body\b|[\[{])/i.test(sample) ||
        (/^[\x20-\x7e\r\n\t]+$/.test(sample) &&
          /\b(?:not cached|uncached|downloading|queued|in queue|torrent is being downloaded)\b/i.test(sample) &&
          !/^#EXTM3U/.test(sample))) {
      throw Object.assign(new Error('Resposta de aviso ou download pendente'), { mediaNotice: true });
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

function isDebridNotice(media, duration, tracks) {
  return media.debrid && duration > 0 && duration <= 120 &&
    tracks.some(track => track.codec_type === 'video' && !track.disposition?.attached_pic);
}

function rejectDebridNotice(media, duration, tracks) {
  if (isDebridNotice(media, duration, tracks)) {
    throw Object.assign(new Error('Video curto de aviso do Debrid'), { mediaNotice: true });
  }
}

async function probe(stream, signal) {
  signal.throwIfAborted();
  if (negativeHit(mediaFailureKey(stream))) throw new Error('Resposta de aviso ou download pendente');
  const key = probeCacheKey(stream);
  const cached = cachedProbe(stream, key);
  if (cached) return cached;
  let flight = probeFlights.get(key);
  if (!flight || flight.controller.signal.aborted || flight.generation !== probeCacheGeneration) {
    const controller = new AbortController();
    flight = { controller, users: 0, generation: probeCacheGeneration };
    probeFlights.set(key, flight);
    flight.promise = runProbe(stream, controller.signal).finally(() => {
      if (probeFlights.get(key) === flight) probeFlights.delete(key);
    });
  }
  flight.users++;
  let cancel;
  try {
    const facts = await Promise.race([flight.promise, new Promise((_, reject) => {
      cancel = () => reject(signal.reason);
      signal.addEventListener('abort', cancel, { once: true });
      if (signal.aborted) cancel();
    })]);
    signal.throwIfAborted();
    if (stream.audioReserve && facts.redirectedDebrid) throw new Error('Reserva de áudio redirecionou para Debrid ou download');
    rejectDebridNotice(stream, facts.duration, facts.tracks);
    return applyProbe(stream, facts);
  } finally {
    signal.removeEventListener('abort', cancel);
    if (--flight.users === 0 && probeFlights.get(key) === flight) flight.controller.abort();
  }
}

async function runProbe(stream, signal) {
  while (activeProbes >= probeConcurrency()) {
    await new Promise((resolve, reject) => {
      const wake = () => { signal.removeEventListener('abort', stop); resolve(); };
      const stop = () => { probeWaiters.delete(wake); reject(signal.reason); };
      signal.throwIfAborted();
      probeWaiters.add(wake);
      signal.addEventListener('abort', stop, { once: true });
    });
  }
  signal.throwIfAborted();
  activeProbes++;
  try {
    return await inspectMedia(stream, signal);
  } finally {
    activeProbes--;
    const wake = probeWaiters.values().next().value;
    if (wake) {
      probeWaiters.delete(wake);
      wake();
    }
  }
}

const playbackTelemetryPath = join(dataDir, 'playback-telemetry.json');
const playbackTelemetry = [];
let playbackTelemetryDirty = false, playbackTelemetryWriting;
let playbackTelemetryWriteFailures = 0;
function playbackDiagnosticRow(row) {
  const safe = (value, re, max) => typeof value === 'string' && value.length <= max && re.test(value) ? value : undefined;
  return { at: Number.isFinite(row.at) ? row.at : Date.now(),
    origin: ['upstream', 'ffmpeg', 'local_hls'].includes(row.origin) ? row.origin : 'local_hls',
    status: Number.isInteger(row.status) && row.status >= 400 && row.status <= 599 ? row.status : null,
    reason: safe(row.reason, /^[a-z0-9_]+$/i, 80) || 'unknown',
    media: safe(row.media, /^(?:movie|series)\/[\w:.-]+$/, 210),
    input: safe(row.input, /^(?:video|audio|native|unknown)$/, 16),
    provider: safe(row.provider, /^[a-z0-9.-]+$/i, 253),
    file: safe(row.file, /^(?:[a-z]+-)?[\w.-]+\.(?:m3u8|ts|vtt)$/, 80),
    positionSec: Number.isFinite(row.positionSec) ? row.positionSec : null,
    exitCode: Number.isInteger(row.exitCode) ? row.exitCode : undefined,
    mediaSequence: Number.isSafeInteger(row.mediaSequence) ? row.mediaSequence : null,
    sessionPresent: typeof row.sessionPresent === 'boolean' ? row.sessionPresent : undefined };
}
try {
  const entries = await readCacheEntries(playbackTelemetryPath, 256 * 1024);
  for (const [, row] of entries.slice(-30)) if (row && typeof row === 'object') playbackTelemetry.push(playbackDiagnosticRow(row));
} catch (error) { console.warn('[playback-telemetry] leitura: %s', error?.code || error?.name); }
function savePlaybackTelemetry() {
  playbackTelemetryDirty = true;
  if (playbackTelemetryWriting) return;
  playbackTelemetryWriting = (async () => {
    while (playbackTelemetryDirty) {
      playbackTelemetryDirty = false;
      try { await writeCacheAtomically(playbackTelemetryPath, playbackTelemetry.map((row, i) => [String(i), row])); }
      catch (error) {
        playbackTelemetryWriteFailures++;
        console.warn('[playback-telemetry] gravacao: %s', error?.code || error?.name);
      }
    }
  })().catch(() => { playbackTelemetryWriteFailures++; }).finally(() => {
    playbackTelemetryWriting = undefined;
    if (playbackTelemetryDirty) savePlaybackTelemetry();
  });
}
function recordPlaybackError(origin, job, reason, status, details = {}) {
  try {
    playbackTelemetry.push(playbackDiagnosticRow({ at: Date.now(), origin, reason, status,
      media: job?.type && job?.id ? job.type + '/' + job.id : undefined,
      positionSec: job?.seconds, mediaSequence: job?.mediaSequence || 0,
      sessionPresent: Boolean(job), ...details }));
    if (playbackTelemetry.length > 30) playbackTelemetry.shift();
    savePlaybackTelemetry();
  } catch (error) { console.warn('[playback-telemetry] registro: %s', error?.code || error?.name); }
}
const expiredMediaStatuses = [403, 404, 410, 502];
function invalidateMedia(job, source, status) {
  const id = job.type + '/' + job.id;
  const url = source.url;
  for (const capture of audioCaptures.values()) if (capture.url === url) retireAudio(capture);
  // Keep stale in-flight results out of the next snapshot. Do not erase syncCache.
  const retryAt = Date.now() + (status === 502 ? 5000 : 30000);
  quarantined.set(url, Math.max(retryAt, quarantined.get(url) || 0));
  const matches = pair => pair.video.source.url === url || pair.audio.source.url === url;
  const key = probeCacheKey(source);
  probeFlights.get(key)?.controller.abort();
  if (probeCache.delete(key)) scheduleProbeCacheWrite();
  forgetSearch(id);
  for (const cache of [activeSearches, searches]) {
    for (const [name, entry] of cache) if (entry.preview.some(matches)) forgetSearch(name);
  }
  for (const [name, entry] of displayedPairs) {
    for (const [k, pair] of entry.pairs) if (matches(pair)) entry.pairs.delete(k);
    if ([...entry.latest].some(matches)) entry.latest = new Set([...entry.latest].filter(pair => !matches(pair)));
    if (!entry.pairs.size && !entry.latest.size) displayedPairs.delete(name);
  }
  for (const [name, entry] of episodePrefetches) {
    const kept = entry.pairs.filter(pair => !matches(pair));
    let changed = kept.length !== entry.pairs.length;
    for (const [manifest, data] of entry.responses) {
      if (!Array.isArray(data?.streams)) continue;
      const streams = data.streams.filter(s => {
        try { return sourceURL(s.url).href !== url; } catch { return true; }
      });
      if (streams.length === data.streams.length) continue;
      changed = true;
      if (streams.length) entry.responses.set(manifest, { ...data, streams });
      else entry.responses.delete(manifest);
    }
    if (!changed && name !== id) continue;
    entry.pairs = kept;
    if (!kept.length && (!entry.responses.size || !entry.collected)) episodePrefetches.delete(name);
  }
  for (const queue of vocalQueues.values()) {
    for (const [k, item] of queue) if (matches(item.pair)) queue.delete(k);
  }
  for (const worker of runningCardVocals.values()) if (matches(worker.pair)) worker.controller.abort();
}

function expireVideoLink(job, video, status) {
  if (!expiredMediaStatuses.includes(status)) return;
  job.refreshVideo = true;
  invalidateMedia(job, video.source, status);
}

function mediaHttpStatus(error) {
  return Number(/^HTTP (\d{3})$/.exec(error.message || '')?.[1] ||
    /(?:HTTP error|Server returned|HTTP\/\d(?:\.\d)?)\s+(\d{3})\b/i.exec(error.stderr || '')?.[1]) || 0;
}

function expireAudioLink(job, audio, error) {
  const status = mediaHttpStatus(error);
  if (!expiredMediaStatuses.includes(status)) return false;
  recordPlaybackError('upstream', job, 'audio_http_expired', status,
    { input: 'audio', provider: audio.source.addonHost });
  const key = probeCacheKey(audio.source);
  job.failedAudio ??= new Set();
  job.failedAudio.add(key);
  invalidateMedia(job, audio.source, status);
  console.warn('[play] audio HTTP %d; cache invalidado, tentando alternativa', status);
  return true;
}

function failureReason(error) {
  const status = mediaHttpStatus(error);
  if (status) return 'HTTP ' + status;
  if (error.killed || error.name === 'TimeoutError') return 'tempo limite';
  if (error.name === 'AbortError') return 'cancelado';
  const code = String(error.cause?.code || error.cause?.errors?.[0]?.code || error.code || '');
  if (/^[A-Z][A-Z0-9_]*$/.test(code)) return code;
  if (/invalid data found/i.test(error.stderr || '')) return 'mídia inválida';
  const blocked = /\b(protocol|format)\s+['"]?([a-z0-9_,+-]{1,70})['"]?\s+not on whitelist/i.exec(error.stderr || '');
  if (blocked) return (blocked[1].toLowerCase() === 'protocol' ? 'protocolo bloqueado: ' : 'formato bloqueado: ') + blocked[2];
  if (/not on whitelist/i.test(error.stderr || '')) return 'protocolo ou formato bloqueado';
  if (error instanceof SyntaxError) return 'resposta inválida';
  if (['Limite de redirecionamentos', 'Resposta sem midia', 'Resposta de aviso ou download pendente',
    'Video curto de aviso do Debrid'].includes(error.message)) return error.message;
  return typeof error.code === 'number' ? 'saída ' + error.code : 'falha sem código';
}

function torBoxLibrary(label) {
  return /\[(?:TB|TorBox)\]\s*Library\b/i.test(label);
}

const torBoxCacheTag = /\[(?:TB|TorBox)\s*(?:\+|\u26a1\uFE0F?)?\s*\]/iu;
const otherDebridCacheTag = /\[(?:RD|AD|PM|DL)\s*(?:\+|\u26a1\uFE0F?)\s*\]/iu;

function immediateCacheLabel(label) {
  return torBoxLibrary(label) || /⚡|\[(?:TB|TorBox)\s*\+?\]/iu.test(label);
}

function pendingDownload(stream, label) {
  const status = [stream.cached, stream.isCached, stream.behaviorHints?.cached, stream.behaviorHints?.isCached];
  return status.includes(false) ||
    /⏳|⌛|\b(?:uncached|not[ ._-]+cached|sem[ ._-]+cache|cache[ ._-]+miss|download(?:ing)?|queued|pending)\b|\[(?:TB|TorBox)-\]/iu.test(label);
}

function announcedCached(stream, label) {
  return !pendingDownload(stream, label) && (
    [stream.cached, stream.isCached, stream.behaviorHints?.cached, stream.behaviorHints?.isCached].includes(true) ||
    torBoxCacheTag.test(label) || otherDebridCacheTag.test(label) ||
    immediateCacheLabel(label) ||
    /🚀|\b(?:instant(?:âneo|aneo)?|cached|cache[ ._-]+hit|em[ ._-]+cache|pronto[ ._-]+para[ ._-]+baixar)\b/iu.test(label));
}

function additionalCachedVideo(stream, label, url) {
  return !pendingDownload(stream, label) && !/\[(?:RD|AD|PM|DL)\s*-\s*\]/i.test(label) &&
    !/\.torrent$/i.test(url.pathname) && otherDebridCacheTag.test(label);
}

function debridOrDownload(url) {
  return /(?:^|\.)(?:torbox\.app|real-debrid\.com|all-debrid\.com|alldebrid\.com|premiumize\.me)$/i.test(url.hostname) ||
    /(?:^|\/)(?:torbox|real-?debrid|all-?debrid|premiumize|debrid-?link|torrents?|magnet|download|debrid)(?:\/|$)|\.torrent$/i.test(url.pathname) ||
    /(?:^|[?&])(?:magnet|infohash|torrent|debrid|provider)=/i.test(url.search);
}

function audioReserve(stream, release, url) {
  return !pendingDownload(stream, release) && !stream.infoHash && !debridOrDownload(url);
}

function usableProbe(cached) {
  if (!(cached?.expires > Date.now() && Number.isFinite(cached.duration) && cached.duration > 0 &&
      Array.isArray(cached.tracks))) return false;
  if (cached.tracks.some(track => track.codec_type === 'subtitle' && track.disposition?.forced == null)) return false;
  // Older snapshots kept only the side data type. Refresh just those DV tracks once.
  return cached.dvChecked || !cached.tracks.some(track => dolbyConfig(track));
}

// Negative language results share the probe TTL, eviction and URL/header identity.
function englishOnly(tracks) {
  const audio = tracks.filter(track => track.codec_type === 'audio');
  return audio.length > 0 && audio.every(track => !track.inferredLanguage &&
    /^(?:eng|en(?:[-_]\w+)?|english)$/i.test(String(track.tags?.language || '').trim()) &&
    audioLanguage(track) === 'en');
}

function cachedProbe(stream, key = probeCacheKey(stream)) {
  const cached = probeCache.get(key);
  if (usableProbe(cached) && !isDebridNotice({ debrid: stream.debrid || cached.debrid }, cached.duration, cached.tracks)) {
    return applyProbe(stream, cached);
  }
}

// Sharing raw facts keeps labels, language hints, sizes and provider identity per caller.
function applyProbe(stream, { duration, probedSize, httpSize, isPlaylist, tracks, debrid, englishOnly: onlyEnglish }) {
  const size = canonicalVideoSize(stream, probedSize, httpSize, isPlaylist);
  return { ...stream, debrid: !!(stream.debrid || debrid), duration, size, displaySize: size, englishOnly: onlyEnglish ?? englishOnly(tracks),
    tracks: inferBrazilianAudio(stream, tracks) };
}

async function inspectMedia(stream, signal) {
  signal?.throwIfAborted();
  const key = probeCacheKey(stream);
  const cached = probeCache.get(key);
  if (usableProbe(cached)) return cached;
  const generation = probeCacheGeneration;
  const priorityProxy4K = stream.nativeProbePriority && stream.resolutionHint === 2160;
  let media;
  try {
    media = await resolveMedia(stream, signal, 25000);
  } catch (error) {
    throw new Error('redirecionamento: ' + failureReason(error));
  }
  try {
    const probeOptions = priorityProxy4K
      ? inputOptions(5000000, 5000000, 12000000)
      : inputOptions(2000000, 2000000);
    const timeout = priorityProxy4K ? 28000 :
      Math.max(stream.size || 0, media.httpSize || 0) >= 8e9 ? 20000 : 15000;
    const { stdout } = await exec(ffprobe, ['-v', 'error', ...probeOptions, ...tlsInputOptions(media.url), ...ffHeaders(media.headers),
      '-show_format', '-show_streams', '-of', 'json', media.url],
    { signal, timeout, maxBuffer: 1024 * 1024, windowsHide: true });
    const data = JSON.parse(stdout);
    const probedSize = positiveSize(data.format?.size);
    const isPlaylist = /(?:^|,)(?:hls|applehttp|dash)(?:,|$)/i.test(data.format?.format_name || '') ||
      isSegmentResource(new URL(media.url));
    const duration = Number(data.format?.duration);
    const tracks = retainProbeTracks(data.streams || []);
    try { rejectDebridNotice(media, duration, tracks); }
    catch (error) { rememberNegative(mediaFailureKey(stream)); throw error; }
    if (generation === probeCacheGeneration && !signal.aborted && !isQuarantined(stream.url) &&
        duration > 0 && Number.isFinite(duration) && tracks.length) {
      const previous = probeCache.get(key);
      probeCache.delete(key);
      probeCache.set(key, { expires: Date.now() + probeCacheTTL, duration, dvChecked: true, englishOnly: englishOnly(tracks),
        probedSize, httpSize: media.httpSize, isPlaylist, tracks, debrid: media.debrid,
        vocalOffsets: previous?.expires > Date.now() ? previous.vocalOffsets : undefined });
      if (probeCache.size > probeCacheLimit) probeCache.delete(probeCache.keys().next().value);
      scheduleProbeCacheWrite();
    }
    return { duration, probedSize, httpSize: media.httpSize, isPlaylist, tracks, debrid: media.debrid,
      redirectedDebrid: media.url !== stream.url && debridOrDownload(new URL(media.url)) };
  } catch (error) {
    throw new Error('FFprobe: ' + failureReason(error));
  }
}

function positiveSize(value) {
  const bytes = Number(value);
  return Number.isSafeInteger(bytes) && bytes > 0 ? bytes : 0;
}

function isSegmentResource(url) {
  return /\.(?:m3u8|mpd|m4s|cmfv|cmfa|ts|aac)$/i.test(url.pathname);
}

function canonicalVideoSize(stream, probedSize, httpSize, isPlaylist) {
  return (!isPlaylist && !isSegmentResource(new URL(stream.url)) &&
    (positiveSize(probedSize) || positiveSize(httpSize))) || positiveSize(stream.size);
}

function responseSize(response, url) {
  const type = response.headers.get('content-type') || '';
  const encoding = response.headers.get('content-encoding');
  if (isSegmentResource(url) || /mpegurl|dash\+xml|mp2t/i.test(type) ||
      (encoding && encoding.toLowerCase() !== 'identity')) return 0;
  if (response.status === 206) {
    const range = /^bytes \d+-\d+\/(\d+)$/i.exec(response.headers.get('content-range') || '');
    return positiveSize(range?.[1]);
  }
  return response.status === 200
    ? positiveSize(response.headers.get('content-length')) : 0;
}

function displaySizeFromAddon(label) {
  // Remove formatting that can split the number or unit in addon labels.
  const plain = label.replace(/<[^>]*>/g, '').replace(/&(?:nbsp|#160|#8239);/gi, ' ')
    .normalize('NFKC').replace(/[\u200b-\u200f\u2060\ufeff]/g, '');
  return advertisedSize({}, plain);
}

function sizeLabel(bytes) {
  if (!positiveSize(bytes)) return '';
  if (bytes < 100000000) return '<0.1 GB';
  return Number((bytes / 1e9).toFixed(1)) + ' GB';
}

function advertisedSize(stream, label) {
  const explicit = positiveSize(stream.behaviorHints?.videoSize);
  if (explicit) return explicit;
  const match = /\b(\d+(?:[.,]\d+)?)\s*(GiB|MiB|GB|MB)\b/i.exec(label);
  if (!match) return 0;
  const multipliers = { gib: 1073741824, mib: 1048576, gb: 1000000000, mb: 1000000 };
  return positiveSize(Math.round(Number(match[1].replace(',', '.')) * multipliers[match[2].toLowerCase()]));
}

function mixResolutions(batch) {
  const ultra = batch.filter(source => source.resolutionHint === 2160);
  const full = batch.filter(source => source.resolutionHint === 1080);
  const mixed = [];
  for (let i = 0; i < Math.max(ultra.length, full.length); i++) {
    if (ultra[i]) mixed.push(ultra[i]);
    if (full[i]) mixed.push(full[i]);
  }
  return mixed.concat(batch.filter(source => source.resolutionHint < 1080));
}

function videoWeight(bytes) {
  if (bytes >= 8e9) return 2;
  if (bytes > 0 && bytes < 4e9) return 0;
  return 1;
}

function lightFullHD(pair) {
  return videoTier(pair.video) === 1080 && videoWeight(pair.video.source.size) === 0;
}

const dubbedAudioHint = /\b(?:es[ ._-]?(?:419|lat)|latino|latam|spanish|espa[nñ]ol|castellano|english|ingles|original|eng)\b/iu;


function videoTags(label) {
  return label.replaceAll('_', ' ')
    .replace(/\b(2160p?|4k|uhd|1080p)(?=10bit|12bit|8bit|hdr|sdr|dv|dovi|web|uhd|hevc|av1|x26[45]|h26[45])/gi, '$1 ')
    .replace(/\b(8|10|12)bit(?=hdr|sdr|dv|dovi)/gi, '$1bit ');
}

const sourceVideoTags = memoByIdentity(source => videoTags(source.release || source.label || ''));

function resolutionHint(label) {
  label = videoTags(label);
  if (/\b(?:2160p?|4k|uhd|3840\s*[x×]\s*2160)\b/i.test(label)) return 2160;
  if (/\b(?:1080[pi]?|full[ ._-]?hd|fhd)\b/i.test(label)) return 1080;
  if (/\b720[pi]?\b/i.test(label)) return 720;
  return 0;
}

function resolution(track) {
  if (track.width >= 3800 || track.height >= 2140) return 2160;
  if (track.width >= 1900 || track.height >= 1000) return 1080;
  if (track.width >= 1260 || track.height >= 700) return 720;
  return 0;
}

function videoQuality({ source, track }) {
  const hdr = ['smpte2084', 'arib-std-b67'].includes(track.color_transfer) ||
    track.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type));
  const dv = track.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type)) ||
    /\b(?:dv|dovi|dolby[ ._-]?vision)\b/i.test(source.label);
  return resolution(track) + (hdr || /\bhdr(?:10\+?)?\b/i.test(source.label) ? 20 : 0) +
    (dv ? 25 : 0) + (/\bremux\b/i.test(source.label) ? 15 : 0) +
    (/\b(?:blu[ ._-]?ray|bdremux)\b/i.test(source.label) ? 8 : 0);
}

function compareRankedVideos(a, b) {
  const left = a.video, right = b.video;
  const tier = videoTier(left);
  return videoTier(right) - tier || b.syncConfidence - a.syncConfidence ||
    (right.source.size || 0) - (left.source.size || 0) ||
    (tier === 2160 ? colorPreference(right.source.release || right.source.label, right.track) -
      colorPreference(left.source.release || left.source.label, left.track) : 0) ||
    Number(!!right.source.directVideo) - Number(!!left.source.directVideo) ||
    a.difference - b.difference || videoQuality(right) - videoQuality(left);
}

function frameRate(track) {
  for (const value of [track?.avg_frame_rate, track?.r_frame_rate]) {
    const match = /^(\d+(?:\.\d+)?)(?:\/(\d+))?$/.exec(String(value ?? ''));
    if (!match) continue;
    const fps = Number(match[1]) / Number(match[2] ?? 1);
    if (Number.isFinite(fps) && fps > 0) return fps;
  }
  return null;
}

function sourceFrameRate(source) {
  const tracks = source.tracks.filter(track => track.codec_type === 'video' && !track.disposition?.attached_pic);
  return frameRate(tracks.find(track => track.disposition?.default)) ||
    tracks.map(frameRate).find(Boolean) || null;
}

function compatibleFrameRates(video, audio) {
  if (video.source === audio.source) return true;
  const videoFps = frameRate(video.track);
  return videoFps === null || audio.sourceFps === null || Math.abs(videoFps - audio.sourceFps) <= 0.05;
}

const filmRates = [24000 / 1001, 24, 25];
function clockRatio(video, audio) {
  const canonical = fps => filmRates.find(rate => Math.abs(rate - fps) < 0.005);
  const v = canonical(frameRate(video.track)), a = canonical(audio.sourceFps);
  return v && a ? v / a : 1;
}

function strongEdition(left, right, type, episode) {
  if (!left?.name || left.name !== right?.name || left.conflictingEpisode || right.conflictingEpisode) return false;
  if (type === 'series') return !!episode && [left, right].every(item =>
    item.season === episode.season && item.number === episode.number);
  return !!left.year && left.year === right.year && left.number == null && right.number == null;
}

function differentMedia(video, audio) {
  const left = editionMetadata(video.source).medium, right = editionMetadata(audio.source).medium;
  return !!left && !!right && left !== right;
}

function advertised4KAvc(label, tier) {
  return tier === 2160 && /\b(?:avc1?|[hx][\s._-]*264)\b/i.test(label);
}

const dolbyVisionLabel = /\b(?:dv|dovi|dolby[\s._-]*vision)\b/i;
const hdrLabel = /\bhdr(?:[\s._-]?10(?:\+|plus)?)?\b/i;

const dolbyConfig = memoByIdentity(track =>
  track.side_data_list?.find(item => /DOVI|Dolby Vision/i.test(item.side_data_type)));

// A DV profile 5 stream can also signal PQ. PQ alone is not an HDR10 base.
const dolbyBase = memoByIdentity(track => {
  const dv = dolbyConfig(track);
  if (dv) {
    const profile = Number(dv.dv_profile);
    if (Number(dv.bl_present_flag) !== 1 || ![7, 8].includes(profile)) return null;
    const id = Number(dv.dv_bl_signal_compatibility_id);
    if (id === 1 || (profile === 7 && id === 6)) return 'hdr10';
    if (profile === 8 && id === 2) return 'sdr';
    return null;
  }
  if (track.color_transfer === 'smpte2084' && track.color_primaries === 'bt2020') return 'hdr10';
  return ['bt709', 'smpte170m'].includes(track.color_transfer) ? 'sdr' : undefined;
});

function compatibleVideoBase(source, track) {
  // PQ, BT.2020 and filename HDR tags cannot establish a compatible DV base.
  if (dolbyConfig(track)) return !!dolbyBase(track);
  return !dolbyVisionLabel.test(sourceVideoTags(source));
}

function colorPreference(label, track) {
  if (dolbyVisionLabel.test(label) ||
      track?.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type))) return 0;
  if (/\b(?:hdr[\s._-]?10|sdr)\b/i.test(label) ||
      ['bt709', 'smpte170m', 'bt2020-10', 'bt2020-12', 'smpte2084'].includes(track?.color_transfer)) return 2;
  return 1;
}

function supportedVideoCodec(track) {
  const codec = String(track.codec_name || '').toLowerCase();
  return resolution(track) === 2160
    ? ['hevc', 'h265', 'av1'].includes(codec)
    : !/^vc-?1$/.test(codec) && ['h264', 'hevc', 'mpeg2video'].includes(codec);
}

function withoutTitleRegion(value) {
  return String(value || '').replace(/(?:\(\s*(?:US|USA|UK|GB|BR|PT|CA|AU|NZ|IE|ES|MX|LATAM)\s*\)|\[\s*(?:US|USA|UK|GB|BR|PT|CA|AU|NZ|IE|ES|MX|LATAM)\s*\])/gi, ' ');
}

function titleCore(value) {
  return withoutTitleRegion(value).normalize('NFKD').toLowerCase().replace(/\p{M}/gu, '')
    .replace(/['’]/g, '').replace(/[^\p{L}\p{N}]+/gu, ' ').trim()
    .replace(/^(?:(?:star wars|marvel(?:s| s)?|dc(?:s| s)?|tom clancy(?:s| s)|disney(?: plus)?|apple tv(?: plus)?|netflix) )+/, '')
    .replace(/\bpart\s+(?:ii|02)\b/g, 'part 2');
}

function matchingTitleCore(a, b) {
  return Boolean(a && b && (' ' + a + ' ').includes(' ' + b + ' ')) ||
    Boolean(a && b && (' ' + b + ' ').includes(' ' + a + ' '));
}

function episodeIdentity(text) {
  const episode = /\b(?:[st]0*(\d{1,2})\s*e(?:p)?0*(\d{1,4})|0*(\d{1,2})\s*x\s*0*(\d{1,4}))\b/.exec(text);
  if (episode) return { index: episode.index, season: Number(episode[1] || episode[3]), number: Number(episode[2] || episode[4]) };
  const pack = /\b(?:0*(\d{1,2})\s*(?:[ao]\s*)?temporada|(?:temporada|season|s)\s*0*(\d{1,2}))\b/.exec(text);
  return pack ? { index: pack.index, season: Number(pack[1] || pack[2]), number: null } : null;
}

function inSeasonRange(text, season) {
  const range = /\b(?:s|seasons?|temporadas?)\s*0*(\d{1,2})\s*(?:[-–—]|a|to|at[eé])\s*(?:s|season|temporada)?\s*0*(\d{1,2})\b/i.exec(text.replaceAll('_', ' '));
  return !!range && +range[1] < +range[2] && +range[1] <= season && season <= +range[2];
}

// A pack label or file index alone cannot identify an episode. Prefer the
// selected file over the pack description, which may list the entire season.
function matchesEpisode(stream, filename, requested) {
  if (!requested) return true;
  const hints = stream.behaviorHints || {};
  const fields = [stream.name, stream.title, stream.description, filename].filter(x => typeof x === 'string');
  const label = titleCore(fields.join(' '));
  const season = /\b(?:s\s*0*(\d{1,2})|season\s*0*(\d{1,2})|temporada\s*0*(\d{1,2})|0*(\d{1,2})\s*[ao]?\s*temporada)\b/.exec(label);
  const pack = !!season || /\b(?:season pack|complete series|temporada completa|pacote de temporada)\b/.test(label);
  const otherSeason = season && Number(season.slice(1).find(Boolean)) !== requested.season;
  if (otherSeason && !fields.some(field => inSeasonRange(field, requested.season))) return false;
  const names = [filename, stream.filename].filter(x => typeof x === 'string' && x);
  try {
    const basename = decodeURIComponent(new URL(stream.url).pathname.split('/').at(-1));
    if (/\.(?:mkv|mp4|avi|m4v|webm|ts|m3u8)$/i.test(basename)) names.push(basename);
  } catch { /* The URL is validated independently. */ }
  let exact = false;
  for (const name of names) {
    const base = name.split(/[\\/]/).at(-1);
    const text = titleCore(base);
    if (/\b[st]\d{1,2}\s*e\d{1,4}\s*(?:e\d{1,4}|(?:a|to)\s*e?\d{1,4})\b/.test(text) ||
        /(?:[st]\d{1,2}e\d{1,4}|\d{1,2}x\d{1,4})\s*[-+&]\s*\d{1,3}(?![\da-z])/i.test(base) ||
        (text.match(/\b(?:[st]\d{1,2}\s*e(?:p)?\d{1,4}|\d{1,2}\s*x\s*\d{1,4})\b/g) || []).length > 1) return false;
    const found = episodeIdentity(text);
    if (episodeConflict(found, requested)) return false;
    if (found?.number != null) exact = true;
  }
  if (otherSeason && !exact) return false;
  for (const row of [stream, hints]) {
    if (row.season == null || row.episode == null ||
        !/^\d+$/.test(row.season) || !/^\d+$/.test(row.episode)) continue;
    if (+row.season !== requested.season || +row.episode !== requested.number) return false;
    exact = true;
  }
  if (!pack || exact) return true;
  const episodes = label.match(/\b(?:[st]\d{1,2}\s*e(?:p)?\d{1,4}|\d{1,2}\s*x\s*\d{1,4})\b/g) || [];
  return episodes.length > 0 && episodes.every(token => !episodeConflict(episodeIdentity(token), requested));
}

const seriesIdentity = memoByIdentity(source => {
  const explicit = typeof source.filename === 'string' ? source.filename.split(/[\\/]/).at(-1) : '';
  const title = String(source.seriesTitle || source.title || '').split(/[\r\n]/).find(line => line.trim()) || '';
  const titleText = titleCore(title);
  const filename = explicit ? titleCore(explicit.replace(/\.(?:mkv|mp4|m4v|mov|avi|webm|ts|m3u8)$/i, ''))
    : (source.url && normalizedVideoFilename(source, true)) || titleText;
  if (!filename) return null;
  const episode = episodeIdentity(filename);
  const titleNumber = episodeIdentity(titleText);
  const titleEpisode = episode?.number != null && titleNumber?.number == null &&
    inSeasonRange(title, episode.season) ? null : titleNumber;
  const numbering = episode?.number != null ? episode : titleEpisode || episode;
  const label = (episode ? filename.slice(0, episode.index) : filename.split(/\b(?:2160p|1080p|720p|480p|web dl|bluray|hevc|h264|x264)\b/)[0]).trim();
  const year = /\b(?:19\d{2}|20(?:0\d|1\d|2\d|3\d))\b/.exec(filename.split(/\b(?:2160p|1080p|720p|480p|web dl|bluray|hevc|h264|x264)\b/)[0])?.[0];
  const name = titleCore(label.replace(/\b(?:19\d{2}|20(?:0\d|1\d|2\d|3\d))\b/g, ''));
  const sequel = /(?:^|\s)(?:0(\d)|(?:adventure|season|part|series|temporada)\s+(\d{1,2}))$/.exec(name);
  return { name, year, sequel: sequel ? Number(sequel[1] || sequel[2]) : null,
    season: numbering?.season ?? null, number: numbering?.number ?? null,
    conflictingEpisode: episodeConflict(episode, titleEpisode) };
});

function episodeConflict(a, b) {
  return a?.season != null && b?.season != null &&
    (a.season !== b.season || (a.number != null && b.number != null && a.number !== b.number));
}

function sequelMarkers(value) {
  const text = titleCore(value);
  const markers = new Set(text.match(/\b(?:shippuden|boruto|next generations|brotherhood|part 2|reloaded|revolutions|adventure 02)\b/g) || []);
  const suffix = /\b(kai|super|gt)$/.exec(text)?.[1];
  if (suffix) markers.add(suffix);
  const dragonBall = /\bdragon ball\s+(?:z\s+)?(kai|super|gt)\b/.exec(text)?.[1];
  if (dragonBall) markers.add(dragonBall);
  return markers;
}

const sourceMarkers = memoByIdentity(source => {
  const title = String(source.seriesTitle || '').split(/[\r\n]/).find(line => line.trim());
  const names = [seriesIdentity(source)?.name, title].filter(Boolean);
  return new Set((names.length ? names : [source.filename || source.release || source.label]).flatMap(name => [...sequelMarkers(name)]));
});

function compatibleTitles(video, audio, catalogTitles, requestedEpisode, catalog) {
  const a = seriesIdentity(video.source), b = seriesIdentity(audio.source);
  const left = sourceMarkers(video.source), right = sourceMarkers(audio.source);
  if (catalogTitles.length) {
    if ([...left, ...right].some(marker => !catalog.has(marker))) return false;
  } else if (left.size !== right.size || [...left].some(marker => !right.has(marker))) return false;
  if (a?.conflictingEpisode || b?.conflictingEpisode || episodeConflict(a, requestedEpisode) ||
      episodeConflict(b, requestedEpisode) || episodeConflict(a, b)) return false;
  if (video.source === audio.source) return true;
  if (!a || !b) return true;
  if (a.year && b.year && a.year !== b.year) return false;
  if (a.sequel !== null && b.sequel !== null && a.sequel !== b.sequel) return false;
  const numbered = a.sequel !== null ? a : b.sequel !== null ? b : null;
  if (numbered?.name && catalogTitles.some(title => (' ' + title + ' ').includes(' ' + numbered.name + ' '))) return true;
  if ((a.sequel !== null || b.sequel !== null) && a.name && b.name && a.name !== b.name &&
      (a.name.startsWith(b.name + ' ') || b.name.startsWith(a.name + ' '))) return false;
  return true;
}

const externalReleaseMetadata = memoByIdentity(source => {
  const label = [source.filename, source.release || source.label].filter(Boolean).join(' ')
    .normalize('NFD').replace(/\p{Diacritic}/gu, '').toLowerCase()
    .replace(/[’']/g, '').replace(/[^\p{L}\p{N}]+/gu, ' ');
  const cuts = [
    ['unrated', /\b(?:unrated|sem censura)\b/],
    ['extended', /\b(?:extended|versao estendida|edicao estendida)\b/],
    ['directors', /\b(?:directors? cut|(?:versao|corte) do diretor)\b/],
    ['theatrical', /\b(?:theatrical|versao de cinema|corte de cinema)\b/]
  ].filter(([, pattern]) => pattern.test(label)).map(([cut]) => cut);
  return {
    cut: cuts.join(','),
    regional: /\b(?:ita|rus|hindi|cze|thepiratebay|the pirate bay)\b/.test(label),
    latin: /\b(?:lat|latam|latino)\b/.test(label),
    clean: /\b(?:web dl|bluray|blu ray|remux|hdr ?10|dv|dovi|dolby vision)\b/.test(label)
  };
});

const editionMetadata = memoByIdentity(source => {
  const label = [source.filename, source.release || source.label].filter(Boolean).join(' ').toLowerCase().replaceAll('_', ' ');
  const identity = seriesIdentity(source);
  const titleEnd = identity?.name;
  const tags = titleEnd ? label.replace(new RegExp('^' + titleEnd.split(' ').join('[\\W_]+'), 'iu'), '') : label;
  const provider = [
    ['nf', /\b(?:nf|netflix)\b/], ['amzn', /\b(?:amzn|amazon)\b/],
    ['dsnp', /\b(?:dsnp|disney(?:[ ._-]?plus)?)\b/], ['hmax', /\b(?:hmax|(?:hbo[ ._-]?)?max)\b/],
    ['atvp', /\b(?:atvp|apple(?:[ ._-]?tv(?:[ ._-]?plus)?)?)\b/]
  ].find(([, pattern]) => pattern.test(tags))?.[0];
  const medium = /\b(?:blu[ ._-]?ray|bdrip|bdremux)\b/.test(tags) ? 'bluray' :
    /\bweb[ ._-]?dl\b/.test(tags) ? 'webdl' : undefined;
  const group = /-([a-z0-9]{2,24})(?:\.(?:mkv|mp4|avi))?$/i.exec((source.filename || source.release || source.label || '').trim())?.[1]?.toLowerCase();
  return { identity, provider, medium, group, filename: source.videoFilenameKey, ...externalReleaseMetadata(source) };
});

function editionAffinity(a, b, aliases) {
  if (a === b) return 24;
  const x = a.identity, y = b.identity;
  if (x && y && ((x.year && y.year && x.year !== y.year) ||
      episodeConflict(x, y))) return 0;
  return (a.filename && a.filename === b.filename ? 10 : 0) +
    (matchingTitleCore(x?.name, y?.name) ||
      (aliases.some(title => matchingTitleCore(x?.name, title)) && aliases.some(title => matchingTitleCore(y?.name, title))) ? 3 : 0) +
    (x?.year && x.year === y?.year ? 2 : 0) +
    (x?.season != null && x.season === y?.season && x.number === y?.number ? 3 : 0) +
    (a.provider && a.provider === b.provider ? 8 : 0) +
    (a.medium && a.medium === b.medium && (!a.provider || !b.provider || a.provider === b.provider) ? 2 : 0) +
    (a.group && a.group === b.group ? 2 : 0);
}

const rankingContext = memoByIdentity(vocalContext);
function trackDurationSeconds({ track, source }) {
  const seconds = Number(track.duration);
  if (Number.isFinite(seconds) && seconds > 0) return seconds;
  const tag = track.tags?.DURATION || track.tags?.duration;
  const match = /^(\d+):(\d{2}):(\d{2}(?:\.\d+)?)$/.exec(tag || '');
  if (match) return Number(match[1]) * 3600 + Number(match[2]) * 60 + Number(match[3]);
  return source.duration;
}

function rank(sources, language, type, officialTitle, id) {
  const aliases = officialTitle.map(titleCore);
  const catalog = new Set(officialTitle.flatMap(title => [...sequelMarkers(title)]));
  const episode = type === 'series' && /:(\d+):(\d+)$/.exec(id || '');
  const requestedEpisode = episode ? { season: Number(episode[1]), number: Number(episode[2]) } : null;
  const editions = new Map(sources.map(source => [source, editionMetadata(source)]));
  const videos = sources.filter(source => source.cachedDebridVideo ?? !source.audioReserve).flatMap(source => source.tracks.filter(track =>
    track.codec_type === 'video' && !track.disposition?.attached_pic &&
    [1080, 2160].includes(resolution(track)) && supportedVideoCodec(track) && compatibleVideoBase(source, track)
  ).map(track => ({ source, track })));
  const audios = sources.flatMap(source => {
    if (language === 'pt-BR' && source.englishOnly) return [];
    const sourceFps = sourceFrameRate(source);
    return source.tracks.filter(track => track.codec_type === 'audio')
      .map(track => ({ source, track, sourceFps, priority: audioPriority(track, language) }))
      .filter(audio => audio.priority);
  });
  const duration = memoByIdentity(trackDurationSeconds);
  const groups = videos.map(video => {
    const videoDuration = duration(video);
    const compatible = audios.flatMap(audio => {
      const native = video.source === audio.source;
      const videoEdition = editions.get(video.source), audioEdition = editions.get(audio.source);
      if (!native && (videoEdition.regional || audioEdition.regional || videoEdition.cut !== audioEdition.cut)) return [];
      if ((videoEdition.latin || audioEdition.latin) && language === 'pt-BR' &&
          (audio.track.inferredLanguage || audioLanguage(audio.track) !== 'pt-BR')) return [];
      const audioDuration = duration(audio);
      // Tracks in a single container already share timestamps. The duration
      // tolerance protects cross-release pairing, not native audio selection.
      const difference = native ? 0 : Math.abs(audioDuration - videoDuration);
      if (!(videoDuration > 0) || (!native && !(audioDuration > 0))) return [];
      const requiresProof = !native && (difference > 25 || !compatibleFrameRates(video, audio));
      if (requiresProof) {
        const ratio = clockRatio(video, audio);
        if ((!compatibleFrameRates(video, audio) && ratio === 1) ||
            Math.abs(videoDuration * ratio - audioDuration) > syncCachedMaxOffset ||
            !strongEdition(videoEdition.identity, audioEdition.identity, type, requestedEpisode)) return [];
      }
      if (!compatibleTitles(video, audio, aliases, requestedEpisode, catalog)) return [];
      const syncConfidence = native || difference <= 1.5 ? 2 : difference <= 3.5 ? 1 : difference <= 8 ? 0 : -1;
      const pair = { video, audio, duration: videoDuration, difference, syncConfidence, native, audioDuration, requiresProof,
        cleanRelease: Number(videoEdition.clean) + Number(audioEdition.clean),
        edition: editionAffinity(videoEdition, audioEdition, aliases) };
      pair.syncVerified = !native && Number.isFinite(vocalOffset(pair, rankingContext(pair)));
      return [pair];
    });
    const prefer1080Dub = language === 'pt-BR' && videoTier(video) === 2160 &&
      !compatible.some(pair => !pair.native && pair.audio.source.audioReserve);
    if (prefer1080Dub) for (const pair of compatible) {
      pair.confirmed1080Dub = !pair.audio.track.inferredLanguage &&
        pair.audio.source.tracks.some(track => track.codec_type === 'video' &&
          !track.disposition?.attached_pic && resolution(track) === 1080);
    }
    return compatible.sort((a, b) => Number(b.native) - Number(a.native) || Number(b.syncVerified) - Number(a.syncVerified) ||
      b.syncConfidence - a.syncConfidence || Number(!!b.confirmed1080Dub) - Number(!!a.confirmed1080Dub) || b.edition - a.edition || a.difference - b.difference ||
      b.cleanRelease - a.cleanRelease || b.audio.priority - a.audio.priority ||
      Math.min(b.audio.track.channels || 0, 6) - Math.min(a.audio.track.channels || 0, 6));
  }).filter(group => group.length);
  return groups.sort((a, b) => compareRankedVideos(a[0], b[0])).flat();
}

function videoTier(video) {
  return resolution(video.track) || video.track.height || 0;
}

const videoFingerprint = memoByIdentity(video => {
  return createHash('sha256').update(JSON.stringify([video.source.url, video.source.headers, video.track.index]))
    .digest('hex').slice(0, 16);
});

function isQuarantined(url) {
  const expires = quarantined.get(url);
  if (expires === undefined) return false;
  if (expires > Date.now()) return true;
  quarantined.delete(url);
  return false;
}

function quarantine(url, reason) {
  quarantined.set(url, Date.now() + quarantineDuration);
  console.warn('[play] fonte em quarentena por 12h (%s), ref=%s', reason,
    createHash('sha256').update(url).digest('hex').slice(0, 12));
}

const failedOpenings = new Map();
const openingKey = memoByIdentity(({ video, audio }) =>
  [probeCacheKey(video.source), video.track.index, probeCacheKey(audio.source), audio.track.index].join(':'));

function failOpening(job, pair, reason, status, exitCode, input, source) {
  if (job.cancelled || job.controller.signal.aborted || job.ready) return;
  recordPlaybackError(status ? 'upstream' : 'ffmpeg', job, reason, status,
    { input, provider: source.addonHost, exitCode });
  const key = openingKey(pair);
  failedOpenings.set(key, Date.now() + 60000);
  if (failedOpenings.size > 512) failedOpenings.delete(failedOpenings.keys().next().value);
  const keep = candidate => openingKey(candidate) !== key;
  for (const entry of displayedPairs.values()) {
    for (const [id, candidate] of entry.pairs) if (!keep(candidate)) entry.pairs.delete(id);
    entry.latest = new Set([...entry.latest].filter(keep));
  }
  for (const [id, entry] of searches) {
    if (entry.preview.every(keep)) continue;
    entry.preview = entry.preview.filter(keep);
    if (!entry.preview.length) searches.delete(id);
    else entry.result = Promise.resolve(entry.preview);
  }
  for (const entry of episodePrefetches.values()) entry.pairs = entry.pairs.filter(keep);
}

function openingReason(error) {
  const text = error.stderr || '';
  if (mediaHttpStatus(error)) return 'opening_http_error';
  if (pcmTimeout(error) || /sem dados iniciais|sem buffer inicial/.test(error.message || '')) return 'opening_timeout';
  if (/invalid data/i.test(text)) return 'opening_invalid_data';
  if (/connection reset/i.test(text)) return 'opening_connection_reset';
  if (/connection refused/i.test(text)) return 'opening_connection_refused';
  if (/no space left/i.test(text)) return 'opening_disk_full';
  if (/matches no streams/i.test(text)) return 'opening_stream_missing';
  if (/could not write header/i.test(text)) return 'opening_mux_header';
  if (/end of file/i.test(text)) return 'opening_eof';
  if (/I\/O error/i.test(text)) return 'opening_io_error';
  if (error.code === 'ENOENT') return 'opening_executable_missing';
  return 'opening_no_segment';
}

function pairAvailable(pair) {
  if (failedOpenings.size && failedOpenings.get(openingKey(pair)) > Date.now()) return false;
  return !isQuarantined(pair.video.source.url) && !isQuarantined(pair.audio.source.url) &&
    (!negativeMedia.size || (!negativeHit(mediaFailureKey(pair.video.source)) && !negativeHit(mediaFailureKey(pair.audio.source))));
}

function normalizedVideoFilename(stream, ignoreRegion = false) {
  const extension = '(?:mkv|mp4|m4v|mov|avi|webm|ts)';
  const complete = new RegExp('^[^<>\\r\\n]+\\.' + extension + '$', 'i');
  const embedded = new RegExp('(?:^|\\s)([^\\r\\n/\\\\]+?\\.' + extension + ')(?=$|[\\s|])', 'i');
  const path = new URL(stream.url).pathname.split('/').at(-1);
  const candidates = [stream.filename, path, ...[stream.title, stream.description].filter(x => typeof x === 'string')
    .flatMap(value => value.replace(/<[^>]*>/g, '').split(/[\r\n|]/)).map(line => embedded.exec(line)?.[1])];
  for (const candidate of candidates) {
    if (!candidate) continue;
    let name = candidate;
    try { name = decodeURIComponent(name); } catch { /* Use the original name. */ }
    name = name.split(/[\\/]/).at(-1).trim().replace(/^\s*(?:(?:torrentio|aiostreams|meteor|comet)\s*[:|–-]\s*)+/i, '');
    if (!complete.test(name)) continue;
    const title = name.replace(/\.[a-z0-9]+$/i, '');
    const normalized = (ignoreRegion ? withoutTitleRegion(title) : title).normalize('NFKC').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
    if (normalized.length >= 8 && !/^(?:video|stream|index|playlist|manifest|segment|file)(?: \d+)?$/.test(normalized)) return normalized;
  }
  return '';
}

function sameVideoFile(a, b, allowSizeMatch = true) {
  const left = a.video.source, right = b.video.source;
  if (videoTier(a.video) !== videoTier(b.video)) return false;
  const sameTrack = a.video.track.index === b.video.track.index;
  if (sameTrack && (left.url === right.url || (!!left.infoHash && left.infoHash === right.infoHash &&
      left.fileIndex !== undefined && left.fileIndex === right.fileIndex))) return true;
  const sameName = !!left.videoFilenameKey && left.videoFilenameKey === right.videoFilenameKey;
  return (sameName || allowSizeMatch) && left.size > 0 && left.size === right.size &&
    a.duration > 0 && a.duration === b.duration &&
    externalReleaseMetadata(left).cut === externalReleaseMetadata(right).cut;
}

function distinctVideoPairs(pairs, allowSizeMatch = true) {
  const distinct = [], seen = new Set();
  for (const pair of pairs) {
    const { source, track } = pair.video;
    const tier = videoTier(pair.video);
    if (!pairAvailable(pair) || (tier !== 2160 && tier !== 1080)) continue;
    // Index only accepted cards, preserving sameVideoFile's first-match ordering.
    const keys = [JSON.stringify([tier, 'url', track.index, source.url])];
    if (source.infoHash && source.fileIndex !== undefined)
      keys.push(JSON.stringify([tier, 'torrent', track.index, source.infoHash, source.fileIndex]));
    if ((allowSizeMatch || source.videoFilenameKey) && source.size > 0 && pair.duration > 0)
      keys.push(JSON.stringify([tier, 'media', allowSizeMatch ? '' : source.videoFilenameKey,
        source.size, pair.duration, externalReleaseMetadata(source).cut]));
    if (keys.some(key => seen.has(key))) continue;
    for (const key of keys) seen.add(key);
    distinct.push(pair);
  }
  return distinct;
}

const cardSyncStates = { incompatible: 0, pending: 1, confirmed: 2, native: 3 };

function cardSyncState(pair) {
  if (pair.native) return audioLanguage(pair.audio.track) === 'pt-BR' ? cardSyncStates.native : cardSyncStates.pending;
  const context = rankingContext(pair);
  if (context && syncCache.get(context.key) === incompatibleEdition) return cardSyncStates.incompatible;
  const manual = config.audioOffsetSeconds || config.sources?.some(row =>
    row.enabled && row.url === pair.audio.source.addonManifest && row.audioOffsetSec);
  return !manual && context && Number.isFinite(vocalOffset(pair, context))
    ? cardSyncStates.confirmed : cardSyncStates.pending;
}

function playableSync(pair, state = cardSyncState(pair)) {
  return state !== cardSyncStates.incompatible && (!pair.requiresProof || state === cardSyncStates.confirmed);
}

function playablePair(pair) {
  return pairAvailable(pair) && playableSync(pair);
}

function finalCardEligible(pair) {
  const { source, track } = pair.video;
  const capture = /\b(?:hd[ ._-]?)?(?:cam(?:rip)?|telesync|telecine)\b|\b(?:hdts|hdtc)\b|(?:^|[\s[.(])(?:ts|tc|sd)(?=$|[\s\]).])/i;
  return [1080, 2160].includes(resolution(track)) && supportedVideoCodec(track) &&
    !track.disposition?.attached_pic && !capture.test(source.release || source.label || '');
}

function cardHdr({ video: { source, track } }) {
  const label = sourceVideoTags(source);
  const dv = dolbyVisionLabel.test(label) || !!dolbyConfig(track);
  const hdr = track.color_transfer === 'smpte2084' || hdrLabel.test(label) || dolbyBase(track) === 'hdr10';
  return hdr ? (dv ? 2 : 1) : 0;
}

function cardAudioQuality({ audio: { source, track } }) {
  const atmos = /\batmos\b/i.test([track.profile, track.tags?.title].join(' ')) ||
    /\batmos\b/i.test(source.release || source.label || '');
  return atmos ? 2 : (track.channels >= 6 ? 1 : 0);
}

function compareCardAudio(a, b) {
  return b.syncConfidence - a.syncConfidence || Number(!!b.confirmed1080Dub) - Number(!!a.confirmed1080Dub) ||
    a.difference - b.difference ||
    cardAudioQuality(b) - cardAudioQuality(a) || b.edition - a.edition ||
    (b.cleanRelease || 0) - (a.cleanRelease || 0);
}

function compareFinalCards(a, b) {
  const nativeBrazilian = pair => Number(pair.native && audioLanguage(pair.audio.track) === 'pt-BR');
  return videoTier(b.video) - videoTier(a.video) || nativeBrazilian(b) - nativeBrazilian(a) ||
    b.syncConfidence - a.syncConfidence ||
    cardHdr(b) - cardHdr(a) || compareCardAudio(a, b) || compareRankedVideos(a, b);
}

function keepConfirmedPairs(previous, incoming) {
  const retained = previous.filter(pair =>
    cardSyncState(pair) === cardSyncStates.confirmed && pairAvailable(pair));
  const keys = new Set(incoming.map(pair => videoFingerprint(pair.video) + '/' + audioCardKey(pair.audio)));
  return [...incoming, ...retained.filter(pair => {
    const key = videoFingerprint(pair.video) + '/' + audioCardKey(pair.audio);
    if (keys.has(key)) return false;
    keys.add(key);
    return true;
  })];
}

function balancedFinalCards(ranked, confirmed, limit) {
  // All confirmed external pairs outrank the tier quotas; native cards retain
  // their normal green reserve with any remaining space.
  const selected = new Set(ranked.filter(pair => cardSyncState(pair) === cardSyncStates.confirmed).slice(0, limit));
  for (const pair of ranked.filter(pair => confirmed.has(pair))) {
    if (selected.size >= Math.min(limit, greenCardReserve)) break;
    selected.add(pair);
  }
  const targetPerTier = Math.floor(limit / 2);
  for (const tier of [2160, 1080]) {
    const reserved = [...selected].filter(pair => videoTier(pair.video) === tier).length;
    const available = ranked.filter(pair => videoTier(pair.video) === tier && !selected.has(pair));
    const count = Math.min(limit - selected.size, Math.max(0, targetPerTier - reserved));
    for (const pair of available.slice(0, count)) selected.add(pair);
  }
  for (const pair of ranked) {
    if (selected.size >= limit) break;
    selected.add(pair);
  }
  return ranked.filter(pair => selected.has(pair));
}

function streamOptions(pairs, limit = streamCardLimit) {
  const finalList = limit === streamCardLimit;
  const states = new Map();
  if (finalList) pairs = pairs.filter(pair => {
    if (!finalCardEligible(pair)) return false;
    const state = cardSyncState(pair);
    states.set(pair, state);
    return playableSync(pair, state);
  });
  const confirmed = new Set(finalList ? pairs.filter(pair => states.get(pair) >= cardSyncStates.confirmed) : []);
  const compare = finalList
    ? (a, b) => states.get(b) - states.get(a) || compareFinalCards(a, b)
    : compareRankedVideos;
  const bestByTrack = new Map(), pairsByTrack = new Map();
  for (const pair of pairs) {
    if (!pairAvailable(pair)) continue;
    const key = videoFingerprint(pair.video);
    if (!pairsByTrack.has(key)) pairsByTrack.set(key, []);
    pairsByTrack.get(key).push(pair);
    const previous = bestByTrack.get(key);
    const preferred = finalList && previous &&
      (states.get(previous) - states.get(pair) ||
        Number(previous.native) - Number(pair.native) || compareCardAudio(pair, previous)) < 0;
    if (!previous || preferred) bestByTrack.set(key, pair);
  }
  const ranked = [...bestByTrack.values()];
  ranked.sort(compare);
  const distinct = distinctVideoPairs(ranked, !finalList).sort(compare);
  const ultra = distinct.filter(pair => videoTier(pair.video) === 2160).slice(0, 2);
  const [primary, ...fullHD] = distinct.filter(pair => videoTier(pair.video) === 1080);
  const backup = fullHD.find(pair => lightFullHD(pair) && pair.syncConfidence === fullHD[0]?.syncConfidence) || fullHD[0];
  const extras = fullHD.filter(pair => pair !== backup).slice(0, 2 - ultra.length);
  const selected = finalList
    ? balancedFinalCards(distinct, confirmed, limit)
    : [...ultra, primary, backup, ...extras].filter(Boolean);
  const usedTracks = new Set(), usedAddons = new Set();
  const choices = selected.map(primaryPair => {
    const synced = Number.isFinite(vocalOffset(primaryPair, rankingContext(primaryPair)));
    return pairsByTrack.get(videoFingerprint(primaryPair.video)).filter(pair =>
      states.get(pair) === states.get(primaryPair) &&
      pair.native === primaryPair.native && pair.syncConfidence === primaryPair.syncConfidence &&
      (!finalList || !!pair.confirmed1080Dub === !!primaryPair.confirmed1080Dub) &&
      Number.isFinite(vocalOffset(pair, rankingContext(pair))) === synced)
      .sort(finalList ? compareCardAudio : (a, b) => b.edition - a.edition || a.difference - b.difference);
  });
  const byProvider = new Map();
  function reserveProvider(index, visited) {
    for (const pair of choices[index]) {
      const provider = pair.audio.source.addonHost;
      if (!provider || visited.has(provider)) continue;
      visited.add(provider);
      const previous = byProvider.get(provider);
      if (!previous || reserveProvider(previous.index, visited)) {
        byProvider.set(provider, { index, pair });
        return true;
      }
    }
    return false;
  }
  if (limit === streamCardLimit) {
    for (let index = 0; index < selected.length && byProvider.size < audioProviderTarget; index++) {
      reserveProvider(index, new Set());
    }
  }
  const reserved = new Map([...byProvider.values()].map(({ index, pair }) => [index, pair]));
  for (const provider of byProvider.keys()) usedAddons.add(provider);
  return selected.map((primaryPair, index) => {
    const videoKey = videoFingerprint(primaryPair.video);
    const diversity = pair => Number(!usedTracks.has(audioCardKey(pair.audio))) * 2 +
      Number(!usedAddons.has(pair.audio.source.addonHost));
    const pair = reserved.get(index) || choices[index].sort((a, b) => diversity(b) - diversity(a))[0] || primaryPair;
    usedTracks.add(audioCardKey(pair.audio));
    usedAddons.add(pair.audio.source.addonHost);
    return { pair, tier: videoTier(pair.video), videoKey, ordinal: index < ultra.length ? index : 0 };
  });
}

const audioCardKey = memoByIdentity(audio => {
  return createHash('sha256').update(JSON.stringify([audio.source.url, audio.track.index])).digest('hex').slice(0, 16);
});

function playbackPairs(pairs, identity) {
  const available = visiblePairs(pairs, identity.profile ?? config.profile).filter(pair => playablePair(pair) &&
    audioPriority(pair.audio.track, identity.audioMode || selectedAudioMode(config)) > 0 && [1080, 2160].includes(videoTier(pair.video)));
  if (identity.tier === undefined) return selectFallback(available);
  const sameTier = available.filter(pair => videoTier(pair.video) === identity.tier);
  const sameVideo = sameTier.filter(pair => videoFingerprint(pair.video) === identity.videoKey);
  const first = sameVideo.find(pair => identity.audioKey === audioCardKey(pair.audio)) || sameVideo[0];
  const eligible = identity.tier === 2160 ? available : sameTier;
  const options = distinctVideoPairs([first, ...streamOptions(eligible, 4).map(option => option.pair), ...eligible].filter(Boolean));
  return selectFallback([...new Set([first, ...options.flatMap(option => eligible.filter(pair => sameVideoFile(option, pair)))].filter(Boolean))]);
}

function addonRole(host, name = '', path = '') {
  const provider = host + ' ' + name;
  if (/\bjackettio\b/i.test(provider)) return 'jackettio';
  if (/\bstremthru[ ._-]*torz\b/i.test(provider) ||
      (/\bstremthru\b/i.test(host) && /\/torz(?:\/|$)/i.test(path))) return 'torz';
  if (/\bbest[ ._-]*cine\b/i.test(provider)) return 'bestcine';
  if (/^fenix(?:flix|hub)(?:[.-]|$)/i.test(host) || /(?:^|\.)fenixhub\.online$/i.test(host)) return 'fenix';
  if (host === 'torrentio.strem.fun' || /^torrentio(?:[.-]|$)/i.test(host)) return 'torrentio';
  if (/^comet(?:[.-]|$)/i.test(host)) return 'comet';
  if (/^aiostreams(?:[.-]|$)/i.test(host)) return 'proxy';
  return 'other';
}


let vodPlaylistCache;

async function getVodEntries(url, signal) {
  if (vodPlaylistCache?.url === url && vodPlaylistCache.expires > Date.now()) return vodPlaylistCache.entries;
  const response = await fetch(sourceURL(url), { signal });
  if (!response.ok || !response.body) throw new Error('HTTP ' + response.status);
  const text = await collectText(Readable.fromWeb(response.body), 4 * 1024 * 1024);
  const entries = [];
  let info;
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (line.startsWith('#EXTINF:')) {
      const fields = /^#EXTINF:(?:[^",]|"[^"]*")*,(.*)$/.exec(line);
      const label = /\btvg-name="([^"]+)"/i.exec(line)?.[1] || fields?.[1];
      const imdb = /\b(?:imdb(?:-id)?|tvg-id)="(tt\d+(?::\d+:\d+)?)"/i.exec(line)?.[1];
      info = label ? { label, imdb } : null;
    } else if (line && !line.startsWith('#') && info) {
      try { entries.push({ ...info, url: sourceURL(new URL(line, response.url || url)).href }); }
      catch { /* Ignore unsupported addresses. */ }
      info = null;
    }
  }
  vodPlaylistCache = { url, entries, expires: Date.now() + 5 * 60 * 1000 };
  return entries;
}

function vodTitle(label) {
  return label.normalize('NFD').replace(/\p{Diacritic}/gu, '').toLowerCase()
    .replace(/\b(?:19|20)\d{2}\b/g, ' ').replace(/[^a-z0-9]+/g, ' ').trim();
}

async function vodAudio(type, id, settings, deadline) {
  const match = /^(tt\d+)(?::(\d+):(\d+))?$/.exec(id);
  if (!match || (type === 'series' && !match[2])) return [];
  const signal = AbortSignal.any([deadline, AbortSignal.timeout(8000)]);
  try {
    const entries = await getVodEntries(settings.vodM3u, signal);
    let candidates = entries.filter(entry => entry.imdb === id);
    if (!candidates.length) {
      const response = await fetch('https://v3-cinemeta.strem.io/meta/' + type + '/' + match[1] + '.json', { signal });
      if (!response.ok || !response.body) return [];
      const { meta } = await collect(Readable.fromWeb(response.body), 2 * 1024 * 1024);
      if (!meta?.name) return [];
      const title = vodTitle(meta.name);
      const year = /(?:19|20)\d{2}/.exec(String(meta.year || meta.releaseInfo || ''))?.[0];
      candidates = entries.filter(entry => {
        if (entry.imdb && entry.imdb.split(':')[0] !== match[1]) return false;
        const episode = /\bs(\d+)\s*e(\d+)\b/i.exec(entry.label);
        if (type === 'series') {
          return episode && Number(episode[1]) === Number(match[2]) &&
            Number(episode[2]) === Number(match[3]) && vodTitle(entry.label.slice(0, episode.index)) === title;
        }
        const listedYear = /\b(?:19|20)\d{2}\b/.exec(entry.label)?.[0];
        return !episode && (!listedYear || !year || listedYear === year) && vodTitle(entry.label) === title;
      });
    }
    const verified = [];
    for (const url of [...new Set(candidates.map(entry => entry.url))].slice(0, 3)) {
      signal.throwIfAborted();
      if (isQuarantined(url)) continue;
      try {
        const source = await probe({ url, headers: {}, label: 'IPTV VOD', addonHost: 'IPTV VOD',
          size: 0, displaySize: 0, cachedDebridVideo: false }, signal);
        if (source.tracks.some(track => track.codec_type === 'audio' && audioPriority(track, settings.language) > 0)) verified.push(source);
      } catch (error) {
        if (signal.aborted) break;
        console.warn('[vod] sondagem: %s', failureReason(error));
      }
    }
    return verified;
  } catch (error) {
    console.warn('[vod] consulta: %s', failureReason(error));
    return [];
  }
}

async function catalogTitle(type, id, addons, deadline) {
  const key = id.replace(/:\d+:\d+$/, '');
  const signal = AbortSignal.any([deadline, AbortSignal.timeout(2000)]);
  const endpoints = /^tt\d+$/.test(key)
    ? [new URL('https://v3-cinemeta.strem.io/meta/' + type + '/' + key + '.json')]
    : addons.slice(0, 4).map(value => {
      const url = new URL(manifestURL(value));
      url.pathname = url.pathname.replace(/manifest\.json$/, 'meta/' + type + '/' + encodeURIComponent(key) + '.json');
      return url;
    });
  try {
    return await Promise.any(endpoints.map(async url => {
      const { meta } = await upstream(url, signal);
      if (meta?.id !== key || typeof meta.name !== 'string' || !meta.name.trim()) throw new Error('Título indisponível');
      const titles = [meta.name];
      for (const field of [meta.aliases, meta.aka]) {
        const entries = Array.isArray(field) ? field : typeof field === 'string' ? [field] :
          field && typeof field === 'object' ? Object.values(field) : [];
        for (const entry of entries.slice(0, 64)) {
          const title = typeof entry === 'string' ? entry : entry?.title || entry?.name;
          if (typeof title === 'string' && title.trim() && title.length <= 300) titles.push(title.trim());
        }
      }
      return [...new Set(titles.map(title => title.trim()))];
    }));
  } catch { return []; }
}

async function findSources(type, id, settings, budget = 9500, early = true, onProgress, prefetch) {
  const started = Date.now();
  const timeout = AbortSignal.timeout(budget);
  const deadline = prefetch?.signal ? AbortSignal.any([timeout, prefetch.signal]) : timeout;
  let officialTitle = [], catalogReady = false;
  const catalog = catalogTitle(type, id, settings.addons, deadline)
    .then(title => { officialTitle = title; }).catch(() => {}).finally(() => { catalogReady = true; });
  const controller = new AbortController();
  const seen = new Set();
  let debridCandidateSelected = false;
  const debridEconomyMode = settings.debridEconomyMode !== false;
  const episode = type === 'series' && /:(\d+):(\d+)$/.exec(id);
  const requested = episode ? { season: Number(episode[1]), number: Number(episode[2]) } : null;
  const queues = settings.addons.map(manifestURL => {
    const { hostname: host, pathname } = new URL(manifestURL);
    const name = settings.sources?.find(source => source.url === manifestURL)?.name || '';
    return { host, name, role: addonRole(host, name, pathname), pending: [], loaded: false, attempts: 0 };
  });
  const verified = [];
  const editionVideos = new Map();
  const editionAudios = new Map();
  const editionScores = new Map();
  const editionPriority = (a, b) => (editionScores.get(b) || 0) - (editionScores.get(a) || 0);
  function rememberEditions(batch) {
    const fresh = new Set(batch);
    const aliases = officialTitle.map(titleCore);
    for (const stream of batch) {
      const edition = editionMetadata(stream);
      if (stream.cachedDebridVideo && [1080, 2160].includes(stream.resolutionHint)) editionVideos.set(stream, edition);
      if (stream.preferredAudio) editionAudios.set(stream, edition);
    }
    for (const [video, a] of editionVideos) for (const [audio, b] of editionAudios) {
      if (video === audio || (!fresh.has(video) && !fresh.has(audio))) continue;
      let score = editionAffinity(a, b, aliases);
      const audioRow = probeCache.get(probeCacheKey(audio));
      const videoRow = audioRow?.expires > Date.now() && probeCache.get(probeCacheKey(video));
      if (videoRow?.expires > Date.now() && videoRow.tracks?.some(reference => reference.codec_type === 'audio' &&
          audioRow.tracks?.some(track => {
            if (track.codec_type !== 'audio' || !audioPriority(track, settings.language)) return false;
            const id = vocalPairKey({ source: video }, { source: audio, track }, reference.index);
            const value = syncCache.get(id) ?? audioRow.vocalOffsets?.[id];
            return Number.isFinite(value) || validClock(value);
          }))) score += 32;
      if (score) for (const stream of [video, audio]) editionScores.set(stream, Math.max(score, editionScores.get(stream) || 0));
    }
  }
  const premiumRelease = stream => /\b(?:remux|blu[. _-]?ray|web[. _-]?dl)\b/i.test(stream.release);
  const videoProbeOrder = (a, b) => Number(b.ptBrGroup) - Number(a.ptBrGroup) ||
    Number(!!b.strongPortuguese) - Number(!!a.strongPortuguese) ||
    cardHdr({ video: { source: b, track: {} } }) - cardHdr({ video: { source: a, track: {} } }) ||
    Number(premiumRelease(b)) - Number(premiumRelease(a)) || b.size - a.size ||
    editionPriority(a, b);
  const audioProbeOrder = (a, b) => Number(!!b.strongPortuguese) - Number(!!a.strongPortuguese) ||
    Number(b.audioDonor) - Number(a.audioDonor) || editionPriority(a, b);
  const videoCandidate = stream => stream.cachedDebridVideo;
  const audioCandidate = stream => stream.preferredAudio || stream.strongPortuguese;
  const inFlight = new Set();
  let active = 0;
  let received = 0;
  const failures = new Map();
  let rejectedCache = 0;
  let upstreamCount = 0;
  let settled = false;
  let dispatched = 0;
  let publishedCount = -1, lastReport = -Infinity, progressTimer;
  await new Promise((resolve, reject) => {
    const finish = () => { settled = true; clearTimeout(progressTimer); resolve(); };
    deadline.addEventListener('abort', finish, { once: true });
    const reportProgress = () => {
      if (settled || !early || !onProgress || !catalogReady || !verified.length ||
          publishedCount === verified.length || progressTimer) return;
      // Discovery returns the final ranking directly, including the last pending batch.
      if (upstreamCount === queues.length && !inFlight.size && !queues.some(queue => queue.pending.length)) return;
      const delay = lastReport + progressIntervalMs - Date.now();
      if (delay > 0) {
        progressTimer = setTimeout(() => { progressTimer = undefined; reportProgress(); }, delay);
        return;
      }
      publishedCount = verified.length;
      lastReport = Date.now();
      try {
        onProgress(rank(verified, settings.language, type, officialTitle, id));
      } catch (error) {
        settled = true;
        controller.abort();
        reject(error);
      }
    };
    catalog.then(reportProgress);
    function pump() {
      if (settled) return;
      for (const queue of queues) queue.pending = queue.pending.filter(stream => {
        if (isQuarantined(stream.url) || negativeHit(mediaFailureKey(stream))) return false;
        const cached = cachedProbe(stream);
        if (!cached) return !(debridEconomyMode && debridCandidateSelected && stream.debrid);
        verified.push(cached);
        return false;
      });
      reportProgress();
      if (prefetch?.collectOnly) {
        if (upstreamCount === queues.length) finish();
        return;
      }
      while (active < (prefetch?.idle ? 1 : probeConcurrency())) {
        if (prefetch?.idle && hasActiveHls()) { finish(); return; }
        // Prefer the addon with the fewest dispatches on each pass. A slow
        // addon can join the rotation as soon as its catalog response arrives.
        const available = queues.filter(queue => queue.pending.length)
          .sort((a, b) => a.attempts - b.attempts);
        if (!available.length) {
          if (!active && upstreamCount === queues.length) finish();
          return;
        }
        const preferAudio = dispatched % 3 === 1;
        const preferred = preferAudio ? audioCandidate : videoCandidate;
        const queue = available.find(candidate => candidate.attempts === available[0].attempts &&
          candidate.pending.some(preferred)) || available[0];
        const choices = queue.pending.filter(preferred);
        const stream = preferAudio && choices.length ? choices.sort(audioProbeOrder)[0] :
          choices[0] || queue.pending[0];
        queue.pending.splice(queue.pending.indexOf(stream), 1);
        if (debridEconomyMode && stream.debrid) {
          debridCandidateSelected = true;
          for (const candidate of queues) candidate.pending = candidate.pending.filter(item => !item.debrid);
        }
        queue.attempts++;
        dispatched++;
        active++;
        inFlight.add(stream);
        probe(stream, controller.signal)
          .then(result => {
            if (!settled) verified.push(result);
          }, error => {
            if (settled) return;
            const reason = error.message;
            failures.set(reason, (failures.get(reason) || 0) + 1);
            console.warn('[sonda] %s %s addon=%s ref=%s %s', type, id, queue.host,
              createHash('sha256').update(stream.url).digest('hex').slice(0, 12), reason);
          })
          .finally(() => {
            active--;
            inFlight.delete(stream);
            pump();
          });
      }
    }

    const loadQueue = (configuredManifest, index) => {
      if (deadline.aborted) return Promise.resolve();
      const queue = queues[index];
      const configuredName = queue.name;
      const videoDebrid = queue.role === 'torz' || queue.role === 'jackettio';
      const brazilianSource = brazilianAddon.test(queue.host) || brazilianAddon.test(configuredName);
      const audioDonor = brazilianSource || queue.role === 'bestcine' || queue.role === 'fenix' ||
        /\b(?:froststream|brasil[ ._-]*rd|iracemaflix|mico[ ._-]*le[aã]o)\b/iu.test(queue.host + ' ' + configuredName);
      const url = addonStreamURL(configuredManifest, type, id);
      const addonStarted = Date.now();
      const addonSignal = queue.role === 'proxy'
        ? AbortSignal.any([deadline, AbortSignal.timeout(20000)])
        : deadline;
      const cachedResponse = prefetch?.responses?.get(configuredManifest);
      return (cachedResponse ? Promise.resolve(cachedResponse) : upstream(url, addonSignal, configuredManifest))
        .then(data => {
          if (deadline.aborted) return;
          if (prefetch?.collectOnly && Array.isArray(data.streams) &&
              !data.streams.some(s => s?.url && isQuarantined(s.url))) prefetch.responses.set(configuredManifest, data);
          const streams = Array.isArray(data.streams) ? data.streams : [];
          received += streams.length;
          const batch = [];
          for (const stream of streams) {
            if (!stream?.url || isQuarantined(stream.url)) continue;
            const label = [stream.name, stream.title, stream.description].join(' ');
            const filename = stream.behaviorHints?.filename || stream.filename || '';
            if (!matchesEpisode(stream, filename, requested)) continue;
            const release = label + ' ' + filename;
            const tier = resolutionHint(release);
            const tags = videoTags(release);
            const videoRejected = advertised4KAvc(tags, tier) || /\bvc[\s._-]*1\b/i.test(tags);
            try {
              const parsedURL = sourceURL(stream.url);
              if (informationalStream(stream, parsedURL)) continue;
              const url = parsedURL.href;
              const descriptionAudioHint = descriptionBrazilianAudio(stream.description);
              const ptBrGroup = ptBrGroupLabel.test(stream.description || '');
              const brazilianAudioHint = descriptionAudioHint || explicitBrazilianDub.test([stream.name, stream.title, filename].join(' ')) ||
                brazilianSource && brazilianPlayerLabel.test(release) && !dubbedAudioHint.test(release);
              const cached = announcedCached(stream, release) || additionalCachedVideo(stream, release, parsedURL);
              const reserve = audioReserve(stream, release, parsedURL);
              if (pendingDownload(stream, release) || /\.torrent$/i.test(parsedURL.pathname)) {
                rejectedCache++;
                continue;
              }
              const size = advertisedSize(stream, label) || displaySizeFromAddon(label);
              const profile = settings.profile;
              const allowedResolution = tier === 2160 && profile?.mode !== '1080p' ||
                tier === 1080 && profile?.mode !== '4k';
              const cachedDebridVideo = !audioDonor && !videoRejected &&
                (allowedResolution || !tier && (cached || videoDebrid)) &&
                (!profile?.maxGB || !size || size <= profile.maxGB * 1e9);
              const nativeProbePriority = queue.role === 'proxy' && cachedDebridVideo && tier === 2160;
              const languageTier = audioProbeTier(release);
              const preferredAudio = audioDonor || reserve || brazilianAudioHint || ptBrGroup || languageTier > 0;
              if (!cachedDebridVideo && !preferredAudio) { rejectedCache++; continue; }

              if (isQuarantined(url)) continue;
              const headers = inputHeaders(stream);
              const identity = JSON.stringify([url, headers]);
              if (seen.has(identity)) continue;
              const prior = settings.language === 'pt-BR' && probeCache.get(probeCacheKey({ url, headers }));
              const skipAudio = prior && usableProbe(prior) && (prior.englishOnly ??= englishOnly(prior.tracks));
              if (skipAudio && !cachedDebridVideo) continue;
              seen.add(identity);
              const debrid = videoDebrid || debridOrDownload(parsedURL) || torBoxCacheTag.test(label) || otherDebridCacheTag.test(label) ||
                /\b(?:torbox|real[\s_-]*debrid|all[\s_-]*debrid|premiumize|debrid[\s_-]*link|tb\+|rd\+|ad\+)/i.test(label + ' ' + configuredName) ||
                debridOrDownload(new URL(configuredManifest));
              batch.push({ url, headers, label, release, debrid,
                videoFilenameKey: normalizedVideoFilename({ url, filename, title: stream.title, description: stream.description }),
                filename: typeof filename === 'string' ? filename : '',
                seriesTitle: typeof stream.title === 'string' ? stream.title.slice(0, 512) : '',
                audioReserve: reserve && !cachedDebridVideo, audioDonor, cachedDebridVideo, nativeProbePriority,
                addonHost: queue.host, addonManifest: configuredManifest, size, resolutionHint: tier,
                fileIndex: Number.isSafeInteger(stream.fileIdx) && stream.fileIdx >= 0 ? stream.fileIdx : undefined,
                infoHash: typeof stream.infoHash === 'string' ? stream.infoHash.trim().toLowerCase() : '',
                brazilianAudioHint, ptBrGroup, descriptionBrazilianAudio: descriptionAudioHint,
                preferredAudio: !skipAudio && preferredAudio,
                strongPortuguese: !skipAudio && (brazilianAudioHint || ptBrGroup || languageTier >= 3),
                addonRole: queue.role,
                directVideo: (videoDebrid || ['torrentio', 'comet'].includes(queue.role)) && addonRole(parsedURL.hostname) !== 'proxy' });
            } catch { /* Invalid stream URL. */ }
          }
          rememberEditions(batch);
          const videos = batch.filter(videoCandidate).sort(videoProbeOrder);
          const leadingProxy = queue.role === 'proxy'
            ? batch.find(stream => stream.nativeProbePriority) : undefined;
          const audios = batch.filter(audioCandidate).sort(audioProbeOrder);
          queue.pending = [...new Set([leadingProxy, ...mixResolutions(videos),
            ...videos, ...audios].filter(Boolean))];
          console.log('[addon] %s HTTP 200: %d resultados, %d URLs novas, %d selecionadas, %d ms',
            url.hostname, streams.length, batch.length, queue.pending.length, Date.now() - addonStarted);
        })
        .catch(error => {
          logAddonError(url.hostname, 'consulta ou seleção', error);
          const code = String(error.cause?.code || error.cause?.errors?.[0]?.code || '');
          const reason = addonSignal.aborted ? addonSignal.reason.name : error.name;
          console.warn('[addon] %s: %s%s em %d ms', url.hostname, reason,
            /^[A-Z][A-Z0-9_]*$/.test(code) ? ' ' + code : '', Date.now() - addonStarted);
        })
        .finally(() => { queue.loaded = true; upstreamCount++; pump(); });
    };
    if (!settings.addons.length) finish();
    else if (prefetch?.collectOnly) {
      settings.addons.reduce((chain, addon, index) =>
        chain.then(() => loadQueue(addon, index)), Promise.resolve()).catch(finish);
    } else settings.addons.forEach(loadQueue);
  });
  controller.abort();
  if (!deadline.aborted) await catalog;
  let pairs = rank(verified, settings.language, type, officialTitle, id);
  if (!prefetch?.collectOnly && !prefetch?.idle && settings.vodM3u && !deadline.aborted &&
      !pairs.some(pair => playableSync(pair) && [1080, 2160].includes(videoTier(pair.video))) &&
      verified.some(source => source.cachedDebridVideo && source.tracks.some(track =>
        track.codec_type === 'video' && [1080, 2160].includes(resolution(track)) && supportedVideoCodec(track)))) {
    const audio = await vodAudio(type, id, settings, deadline);
    if (audio.length) {
      pairs = rank([...verified, ...audio], settings.language, type, officialTitle, id);
      onProgress?.(pairs);
    }
  }
  console.log('[busca] %s %s: %d resultados, %d sem cache confirmado, %d sondados, %d pendentes ao encerrar, %d pares, %d ms; falhas: %s',
    type, id, received, rejectedCache, verified.length, active, pairs.length, Date.now() - started,
    JSON.stringify(Object.fromEntries(failures)));
  return pairs;
}

const pause = ms => new Promise(resolve => setTimeout(resolve, ms));

const pausedMediaProcesses = new WeakSet();
function setMediaPaused(child, paused) {
  if (process.platform === 'win32' || child.exitCode !== null || child.signalCode !== null ||
      pausedMediaProcesses.has(child) === paused) return;
  if (!child.kill(paused ? 'SIGSTOP' : 'SIGCONT')) return;
  if (paused) pausedMediaProcesses.add(child);
  else pausedMediaProcesses.delete(child);
}

async function stopFfmpeg(child, done) {
  child.kill();
  setMediaPaused(child, false);
  let timer;
  const waitForClose = () => Promise.race([done.then(() => true),
    new Promise(resolve => { timer = setTimeout(() => resolve(false), 3000).unref(); })]);
  try {
    if (await waitForClose()) return true;
    child.kill('SIGKILL');
    if (await waitForClose()) return true;
    console.warn('[hls] FFmpeg não confirmou encerramento no prazo');
    return false;
  } finally { clearTimeout(timer); }
}

function mediaInput(source, offset, preservePreroll = false, finiteHls = false) {
  const remote = /^https?:\/\//i.test(source.url);
  const reconnect = remote ? [
    '-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_at_eof', finiteHls ? '0' : '1', '-reconnect_delay_max', '5'
  ] : [];
  return [...inputOptions(1000000, 1000000, remote ? 15000000 : 10000000), ...reconnect,
    ...tlsInputOptions(source.url), ...ffHeaders(source.headers), '-fflags', '+genpts',
    '-ss', offset.toFixed(3), ...(preservePreroll ? ['-noaccurate_seek'] : []), '-i', source.url];
}

async function remuxStart(source, track, requested, signal) {
  const { stdout } = await exec(ffprobe, ['-v', 'error', ...inputOptions(1000000, 1000000),
    ...tlsInputOptions(source.url), ...ffHeaders(source.headers), '-select_streams', String(track.index),
    '-read_intervals', requested.toFixed(3) + '%+#64', '-show_packets', '-show_format',
    '-show_entries', 'packet=pts_time,flags:format=start_time', '-of', 'json', source.url],
  { signal, timeout: 8000, maxBuffer: 128 * 1024, windowsHide: true });
  const { packets, format } = JSON.parse(stdout);
  const origin = Number(format?.start_time) || 0;
  const keyframes = (packets || []).filter(packet => packet.flags?.includes('K'))
    .map(packet => Number(packet.pts_time) - origin)
    .filter(pts => Number.isFinite(pts) && pts <= requested + 0.001);
  if (keyframes.length) return Math.max(0, ...keyframes);
}

// Converted audio can be shared only with the same delay and playback rate.
const audioCaptures = new Map();
const audioIdleTTL = 10 * 60 * 1000;
const audioCopyLimit = 512 * 1024 * 1024;

function convertExternalAudio({ source, track }, offset) {
  if (offset || /^(?:truehd|mlp|dts|dca|pcm|flac|alac)/i.test(track.codec_name)) return true;
  const seconds = Math.max(Number(source.duration) || 0, Number(track.duration) || 0);
  const rate = Number(track.bit_rate);
  // Include container overhead. Unknown sizes use the bounded bitrate path.
  return !(rate > 0 && seconds > 0 && seconds * (rate / 8 + 4096) < audioCopyLimit);
}

function retireAudio(capture) {
  if (audioCaptures.get(capture.key) === capture) audioCaptures.delete(capture.key);
  if (capture.readers.size) return;
  if (!capture.ended) {
    if (capture.child) setMediaPaused(capture.child, false);
    capture.controller.abort();
    return; // The writer schedules removal only after close.
  }
  if (capture.directory && !capture.removing) {
    capture.removing = true;
    pendingCleanup.add(capture.directory);
    queueMicrotask(requestIdleSweep);
  }
}

function pruneAudio(now = Date.now()) {
  let bytes = 0, count = 0;
  const idle = [...audioCaptures.values()].filter(c => !c.readers.size)
    .sort((a, b) => b.idleSince - a.idleSince);
  for (const capture of idle) {
    if (now - capture.idleSince >= audioIdleTTL || count >= 8 || bytes + capture.size > 2 * audioCopyLimit) {
      retireAudio(capture);
    } else {
      bytes += capture.size;
      count++;
    }
  }
}

function releaseAudio(job, capture) {
  if (!capture || !capture.readers.delete(job)) return;
  job.localAudio.delete(capture.key);
  if (capture.readers.size) return;
  if (!capture.ended || capture.error || audioCaptures.get(capture.key) !== capture) return retireAudio(capture);
  capture.idleSince = Date.now();
  pruneAudio();
}

async function prepareAudio(job, audio, offset, adjustment = 0, tempo = 1) {
  const signal = job.controller.signal;
  signal.throwIfAborted();
  pruneAudio();
  const convert = convertExternalAudio(audio, offset);
  const duration = Number(trackDurationSeconds(audio));
  const expected = Number.isFinite(duration) && duration > offset ? duration - offset : 0;
  const key = JSON.stringify([probeCacheKey(audio.source), audio.source.size, audio.source.duration,
    audio.track.index, audio.track.codec_name, offset.toFixed(3), expected, convert,
    ...(convert ? [adjustment, tempo] : [])]);
  let capture = audioCaptures.get(key);
  if (!capture) {
    capture = { key, url: audio.source.url, readers: new Set(), controller: new AbortController(), ended: false,
      converted: convert, expected, adjustment: convert ? adjustment : 0, tempo: convert ? tempo : 1 };
    audioCaptures.set(key, capture);
    capture.ready = startAudioCapture(capture, audio, offset, convert, job.directory).catch(error => {
      capture.error ||= error;
      if (!capture.child) capture.ended = true;
      retireAudio(capture);
      throw error;
    });
  }
  capture.readers.add(job);
  if (capture.child && pausedMediaProcesses.has(capture.child)) {
    capture.lastProgress = Date.now();
    setMediaPaused(capture.child, false);
  }
  job.localAudio.set(key, capture);
  let abort;
  try {
    await Promise.race([capture.ready, new Promise((_, reject) => {
      abort = () => reject(signal.reason);
      signal.addEventListener('abort', abort, { once: true });
    })]);
    signal.throwIfAborted();
    if (capture.error) throw capture.error;
    return capture;
  } catch (error) {
    releaseAudio(job, capture);
    throw error;
  } finally {
    signal.removeEventListener('abort', abort);
  }
}

async function startAudioCapture(capture, audio, offset, convert, sessionDirectory) {
  const signal = capture.controller.signal;
  const parent = join(sessionDirectory, '..');
  await requireHlsSpace(parent);
  capture.directory = await mkdtemp(join(parent, 'meustreammux-' + process.pid + '-'));
  const path = capture.path = join(capture.directory, 'audio.mka');
  signal.throwIfAborted();
  const opening = AbortSignal.timeout(8000);
  const source = await resolveMedia(audio.source, AbortSignal.any([signal, opening]));
  opening.throwIfAborted();
  signal.throwIfAborted();
  const child = spawn(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-xerror', '-nostdin', '-y',
    ...mediaInput(source, offset, false, true), '-map', '0:' + audio.track.index,
    ...(convert ? muxAudioOptions(audio.track, capture.adjustment, true, true, 0, capture.tempo) : ['-c:a', 'copy']),
    '-live', '1', '-cluster_time_limit', '0', '-flush_packets', '1',
    '-progress', 'pipe:1', '-f', 'matroska', path],
  { signal, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] });
  let audioErrors = '';
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', chunk => { audioErrors = (audioErrors + chunk).slice(-4096); });
  capture.child = child;
  return new Promise((resolve, reject) => {
    let bufferTimer, stallTimer, audioTime = 0, nextSpaceCheck = 0;
    const checkStall = () => {
      const waiting = 15000 - (Date.now() - capture.lastProgress);
      if (pausedMediaProcesses.has(child)) stallTimer = setTimeout(checkStall, 15000);
      else if (waiting > 0) stallTimer = setTimeout(checkStall, waiting);
      else fail('Áudio sem progresso em 15 s');
    };
    const fail = message => {
      capture.error ||= new Error(message);
      stopFfmpeg(child, capture.done).then(stopped => {
        if (!stopped) retireAudio(capture);
        reject(capture.error);
      });
    };
    const noFirstBytes = () => fail('Áudio sem dados iniciais em 8 s');
    opening.addEventListener('abort', noFirstBytes, { once: true });
    const progress = createInterface({ input: child.stdout });
    progress.on('error', error => {
      if (signal.aborted) return;
      logRuntimeError('ffmpeg: progresso do áudio', error);
      fail('Falha ao ler o progresso da extração de áudio');
    });
    progress.on('line', line => {
      const match = /^out_time_(?:us|ms)=(\d+)$/.exec(line);
      const nextTime = match ? Number(match[1]) : 0;
      if (capture.error || nextTime <= audioTime) return;
      if (Date.now() >= nextSpaceCheck) {
        nextSpaceCheck = Date.now() + 3000;
        requireHlsSpace(parent).catch(error => {
          if (!capture.ended && !signal.aborted) fail(error.message);
        });
      }
      if (!audioTime) {
        opening.removeEventListener('abort', noFirstBytes);
        bufferTimer = setTimeout(() => fail('Áudio sem buffer inicial de 6 s'), 20000);
      }
      audioTime = nextTime;
      capture.audioTime = nextTime;
      capture.lastProgress = Date.now();
      clearTimeout(stallTimer);
      stallTimer = setTimeout(checkStall, 15000);
      if (nextTime >= 6000000) {
        clearTimeout(bufferTimer);
        resolve();
      }
    });
    capture.done = new Promise(done => {
      child.once('error', error => { capture.error = error; });
      child.once('close', async (code, exitSignal) => {
        opening.removeEventListener('abort', noFirstBytes);
        clearTimeout(bufferTimer);
        clearTimeout(stallTimer);
        try {
          const size = (await stat(path)).size;
          if (capture.error || code !== 0 || size === 0 || !audioTime) throw new Error('Extração de áudio incompleta');
          // FFmpeg reports output time in microseconds. Undo the applied delay
          // and tempo before comparing against the remaining source duration.
          const extracted = (audioTime / 1e6 - capture.adjustment) * capture.tempo;
          if (capture.expected && extracted < 0.95 * capture.expected)
            throw new Error('Extração de áudio abaixo de 95% da duração esperada');
          capture.size = size;
          resolve(); // Clips shorter than the initial buffer can play once complete.
        } catch (error) {
          capture.error ||= error;
          capture.error.stderr ||= audioErrors;
          for (const job of capture.readers) {
            if (job.controller.signal.aborted) continue;
            console.warn('[play] áudio %s/%s incompleto (saída %s, sinal %s)', job.type, job.id, code, exitSignal);
            if (!expireAudioLink(job, audio, capture.error)) {
              recordPlaybackError('ffmpeg', job, 'audio_extraction_incomplete', null, { input: 'audio', provider: audio.source.addonHost });
              (job.failedAudio ??= new Set()).add(probeCacheKey(audio.source));
            }
          }
          reject(capture.error);

        } finally {
          capture.ended = true;
          capture.child = null;
          if (capture.error || !capture.readers.size) retireAudio(capture);
          done();
        }
      });
    });
  });

}

async function* readGrowingAudio(capture, signal) {
  const releaseDirectory = retainHlsDirectory(capture.directory);
  let file;
  let offset = 0;
  try {
    file = await open(capture.path, 'r');
    while (!signal.aborted) {
      const ended = capture.ended;
      const buffer = Buffer.allocUnsafe(64 * 1024);
      const { bytesRead } = await file.read(buffer, 0, buffer.length, offset);
      if (bytesRead) {
        offset += bytesRead;
        yield buffer.subarray(0, bytesRead);
      } else if (ended) {
        if (capture.error) throw capture.error;
        return;
      } else {
        await pause(75);
      }
    }
  } finally {
    try { await file?.close(); } finally { releaseDirectory(); }
  }
}

const syncCachePath = join(dataDir, 'audio-sync-cache.json');
const syncCache = new Map();
const syncCacheLimit = 2000;
const syncWindowMarker = 'wide-window-v1';
const syncSampleSeconds = 35;
const syncPcmRate = 8000;
const syncAnalysisTimeoutMs = 75000;
const syncMaxLag = 700;
const incompatibleEdition = 'incompatible_edition';
const syncCachedMaxOffset = 35;
let syncCacheWrite = Promise.resolve();
let pendingSyncBatch;
const syncSchema = 'vocal-clock-v2';

function validClock(value) {
  return value?.v === 2 && Number.isFinite(value.offset) && Math.abs(value.offset) <= syncCachedMaxOffset &&
    filmRates.some(v => filmRates.some(a => v / a === value.tempo));
}

function persistSyncCache() {
  // Share one atomic snapshot until I/O begins. Later writes wait for the next snapshot.
  if (pendingSyncBatch) return pendingSyncBatch;
  const write = syncCacheWrite.then(() => new Promise(resolve => setImmediate(resolve))).then(() => {
    pendingSyncBatch = undefined;
    return writeCacheAtomically(syncCachePath, [[syncWindowMarker, true], [syncSchema, true], ...syncCache]);
  });
  syncCacheWrite = write.catch(error => console.warn('[sync] cache: %s', error.code || error.name));
  pendingSyncBatch = write;
  return write;
}

try {
  {
    const entries = await readCacheEntries(syncCachePath, 512 * 1024, [[syncWindowMarker, true]]);
    if (Array.isArray(entries)) {
      const wideWindow = entries.some(entry => Array.isArray(entry) && entry[0] === syncWindowMarker && entry[1] === true);
      for (const entry of entries.filter(entry => Array.isArray(entry) && entry[0] !== syncWindowMarker).slice(-syncCacheLimit)) {
        const [key, offset] = entry;
        if (/^[a-f0-9]{64}$/.test(key) && (validClock(offset) || offset === incompatibleEdition || (Number.isFinite(offset) && Math.abs(offset) <= syncCachedMaxOffset)) &&
            (wideWindow || offset !== 0)) syncCache.set(key, offset);
      }
      if (!wideWindow) await persistSyncCache();
    }
  }
} catch (error) {
  if (error.code !== 'ENOENT') console.warn('[sync] cache ignorado: %s', error.code || error.name);
}

function speechOnsets(activity) {
  const onsets = [];
  let quiet = 0;
  for (let i = 0; i + 3 < activity.length; i++) {
    if (activity[i] < 0.2) {
      quiet++;
      continue;
    }
    if (quiet >= 30 && activity[i] >= 0.35 &&
        activity.slice(i, i + 4).filter(weight => weight >= 0.35).length >= 3) onsets.push(i);
    quiet = 0;
  }
  return onsets;
}

function soundEnvelope(pcm) {
  const frameBytes = syncPcmRate / 20 * 2; // 50 ms of mono PCM16.
  const envelope = [], periodicity = [];
  const fine = new Float32Array(Math.floor(pcm.length / frameBytes) * 10);
  let sum = 0, squares = 0;
  for (let start = 0; start + frameBytes <= pcm.length; start += frameBytes) {
    let energy = 0;
    for (let j = start; j < start + frameBytes; j += 80) {
      let part = 0;
      for (let i = j; i < j + 80; i += 2) part += pcm.readInt16LE(i) ** 2;
      energy += part;
      fine[j / 80] = Math.log1p(part / 40);
    }
    const level = Math.log1p(energy / (frameBytes / 2));
    envelope.push(level);
    // Pitch-range periodicity provides speech evidence, together with modulation.
    let voiced = 0;
    for (let lag = 20; lag <= 96; lag += 2) {
      let cross = 0, left = 0, right = 0;
      for (let i = start + lag * 2; i < start + frameBytes; i += 8) {
        const x = pcm.readInt16LE(i), y = pcm.readInt16LE(i - lag * 2);
        cross += x * y; left += x * x; right += y * y;
      }
      if (left && right) voiced = Math.max(voiced, cross / Math.sqrt(left * right));
    }
    periodicity.push(voiced);
    sum += level;
    squares += level * level;
  }
  if (!envelope.length) return [];
  const mean = sum / envelope.length;
  const variance = squares / envelope.length - mean * mean;
  if (variance < 0.01) return [];
  const scale = 1 / Math.sqrt(variance);
  const levels = [...envelope].sort((a, b) => a - b);
  const floor = levels[Math.floor(levels.length * 0.2)];
  const gate = Math.max(0.6, (levels[Math.floor(levels.length * 0.8)] - floor) * 0.25);
  const activity = envelope.map((level, i) => {
    const local = envelope.slice(Math.max(0, i - 4), i + 5);
    const modulation = Math.max(...local) - Math.min(...local);
    return Math.min(1, Math.max(0, (level - floor) / gate)) *
      Math.min(1, Math.max(0, (periodicity[i] - 0.35) / 0.45)) *
      Math.min(1, modulation / 1.4);
  });
  if (activity.filter(weight => weight >= 0.35).length < 40) return [];
  let previous = (envelope[0] - mean) * scale;
  envelope[0] = 0;
  for (let i = 1; i < envelope.length; i++) {
    const current = (envelope[i] - mean) * scale;
    envelope[i] = 0.65 * Math.max(0, current - previous) + 0.35 * current;
    previous = current;
  }
  return { fine, envelope, activity, onsets: speechOnsets(activity) };
}

function acousticScores(reference, dub, seconds, maxLag, lagOrigin = 0, candidateOffset) {
  const minimumFrames = seconds * 20 - 10;
  if (!reference.envelope || !dub.envelope || reference.envelope.length < minimumFrames ||
      dub.envelope.length < minimumFrames) return { reason: 'insufficient_acoustic_data', scores: [] };
  const scores = [];
  const dubOnsets = new Set(dub.onsets);
  for (let lag = -maxLag - lagOrigin; lag <= maxLag - lagOrigin; lag++) {
    if (candidateOffset !== undefined && Math.abs(-(lag + lagOrigin) - candidateOffset) > 10) continue;
    let a = 0, b = 0, aa = 0, bb = 0, ab = 0, totalWeight = 0;
    const first = Math.max(0, -lag);
    const end = Math.min(reference.envelope.length, dub.envelope.length - lag);
    const count = end - first;
    if (count < 180) continue;
    for (let i = first; i < end; i++) {
      const x = reference.envelope[i], y = dub.envelope[i + lag];
      const weight = Math.min(reference.activity[i], dub.activity[i + lag]);
      totalWeight += weight;
      a += weight * x; b += weight * y;
      aa += weight * x * x; bb += weight * y * y; ab += weight * x * y;
    }
    if (totalWeight < 35) continue;
    const varianceA = aa - a * a / totalWeight;
    const varianceB = bb - b * b / totalWeight;
    if (varianceA < totalWeight * 0.01 || varianceB < totalWeight * 0.01) continue;
    const correlation = (ab - a * b / totalWeight) / Math.sqrt(varianceA * varianceB);
    let matchingOnsets = 0;
    for (const onset of reference.onsets) {
      if (onset < first || onset >= end) continue;
      const target = onset + lag;
      if ([-2, -1, 0, 1, 2].some(delta => dubOnsets.has(target + delta))) matchingOnsets++;
    }
    const score = correlation + 0.02 * Math.min(3, matchingOnsets);
    scores.push({ lag: lag + lagOrigin, score, correlation, floor: count < 240 ? 0.65 : 0.5 });
  }
  return { scores };
}

function judgeAcousticScores(scores, report, measure) {
  let metrics = { offsetMs: null, correlacao: null, standardScore: null };
  const reject = reason => { report(reason); measure({ ...metrics, aprovada: false, motivo: reason }); return null; };
  scores.sort((a, b) => b.score - a.score);
  const best = scores[0];
  if (!best) return reject('insufficient_weight_or_variance');
  const alternatives = scores.filter(value => Math.abs(value.lag - best.lag) > 3);
  const mean = alternatives.length ? alternatives.reduce((sum, value) => sum + value.score, 0) / alternatives.length : null;
  const deviation = alternatives.length ? Math.sqrt(alternatives.reduce((sum, value) =>
    sum + (value.score - mean) ** 2, 0) / alternatives.length) : null;
  const standardScore = alternatives.length ? (best.score - mean) / Math.max(deviation, 0.01) : null;
  metrics = { offsetMs: -best.lag * 50, correlacao: best.correlation, standardScore,
    peakMargin: alternatives.length ? best.score - alternatives[0].score : null, correlationFloor: best.floor };
  if (best.correlation < best.floor * 0.82) return reject('correlation_below_threshold');
  if (alternatives.length < 16) return reject('insufficient_alternative_peaks');
  if (best.score - alternatives[0].score < 0.07) return reject('ambiguous_peak');
  if (best.correlation < best.floor && standardScore < 3.5) return reject('correlation_below_threshold');
  if (standardScore < 2.5) return reject('standard_score_below_threshold');
  measure({ ...metrics, aprovada: true });
  return -best.lag;
}

// Only refine an already accepted 50 ms peak. Ignore weak or periodic transients.
function refineLag(a, b, coarse, origin) {
  if (!a.fine || !b.fine) return coarse;
  const peaks = [];
  for (let shift = -10; shift <= 10; shift++) {
    const lag = coarse * 10 + shift, delta = lag + origin * 10;
    if (Math.abs(lag) > syncMaxLag * 10) continue;
    let xx = 0, yy = 0, xy = 0, count = 0;
    const end = Math.min(a.fine.length, b.fine.length + delta);
    for (let i = Math.max(2, delta + 2); i < end; i++) {
      const j = i - delta;
      if (Math.max(a.activity[Math.floor(i / 10)], b.activity[Math.floor(j / 10)]) < 0.35) continue;
      const x = a.fine[i] - a.fine[i - 2], y = b.fine[j] - b.fine[j - 2];
      xx += x * x; yy += y * y; xy += x * y; count++;
    }
    if (count >= 300 && xx && yy) peaks.push({ lag, score: xy / Math.sqrt(xx * yy) });
  }
  peaks.sort((x, y) => y.score - x.score);
  const best = peaks[0];
  if (!best || best.score < 0.35 || peaks.some(p => Math.abs(p.lag - best.lag) > 2 && best.score - p.score < 0.05))
    return coarse;
  return best.lag / 10;
}

function sampleAudioOffset(reference, dub, seconds = syncSampleSeconds, maxLag = syncMaxLag, report = () => {}, lagOrigin = 0, measure = () => {}) {
  const { scores, reason } = acousticScores(reference, dub, seconds, maxLag, lagOrigin);
  if (reason) {
    report(reason);
    measure({ offsetMs: null, correlacao: null, standardScore: null, aprovada: false, motivo: reason });
    return null;
  }
  let metrics;
  const coarse = judgeAcousticScores(scores, report, value => { metrics = value; });
  const lag = coarse === null ? null : refineLag(reference, dub, coarse, lagOrigin);
  measure(lag === null ? metrics : { ...metrics, offsetMs: Math.round(lag * 50) }, coarse);
  return lag;
}

// Only one isolated accepted vote may trigger a targeted tie-break.
// Two competing corroborated groups remain a hard incompatibility.
function isolatedVocalConflict(samples, first, last) {
  const ordered = [...samples].sort((a, b) => a.lag - b.lag);
  const candidates = [];
  for (const anchor of ordered) {
    const group = ordered.filter(v => v.lag >= anchor.lag && v.lag - anchor.lag <= 3);
    if (group.length < 2 || Math.max(...group.map(v => v.start)) - Math.min(...group.map(v => v.start)) <
        Math.max(syncSampleSeconds, (last - first) * 0.25)) continue;
    const others = ordered.filter(v => !group.includes(v));
    if (others.length !== 1 || !group.every(v => Math.abs(v.lag - others[0].lag) > 5)) continue;
    const middle = Math.floor(group.length / 2);
    const offset = Math.round((group[middle].lag + group[Math.floor((group.length - 1) / 2)].lag) / 2);
    candidates.push({ group, offset, divergent: others[0] });
  }
  return candidates.sort((a, b) => b.group.length - a.group.length)[0];
}

function resolveVocalTie(conflict, votes) {
  const near = (lag, target) => Math.abs(lag - target) <= 3;
  const classified = votes.map(lag => {
    const main = near(lag, conflict.offset), other = near(lag, conflict.divergent.lag);
    return main === other ? 'uncertain' : main ? 'main' : 'divergent';
  });
  if (classified.includes('uncertain') || (classified.includes('main') && classified.includes('divergent'))) return {};
  if (classified.includes('divergent')) return { incompatible: true };
  if (classified.includes('main')) return { offset: conflict.offset / 20 };
  return {};
}

function vocalConsensus(samples, first, last) {
  const ordered = [...samples].sort((a, b) => a.lag - b.lag);
  const groups = ordered.map(anchor => ordered.filter(sample =>
    sample.lag >= anchor.lag && sample.lag - anchor.lag <= 3));
  const median = group => {
    const middle = Math.floor(group.length / 2);
    return (group[middle].lag + group[Math.floor((group.length - 1) / 2)].lag) / 2;
  };
  const span = last - first;
  const support = group => Math.max(...group.map(sample => sample.start)) -
    Math.min(...group.map(sample => sample.start));
  const stable = groups.filter(group => group.length >= 2 && support(group) >= syncSampleSeconds);
  const split = stable.some(left => stable.some(right => Math.abs(median(left) - median(right)) > 5 &&
    Math.max(...left.map(sample => sample.start)) < Math.min(...right.map(sample => sample.start))));
  if (split) return { incompatible: true };
  const best = groups.filter(group => group.length >= 2 &&
    support(group) >= Math.max(syncSampleSeconds, span * 0.25) &&
    samples.every(sample => group.every(vote => Math.abs(sample.lag - vote.lag) <= 5)))
    .sort((a, b) => b.length - a.length || support(b) - support(a))[0];
  if (!best) return {};
  // Keep the original 50 ms votes for admission and refine only the accepted median.
  const fine = best.map(v => v.fineLag ?? v.lag).sort((a, b) => a - b);
  const mid = Math.floor(fine.length / 2);
  return { offset: Math.round((fine[mid] + fine[fine.length - 1 - mid]) * 5) / 200 };
}

async function syncPcm(media, track, start, signal, seconds, tempo = 1, retry = false) {
  const remote = /^https?:\/\//i.test(media.url);
  const { stdout } = await exec(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-nostdin',
    ...(hasActiveHls() ? ['-threads', '1', '-filter_threads', '1'] : []),
    ...inputOptions(1000000, 1000000, remote ? (retry ? 22000000 : 14000000) : 8000000),
    ...(remote ? ['-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_delay_max', '2'] : []),
    ...tlsInputOptions(media.url), ...ffHeaders(media.headers),
    '-ss', start.toFixed(3), '-i', media.url, '-map', '0:' + track.index,
    '-t', String(seconds), '-af', 'highpass=f=300,lowpass=f=3000,' +
      (tempo === 1 ? '' : 'aresample=48000,asetrate=' + Math.round(48000 * tempo) + ',') + 'aresample=' + syncPcmRate,
    '-ac', '1', '-ar', String(syncPcmRate), '-f', 's16le', 'pipe:1'],
  { signal, encoding: 'buffer', maxBuffer: Math.max(512 * 1024, seconds * syncPcmRate * 2 + 65536), windowsHide: true });
  return soundEnvelope(stdout);
}

// Cache only compact acoustic features, never media URLs or PCM on disk.
const vocalSamples = new Map();
const vocalSampleFlights = new Map();
const vocalSampleTTL = 10 * 60 * 1000;
const vocalSampleLimit = 256;
const vocalSampleStats = { hits: 0, shared: 0, misses: 0 };
function clearVocalSamples() {
  vocalSamples.clear();
  for (const flight of vocalSampleFlights.values()) flight.controller.abort();
  vocalSampleFlights.clear();
}
async function cachedVocalSample(source, media, track, start, signal, seconds, tempo = 1, retry = false) {
  signal.throwIfAborted();
  const key = JSON.stringify([probeCacheKey(source), track.index, start.toFixed(3), seconds, syncPcmRate, tempo]);
  const cached = vocalSamples.get(key);
  if (cached?.expiry > Date.now()) {
    vocalSampleStats.hits++;
    vocalSamples.delete(key);
    vocalSamples.set(key, cached);
    return cached.value;
  }
  vocalSamples.delete(key);
  let flight = vocalSampleFlights.get(key);
  if (!flight || flight.controller.signal.aborted) {
    vocalSampleStats.misses++;
    const controller = new AbortController();
    flight = { controller, users: 0 };
    vocalSampleFlights.set(key, flight);
    const deadline = AbortSignal.any([controller.signal, AbortSignal.timeout(retry ? 32000 : 20000)]);
    flight.promise = syncPcm(media, track, start, deadline, seconds, tempo, retry).then(value => {
      deadline.throwIfAborted();
      if (value.envelope?.length >= seconds * 20 - 10) {
        vocalSamples.set(key, { value, expiry: Date.now() + vocalSampleTTL });
        while (vocalSamples.size > vocalSampleLimit) vocalSamples.delete(vocalSamples.keys().next().value);
      }
      return value;
    }).catch(error => {
      throw deadline.aborted ? deadline.reason : error;
    }).finally(() => {
      if (vocalSampleFlights.get(key) === flight) vocalSampleFlights.delete(key);
    });
  } else vocalSampleStats.shared++;
  flight.users++;
  let cancel;
  try {
    return await Promise.race([flight.promise, new Promise((_, reject) => {
      cancel = () => reject(signal.reason);
      signal.addEventListener('abort', cancel, { once: true });
      if (signal.aborted) cancel();
    })]);
  } finally {
    if (cancel) signal.removeEventListener('abort', cancel);
    if (--flight.users === 0 && vocalSampleFlights.get(key) === flight) flight.controller.abort();
  }
}

// t = video time, u = matching dub time. Fit t-u = a + b*t independently
// of the proposed FPS ratio. Never extrapolate a free-running fitted slope.
function fitVocalClock(points, duration, tempo, opening) {
  const votes = [...points].sort((x, y) => x.t - y.t);
  const reject = reason => ({ reason });
  const residuals = votes.map(p => p.delay - (1 - tempo) * p.t);
  const spread = values => Math.max(...values) - Math.min(...values);
  for (const series of [residuals, votes.map(p => p.delay)]) {
    for (let i = 2; i <= series.length - 2; i++) {
      if (spread(series.slice(0, i)) <= 0.15 && spread(series.slice(i)) <= 0.15 &&
          Math.abs(series[i] - series[i - 1]) > 0.25) return reject(incompatibleEdition);
    }
  }
  const strong = votes.filter(p => p.correlacao >= 0.55 && p.standardScore >= 3.5 && p.peakMargin >= 0.10);
  if (strong.length < (tempo === 1 ? 3 : 4) || strong.at(-1).t - strong[0].t < duration * 0.5 ||
      (opening && !strong.some(p => p.early))) return reject('insufficient_votes');
  // Close FPS tags can disagree even when the audio clocks already match.
  if (tempo !== 1 && Math.abs(1 - tempo) < 0.002 && !opening && spread(votes.map(p => p.delay)) <= 0.10)
    return fitVocalClock(votes, duration, 1, opening);
  const span = votes.at(-1).t - votes[0].t;
  const center = votes.reduce((sum, p) => sum + p.t, 0) / votes.length;
  const slope = votes.reduce((sum, p) => sum + (p.t - center) * p.delay, 0) /
    votes.reduce((sum, p) => sum + (p.t - center) ** 2, 0);
  if (Math.abs(slope - (1 - tempo)) * span > 0.10 ||
      (tempo !== 1 && Math.abs(slope) * span < 0.35)) return reject('no_consensus');
  residuals.sort((x, y) => x - y);
  const mid = Math.floor(votes.length / 2);
  const offset = Math.round((residuals[mid] + residuals[votes.length - mid - 1]) * 100) / 200;
  if (Math.abs(offset) > syncCachedMaxOffset || residuals.some(x => Math.abs(x - offset) > 0.075))
    return reject('no_consensus');
  return { offset, tempo };
}

function pcmTimeout(error) {
  return error.name === 'TimeoutError' || error.code === 'ETIMEDOUT' || /timed?\s*out|timeout/i.test(error.stderr || '');
}

async function measureVocalClock(pair, original, dub, reference, signal, report, reportWindow, reportMeasurement, readSample) {
  const { video, audio, duration, audioDuration } = pair;
  const tempo = clockRatio(video, audio);
  const seconds = syncSampleSeconds, half = seconds / 2;
  const gap = duration * tempo - audioDuration;
  const opening = Math.abs(gap) >= 2.5 || differentMedia(video, audio);
  // A duration difference only centers the extraction. The actual offset
  // comes from measured local lags, including a window just after the logo.
  const hint = Math.abs(gap) >= 5 && Math.abs(gap) <= syncCachedMaxOffset ? gap : 0;
  const first = Math.max(5, (hint + 5) / tempo);
  const starts = [...(opening ? [first] : []), ...[0.12, 0.32, 0.52, 0.72, 0.9].map(f => f * duration - half)];
  const used = [], votes = [];
  for (const start of starts) {
    signal.throwIfAborted();
    if (start < 0 || start + seconds > duration || used.some(s => Math.abs(s - start) < seconds)) continue;
    used.push(start);
    const pos = Math.max(0, tempo * start - hint);
    try {
      const a = await readSample(video.source, original, reference, start, signal, seconds);
      const b = await readSample(audio.source, dub, audio.track, pos, signal, seconds, tempo);
      signal.throwIfAborted();
      let metrics;
      const lag = sampleAudioOffset(a, b, seconds, syncMaxLag, reportWindow, 0, m => { metrics = m; });
      const t = start + half;
      const delay = lag === null ? null : t - (pos + tempo * (half - lag / 20));
      reportMeasurement({ ...metrics, stage: 'clock', startSec: start, audioStartSec: pos,
        offsetMs: delay === null ? null : Math.round(delay * 1000) });
      if (delay !== null) votes.push({ ...metrics, t, delay, early: start <= first + seconds });
      else if (opening && start === first) starts.splice(1, 0, first + seconds);
    } catch (error) {
      if (signal.aborted) break;
      const motivo = pcmTimeout(error) ? 'pcm_timeout' : 'pcm_' + failureReason(error);
      reportWindow(motivo);
      reportMeasurement({ stage: 'clock', startSec: start, audioStartSec: pos, offsetMs: null, aprovada: false, motivo });
    }
  }
  const result = fitVocalClock(votes, duration, tempo, opening);
  if (result.reason) { report(result.reason); return null; }
  return result;
}

async function measurePairSync(video, audio, reference, duration, type, requestSignal, report, reportWindow = countVocalWindow, reportMeasurement = () => {}, pair) {
  const scoped = ms => AbortSignal.any([AbortSignal.timeout(ms), ...(requestSignal ? [requestSignal] : [])]);
  const resolving = scoped(18000);
  let resolved = false;
  try {
    const [original, dub] = await Promise.all([resolveMedia(video.source, resolving),
      video.source === audio.source ? undefined : resolveMedia(audio.source, resolving)]);
    resolved = true;
    // Only a previously accepted peak can spend the extra 32 seconds.
    // The player cancellation signal always takes precedence over both budgets.
    const signal = scoped(syncAnalysisTimeoutMs + 32000);
    const normal = AbortSignal.any([signal, AbortSignal.timeout(syncAnalysisTimeoutMs)]);
    let strong = false, retried = false;
    const publish = reportMeasurement;
    reportMeasurement = metrics => {
      if (metrics.aprovada && metrics.correlacao >= 0.55 && metrics.standardScore >= 3.5 &&
          metrics.peakMargin >= 0.10) strong = true;
      publish(metrics);
    };
    async function readSample(source, media, track, start, outer, seconds, tempo = 1) {
      try {
        return await cachedVocalSample(source, media, track, start, retried ? outer : normal, seconds, tempo);
      } catch (error) {
        outer.throwIfAborted();
        if (retried || !strong || !pcmTimeout(error) || !/^https?:\/\//i.test(media.url)) throw error;
        retried = true;
        reportWindow('pcm_timeout');
        publish({ stage: 'retry', startSec: start, offsetMs: null, aprovada: false, motivo: 'pcm_timeout' });
        return cachedVocalSample(source, media, track, start, outer, seconds, tempo, true);
      }
    }
    // Ordinary same-speed releases use the original consensus even for different
    // media or opening lengths. Only experimental editions require clock proof.
    if (pair && (pair.requiresProof || clockRatio(video, audio) !== 1)) {
      let reason;
      const clock = await measureVocalClock(pair, original, dub, reference, signal,
        value => { reason = value; }, reportWindow, reportMeasurement, readSample);
      if (clock) return clock;
      if (pair.requiresProof || reason === incompatibleEdition || signal.aborted) {
        report(reason || 'pcm_timeout');
        return null;
      }
      // Close FPS tags alone do not rule out a constant offset.
    }
    const samples = [];
    const unresolved = [];
    let decoded = 0, usable = 0;
    const seconds = syncSampleSeconds;
    const first = type === 'movie' && duration >= 240 + seconds ? 240 : Math.max(0, duration * 0.10 - seconds / 2);
    const last = Math.min(duration - seconds, Math.max(first, duration * 0.80 - seconds / 2));
    if (last - first < seconds) {
      report('insufficient_timeline');
      return null;
    }
    const starts = [first, ...[0.25, 0.50, 0.75].map(f => first + (last - first) * f), last];
    const breakTie = async conflict => {
      const votes = [];
      const start = conflict.divergent.start;
      const targets = [conflict.offset, conflict.divergent.lag];
      const nearby = [start - seconds, start + seconds].filter(pos =>
        pos >= 0 && pos + seconds <= duration &&
        !samples.some(v => Math.abs(v.start - pos) < seconds - 0.001));
      for (const pos of nearby) {
        if (signal.aborted) break;
        try {
          const ref = await readSample(video.source, original, reference, pos, signal, seconds);
          const scores = new Map();
          // Extract centered on each candidate to retain full overlap even
          // for offsets near +/-35s. Compare both on the same reference.
          for (const target of targets) {
            const dubStart = Math.max(0, Math.min(duration - seconds, pos - target / 20));
            const origin = Math.round((dubStart - pos) * 20);
            const b = await readSample(audio.source, dub || original, audio.track, dubStart, signal, seconds);
            signal.throwIfAborted();
            const measured = acousticScores(ref, b, seconds, syncMaxLag, origin, target);
            if (measured.reason || !measured.scores.length) throw new Error('tie_break_insufficient_data');
            for (const score of measured.scores) {
              const previous = scores.get(score.lag);
              if (!previous || score.score > previous.score) scores.set(score.lag, score);
            }
          }
          const lag = judgeAcousticScores([...scores.values()], reportWindow, metrics =>
            reportMeasurement({ stage: 'tie_break', startSec: pos, candidateOffsetsMs: targets.map(v => v * 50), ...metrics }));
          if (lag !== null) votes.push(lag);
        } catch (error) {
          const reason = requestSignal?.aborted ? 'canceled_by_hls_or_reset' :
            signal.aborted ? 'pcm_timeout' : 'tie_break_insufficient_data';
          reportWindow(reason);
          reportMeasurement({ stage: 'tie_break', startSec: pos, candidateOffsetsMs: targets.map(v => v * 50),
            offsetMs: null, correlacao: null, standardScore: null, aprovada: false, motivo: reason });
        }
      }
      if (requestSignal?.aborted) return {};
      return resolveVocalTie(conflict, votes);
    };
    const sampleAt = async start => {
      if (signal.aborted) return;
      try {
        const a = await readSample(video.source, original, reference, start, signal, seconds);
        const b = await readSample(audio.source, dub || original, audio.track, start, signal, seconds);
        signal.throwIfAborted();
        decoded++;
        if (a.envelope && b.envelope) usable++;
        let lag;
        const fineLag = sampleAudioOffset(a, b, seconds, syncMaxLag, reportWindow, 0, (metrics, coarse) => {
          lag = coarse;
          reportMeasurement({ startSec: start, audioStartSec: start, ...metrics });
        });
        if (fineLag !== null) samples.push({ start, lag, fineLag });
        else if (a.envelope && b.envelope) unresolved.push({ start, reference: a });
      } catch (error) {
        const reason = requestSignal?.aborted ? 'canceled_by_hls_or_reset' :
          signal.aborted || pcmTimeout(error) ? 'pcm_timeout' : 'pcm_' + failureReason(error);
        reportWindow(reason);
        reportMeasurement({ startSec: start, audioStartSec: start, offsetMs: null, correlacao: null, standardScore: null, aprovada: false, motivo: reason });
      }
    };
    for (const index of [0, 2, 4, 1, 3]) await sampleAt(starts[index]);
    let consensus = vocalConsensus(samples, first, last);
    let conflict = !consensus.incompatible && consensus.offset === undefined ? isolatedVocalConflict(samples, first, last) : undefined;
    // Equal 35s windows cannot overlap at a 35s lag. Only retry unresolved
    // windows with shifted dub extracts, reusing the reference PCM envelope.
    if (!conflict && !consensus.incompatible && consensus.offset === undefined && !signal.aborted) {
      for (const pending of unresolved.slice(0, 3)) {
        if (signal.aborted) break;
        const votes = [];
        for (const shift of [-20, 20]) {
          if (signal.aborted) break;
          const dubStart = Math.max(0, Math.min(duration - seconds, pending.start + shift));
          const origin = Math.round((dubStart - pending.start) * 20);
          if (Math.abs(origin) < 100) continue;
          try {
            const b = await readSample(audio.source, dub || original, audio.track, dubStart, signal, seconds);
            signal.throwIfAborted();
            sampleAudioOffset(pending.reference, b, seconds, syncMaxLag, reportWindow, origin, (metrics, coarse) => {
              reportMeasurement({ startSec: pending.start, audioStartSec: dubStart, ...metrics });
              if (metrics.aprovada) votes.push(coarse);
            });
          } catch (error) {
            const reason = requestSignal?.aborted ? 'canceled_by_hls_or_reset' :
              signal.aborted ? 'pcm_timeout' : 'pcm_' + failureReason(error);
            reportWindow(reason);
            reportMeasurement({ startSec: pending.start, audioStartSec: dubStart, offsetMs: null, correlacao: null, standardScore: null, aprovada: false, motivo: reason });
          }
        }
        if (votes.length && votes.every(vote => Math.abs(vote - votes[0]) <= 3)) {
          samples.push({ start: pending.start, lag: Math.round(votes.reduce((a, b) => a + b, 0) / votes.length) });
        }
        consensus = vocalConsensus(samples, first, last);
        conflict = !consensus.incompatible && consensus.offset === undefined ? isolatedVocalConflict(samples, first, last) : undefined;
        if (consensus.incompatible || consensus.offset !== undefined || conflict) break;
      }
    }
    if (!conflict && !consensus.incompatible && consensus.offset === undefined && samples.length && !signal.aborted) {
      const alternatives = [0.88, 0.10, 0.55, 0.35, 0.70].map(f => duration * f - seconds / 2)
        .filter(start => start >= 0 && start + seconds <= duration);
      for (let extra = 0; extra < 2 && !signal.aborted; extra++) {
        const distance = start => Math.min(...starts.map(previous => Math.abs(start - previous)));
        alternatives.sort((a, b) => distance(b) - distance(a));
        const start = alternatives.shift();
        if (start === undefined || distance(start) < seconds) break;
        starts.push(start);
        await sampleAt(start);
        consensus = vocalConsensus(samples, first, last);
        conflict = !consensus.incompatible && consensus.offset === undefined ? isolatedVocalConflict(samples, first, last) : undefined;
        if (consensus.incompatible || consensus.offset !== undefined || conflict) break;
      }
    }
    if (conflict && !signal.aborted) {
      try { consensus = await breakTie(conflict); }
      catch (error) {
        consensus = {};
        reportWindow('tie_break_failed');
        reportMeasurement({ stage: 'tie_break', startSec: conflict.divergent.start,
          candidateOffsetsMs: [conflict.offset * 50, conflict.divergent.lag * 50],
          offsetMs: null, correlacao: null, standardScore: null, aprovada: false, motivo: 'tie_break_failed' });
      }
    }
    if (consensus.incompatible) {
      report(incompatibleEdition);
      return null;
    }
    if (consensus.offset !== undefined) return consensus.offset;
    report(signal.aborted ? 'pcm_timeout' :
      decoded < 2 ? 'insufficient_pcm_windows' : usable < 2 ? 'insufficient_acoustic_windows' :
        samples.length < 2 ? 'insufficient_votes' : 'no_consensus');
    return null;
  } catch (error) {
    report(resolved ? (pcmTimeout(error) ? 'pcm_timeout' : 'analysis_failed') : resolving.aborted ? 'resolve_timeout' : 'resolve_failed');
    return null;
  }
}

function vocalContext({ video, audio, duration }) {
  if (video.source === audio.source || !Number.isFinite(duration) || duration < syncSampleSeconds) return null;
  const originals = originalAudioTracks(video, audio).filter(track => !track.disposition?.comment);
  const reference = originals.find(track => audioLanguage(track) !== audioLanguage(audio.track)) || originals[0];
  return reference && { reference, key: vocalPairKey(video, audio, reference.index),
    releaseKey: vocalReleaseKey(video, audio, reference.index) };
}

function vocalPairKey(video, audio, referenceIndex) {
  return createHash('sha256').update(JSON.stringify(['voice-band-300-3000-adaptive-vad-v3', probeCacheKey(video.source), referenceIndex,
    probeCacheKey(audio.source), audio.track.index])).digest('hex');
}

function vocalReleaseKey(video, audio, referenceIndex) {
  const identity = source => {
    if (source.infoHash && Number.isSafeInteger(source.fileIndex) && source.fileIndex >= 0) {
      return ['torrent', source.infoHash, source.fileIndex];
    }
    if (source.videoFilenameKey && source.size > 0 && source.duration > 0 && source.addonManifest) {
      return ['release', source.addonManifest, source.videoFilenameKey, source.size, source.duration,
        externalReleaseMetadata(source).cut];
    }
    return ['url', probeCacheKey(source)];
  };
  const left = identity(video.source), right = identity(audio.source);
  if (left[0] === 'url' && right[0] === 'url') return undefined;
  return createHash('sha256').update(JSON.stringify(['vocal-release-v3', left, referenceIndex,
    video.track.index, right, audio.track.index, audioLanguage(audio.track)])).digest('hex');
}

const pendingVocalWrites = new Set();

function vocalModel(pair, context = vocalContext(pair)) {
  if (!context || pendingVocalWrites.has(context.key) ||
      (context.releaseKey && pendingVocalWrites.has(context.releaseKey)) ||
      syncCache.get(context.key) === incompatibleEdition) return undefined;
  const row = probeCache.get(probeCacheKey(pair.audio.source));
  const value = syncCache.get(context.key) ?? syncCache.get(context.releaseKey) ??
    (row?.expires > Date.now() ? row.vocalOffsets?.[context.key] : undefined);
  if (validClock(value)) return (value.tempo === 1 && !pair.requiresProof) ||
    value.tempo === clockRatio(pair.video, pair.audio) ? value : undefined;
  if (!pair.requiresProof && Number.isFinite(value) && Math.abs(value) <= syncCachedMaxOffset)
    return { offset: value, tempo: 1 };
}

function vocalOffset(pair, context = vocalContext(pair)) {
  return vocalModel(pair, context)?.offset;
}

const vocalRetries = new Map();
const vocalReleaseStats = new Map();
const vocalReleaseStatsLimit = 120;
const vocalTelemetryPath = join(dataDir, 'vocal-telemetry.json');
const vocalTelemetryLimit = 20;
const vocalTelemetry = new Map();
let vocalTelemetryDirty = false, vocalTelemetryWriting;
let vocalTelemetryWriteFailures = 0;
const telemetryNumber = value => typeof value === 'number' && Number.isFinite(value) ? value : null;
const telemetryText = (value, max = 160) => String(value ?? '')
  .replace(/[a-z][a-z0-9+.-]*:\/\/[^\s]+/gi, '[link]')
  .replace(/(?:[?&]|\b)(?:token|api[_-]?key|authorization|password|cookie)\s*[=:]\s*[^\s&]+/gi, '[privado]')
  .replace(/[a-z0-9_=-]{32,}/gi, '[privado]')
  .replace(/[\x00-\x1f\x7f]/g, ' ').slice(0, max);
function telemetryRow(row) {
  return {
    pairId: telemetryText(row.pairId, 16), attemptId: telemetryText(row.attemptId, 96),
    media: telemetryText(row.media, 200), video: telemetryText(row.video), audio: telemetryText(row.audio),
    audioProvider: /^[a-z0-9.-]+$/i.test(row.audioProvider || '') ? row.audioProvider.slice(0, 253) : '',
    audioTrack: telemetryNumber(row.audioTrack), status: telemetryText(row.status, 64),
    updatedAt: telemetryNumber(row.updatedAt), durationMs: telemetryNumber(row.durationMs),
    offsetSeconds: telemetryNumber(row.offsetSeconds),
    windowRejections: Object.fromEntries(Object.entries(row.windowRejections || {}).slice(0, 32)
      .filter(([key, value]) => /^[a-z0-9_]+$/i.test(key) && Number.isSafeInteger(value) && value >= 0)),
    measurements: (Array.isArray(row.measurements) ? row.measurements : []).slice(0, 20).filter(x => x && typeof x === 'object')
      .map(m => ({ stage: m.stage === 'tie_break' ? 'tie_break' : 'normal',
        startSec: telemetryNumber(m.startSec), audioStartSec: telemetryNumber(m.audioStartSec),
        offsetMs: telemetryNumber(m.offsetMs), correlacao: telemetryNumber(m.correlacao),
        standardScore: telemetryNumber(m.standardScore), correlationFloor: telemetryNumber(m.correlationFloor),
        peakMargin: telemetryNumber(m.peakMargin), aprovada: m.aprovada === true,
        motivo: telemetryText(m.motivo, 80),
        ...(Array.isArray(m.candidateOffsetsMs) ? { candidateOffsetsMs: m.candidateOffsetsMs.slice(0, 2).map(telemetryNumber) } : {}) }))
  };
}
try {
  const entries = await readCacheEntries(vocalTelemetryPath, 512 * 1024);
  for (const [id, row] of entries.slice(-vocalTelemetryLimit)) {
    if (typeof row !== 'object' || !row || !/^[a-f0-9]{16}$/.test(row.pairId || '') ||
        !/^[a-f0-9:]+$/i.test(id) || id.length > 96) continue;
    const restored = telemetryRow(row);
    restored.attemptId = id;
    // "running" at startup is a historical checkpoint, not a live worker.
    if (restored.status === 'running') restored.status = 'interrupted_by_restart';
    vocalTelemetry.set(id, restored);
  }
} catch (error) {
  console.warn('[vocal-telemetry] leitura: %s', error?.code || error?.name || 'Error');
}
function scheduleVocalTelemetry() {
  vocalTelemetryDirty = true;
  if (vocalTelemetryWriting) return;
  vocalTelemetryWriting = (async () => {
    while (vocalTelemetryDirty) {
      vocalTelemetryDirty = false;
      try { await writeCacheAtomically(vocalTelemetryPath, [...vocalTelemetry]); }
      catch (error) {
        vocalTelemetryWriteFailures++;
        console.warn('[vocal-telemetry] gravacao: %s', error?.code || error?.name || 'Error');
      }
    }
  })().catch(() => { vocalTelemetryWriteFailures++; }).finally(() => {
    vocalTelemetryWriting = undefined;
    if (vocalTelemetryDirty) scheduleVocalTelemetry();
  });
}
checkpointVocalTelemetry = scheduleVocalTelemetry;
function rememberVocalTelemetry(row) {
  if (!row.attemptId || ['queued', 'queue_full'].includes(row.status)) return;
  vocalTelemetry.delete(row.attemptId);
  vocalTelemetry.set(row.attemptId, telemetryRow(row));
  while (vocalTelemetry.size > vocalTelemetryLimit) vocalTelemetry.delete(vocalTelemetry.keys().next().value);
  scheduleVocalTelemetry();
}
function vocalStatusReleases() {
  const current = [...vocalReleaseStats.values()].reverse();
  const seen = new Set(current.map(row => row.pairId));
  for (const row of [...vocalTelemetry.values()].reverse()) {
    if (!seen.has(row.pairId)) {
      current.push({ ...row, historical: true });
      seen.add(row.pairId);
    }
  }
  return current;
}
function safeVocalRelease(source) {
  return telemetryText(source?.videoFilenameKey || source?.filename || source?.release || source?.label || 'Release indisponivel');
}
function recordVocal(pair, context, status, details = {}) {
  try {
    const previous = vocalReleaseStats.get(context.key);
    const starting = status === 'running' && details.durationMs === null;
    const attemptId = starting ? context.key.slice(0, 16) + ':' + Date.now().toString(16) + ':' + randomBytes(4).toString('hex')
      : previous?.attemptId;
    const row = { ...previous, pairId: context.key.slice(0, 16), attemptId, media: context.identifier || context.type,
      video: safeVocalRelease(pair.video.source), audio: safeVocalRelease(pair.audio.source),
      audioProvider: pair.audio.source.addonHost || '', audioTrack: pair.audio.track.index,
      status, updatedAt: Date.now(), ...details };
    if (starting) delete row.offsetSeconds;
    vocalReleaseStats.delete(context.key);
    vocalReleaseStats.set(context.key, row);
    while (vocalReleaseStats.size > vocalReleaseStatsLimit) vocalReleaseStats.delete(vocalReleaseStats.keys().next().value);
    rememberVocalTelemetry(row);
  } catch (error) {
    console.warn('[vocal-telemetry] registro: %s', error?.code || error?.name || 'Error');
  }
}
const vocalProbeStats = { queued: 0, completed: 0, inconclusive: 0, canceledByHls: 0,
  skippedNoRef: 0, lastStatus: 'idle', rejectionReasons: {}, windowRejections: {} };
function countVocalOutcome(reason) {
  const counts = vocalProbeStats.rejectionReasons;
  counts[reason] = (counts[reason] || 0) + 1;
}
function countVocalWindow(reason) {
  const known = ['insufficient_acoustic_data','correlation_below_threshold','insufficient_weight_or_variance',
    'insufficient_alternative_peaks','ambiguous_peak','standard_score_below_threshold','pcm_timeout','canceled_by_hls_or_reset','tie_break_insufficient_data','tie_break_failed'];
  const status = /^pcm_HTTP (\d{3})$/.exec(reason);
  const key = known.includes(reason) ? reason : status ? 'pcm_http_' + status[1] :
    reason === 'pcm_tempo limite' ? 'pcm_read_timeout' : 'pcm_extraction_failed';
  const counts = vocalProbeStats.windowRejections;
  counts[key] = (counts[key] || 0) + 1;
  return key;
}

// Background ranking rebuilds pair objects, so match by acoustic identity.
function refreshVocalSelection({ identifier, key, releaseKey }) {
  const history = rememberedPairs(identifier);
  const display = displayedPairs.get(identifier);
  if (!display) return;
  const search = activeSearches.get(identifier) || searches.get(identifier);
  const preview = search?.preview ?? [...display.latest];
  const matches = pair => {
    const context = rankingContext(pair);
    return context?.key === key || (releaseKey && context?.releaseKey === releaseKey);
  };
  const pair = preview.find(matches) || history.find(matches);
  if (!pair) return;
  const options = currentOptions(keepConfirmedPairs(history, preview));
  const promoted = cardSyncState(pair) === cardSyncStates.confirmed ? pair : undefined;
  if (promoted && !options.some(option => option.pair === promoted)) options.unshift({ pair: promoted });
  rememberDisplayed(identifier, options, promoted);
}

async function requestVocal(pair, context, signal) {
  const { reference, key, releaseKey, type } = context;
  const { video, audio, duration } = pair;
  const generation = probeCacheGeneration;
  let outcome = 'no_consensus';
  const started = Date.now();
  const windowRejections = {};
  const measurements = [];
  const measured = await measurePairSync(video, audio, reference, duration, type, signal, reason => { outcome = reason; }, reason => {
    const key = countVocalWindow(reason);
    windowRejections[key] = (windowRejections[key] || 0) + 1;
  }, measurement => {
    if (measurements.length < 20) measurements.push(measurement);
    if (!signal.aborted && generation === probeCacheGeneration)
      recordVocal(pair, context, 'running', { measurements: [...measurements], windowRejections: { ...windowRejections } });
  }, pair);
  const model = typeof measured === 'number' ? { v: 2, offset: measured, tempo: 1 } : { v: 2, ...measured };
  const offset = model.offset;
  const details = { durationMs: Date.now() - started, windowRejections, measurements };
  if (signal.aborted || generation !== probeCacheGeneration) return;
  if (!Number.isFinite(offset) || Math.abs(offset) > syncMaxLag / 20) {
    vocalProbeStats.inconclusive++;
    vocalProbeStats.lastStatus = outcome;
    countVocalOutcome(outcome);
    recordVocal(pair, context, outcome, details);
    if (outcome === incompatibleEdition) {
      syncCache.set(key, incompatibleEdition);
      if (syncCache.size > syncCacheLimit) syncCache.delete(syncCache.keys().next().value);
      refreshVocalSelection(context);
      await persistSyncCache();
      return;
    }
    vocalRetries.set(key, Date.now() + 60000);
    if (vocalRetries.size > 2000) vocalRetries.delete(vocalRetries.keys().next().value);
    return;
  }
  vocalRetries.delete(key);
  pendingVocalWrites.add(key);
  if (releaseKey) pendingVocalWrites.add(releaseKey);
  try {
    for (const identity of [key, releaseKey].filter(Boolean)) {
      syncCache.delete(identity);
      syncCache.set(identity, model);
    }
    while (syncCache.size > syncCacheLimit) syncCache.delete(syncCache.keys().next().value);
    const [durable] = await Promise.allSettled([persistSyncCache()]);
    if (generation !== probeCacheGeneration) return;
    if (durable.status === 'fulfilled') {
      const cacheKey = probeCacheKey(audio.source);
      const previous = probeCache.get(cacheKey);
      const row = previous?.expires > Date.now() ? previous : { expires: Date.now() + probeCacheTTL };
      row.vocalOffsets = Object.fromEntries([...Object.entries(row.vocalOffsets || {}).filter(([id]) => id !== key), [key, model]].slice(-16));
      probeCache.delete(cacheKey);
      probeCache.set(cacheKey, row);
      if (probeCache.size > probeCacheLimit) probeCache.delete(probeCache.keys().next().value);
      scheduleProbeCacheWrite();
      vocalProbeStats.completed++;
      vocalProbeStats.lastStatus = 'consensus_saved';
      recordVocal(pair, context, 'consensus_saved', { ...details, offsetSeconds: offset, tempo: model.tempo });
    } else {
      syncCache.delete(key);
      if (releaseKey) syncCache.delete(releaseKey);
      vocalProbeStats.lastStatus = 'cache_write_failed';
      countVocalOutcome('cache_write_failed');
      recordVocal(pair, context, 'cache_write_failed', details);
    }
  } finally {
    pendingVocalWrites.delete(key);
    if (releaseKey) pendingVocalWrites.delete(releaseKey);
    if (generation === probeCacheGeneration && cardSyncState(pair) === cardSyncStates.confirmed)
      refreshVocalSelection(context);
  }
}

const vocalQueues = new Map(); // Per-title queues, insertion order rotates after dispatch.
const vocalTitleLimit = 16;
const pendingVocalCount = () => [...vocalQueues.values()].reduce((sum, queue) => sum + queue.size, 0);
function titleQueue(id, initial = new Map()) {
  let queue = vocalQueues.get(id);
  if (!queue) {
    if (vocalQueues.size >= vocalTitleLimit) {
      const busy = new Set([...runningCardVocals.values()].map(item => item.context.identifier));
      const oldest = [...vocalQueues.keys()].find(name => !busy.has(name));
      vocalQueues.delete(oldest);
    }
    queue = initial;
    vocalQueues.set(id, queue);
  }
  return queue;
}
const runningCardVocals = new Map();
const vocalAttempted = new Map();
let vocalBlockedUntil = 0, secondVocalTimer;
function vocalFileIdentity(source) {
  if (source.infoHash && Number.isSafeInteger(source.fileIndex) && source.fileIndex >= 0)
    return ['torrent', source.infoHash.toLowerCase(), source.fileIndex];
  if (source.videoFilenameKey && source.size > 0 && source.duration > 0)
    return ['release', source.videoFilenameKey, source.size, source.duration, externalReleaseMetadata(source).cut];
  return ['url', probeCacheKey(source)];
}
function vocalQueueIdentity(pair, context) {
  const video = JSON.stringify([vocalFileIdentity(pair.video.source), pair.video.track.index, context.reference.index]);
  const audio = JSON.stringify([vocalFileIdentity(pair.audio.source), pair.audio.track.index, audioLanguage(pair.audio.track)]);
  return { video, queueKey: createHash('sha256').update(JSON.stringify([video, audio])).digest('hex') };
}

function hasActiveHls() {
  const now = Date.now();
  return [...playback.values()].some(job => job.started && !job.cancelled &&
    (now - (job.lastPlaybackGetAt || 0) < segmentIdleMs || hlsReaders.has(job.directory)));
}

function vocalCapacity() {
  const now = Date.now();
  if (now < vocalBlockedUntil) return 0;
  if (!hasActiveHls()) return vocalConcurrency;
  if (activeProbes || probeWaiters.size || vodWorkers || activeJobs >= maxStreams() ||
      freemem() < 512 * 1024 * 1024) return 0;
  for (const job of playback.values()) {
    if (!job.started || job.cancelled || (job.ended && job.completed)) continue;
    if (!job.ready || job.vod || job.ended || !job.copyingVideo || !job.stableSince ||
        now - job.stableSince < 15000 || !job.playedUntil ||
        job.seconds - job.subtitleSource.offset - job.playedUntil < 15) return 0;
  }
  return 1;
}

function prioritizePlayback() {
  vocalBlockedUntil = Date.now() + 15000;
  pauseCardVocal();
}

function checkPlaybackLoad() {
  if (episodeSondage) episodeSondage.controller.abort();
  if (runningCardVocals.size && !vocalCapacity()) pauseCardVocal();
}

function pauseCardVocal(byHls = true) {
  if (byHls) episodeSondage?.controller.abort();
  if (!byHls) {
    clearTimeout(secondVocalTimer);
    secondVocalTimer = undefined;
    vocalQueues.clear();
    vocalAttempted.clear();
    vocalReleaseStats.clear();
    clearVocalSamples();
  }
  for (const [key, { controller, pair, context }] of runningCardVocals) {
    if (controller.signal.aborted) continue;
    if (byHls) {
      const queue = titleQueue(context.identifier);
      if (queue.size < vocalQueueLimit && vocalOffset(pair, context) === undefined && pairAvailable(pair))
        queue.set(key, { pair, context });
      vocalProbeStats.canceledByHls++;
      vocalProbeStats.lastStatus = 'canceled_by_hls';
      recordVocal(pair, context, 'canceled_by_hls');
    }
    controller.abort();
  }
}

async function executeCardVocal(key, pair, context, controller) {
  try {
    await requestVocal(pair, context, controller.signal);
  } catch (error) {
    try {
      console.warn('[sync] worker: %s', error?.code || error?.name || 'Error');
      if (!controller.signal.aborted) {
        vocalProbeStats.inconclusive++;
        vocalProbeStats.lastStatus = 'analysis_failed';
        countVocalOutcome('analysis_failed');
        recordVocal(pair, context, 'analysis_failed');
      }
    } catch (diagnosticError) { handleRuntimeFault('unhandledRejection', diagnosticError); }
  } finally {
    try { controller.abort(); } catch { /* Already released. */ }
    runningCardVocals.delete(key);
    if (vocalQueues.size) setImmediate(runNextCardVocal);
  }
}
function runNextCardVocal() {
  try { pumpCardVocals(); }
  catch (error) {
    console.warn('[sync] fila: %s', error?.code || error?.name || 'Error');
    checkpointVocalTelemetry();
  }
}
function pumpCardVocals() {
  for (const [name, queue] of vocalQueues) if (!queue.size) vocalQueues.delete(name);
  if (!vocalQueues.size && !runningCardVocals.size) return;
  const limit = vocalCapacity();
  if (!limit) {
    if (runningCardVocals.size) pauseCardVocal();
    vocalProbeStats.lastStatus = 'waiting_for_hls';
    return;
  }
  while (runningCardVocals.size < limit) {
    const active = [...runningCardVocals.values()];
    const busy = new Set(active.map(item => item.context.identifier));
    const titles = [...vocalQueues.keys()].sort((a, b) => Number(busy.has(a)) - Number(busy.has(b)));
    let next;
    for (const title of titles) {
      // Leave a brief opportunity for a second viewer before one title fills both slots.
      if (busy.has(title)) {
        const running = active.find(item => item.context.identifier === title);
        const delay = running.startedAt + 750 - Date.now();
        if (delay > 0) {
          secondVocalTimer ??= setTimeout(() => {
            secondVocalTimer = undefined;
            runNextCardVocal();
          }, delay).unref();
          continue;
        }
      }
      const queue = vocalQueues.get(title);
      for (const [key, item] of queue) {
        const { pair, context } = item;
        if (runningCardVocals.has(key) || active.some(job => job.context.videoIdentity === context.videoIdentity ||
            (context.releaseKey && job.context.releaseKey === context.releaseKey))) continue;
        queue.delete(key);
        if (!pairAvailable(pair) || vocalOffset(pair, context) !== undefined ||
            syncCache.get(context.key) === incompatibleEdition) continue;
        next = { key, pair, context };
        break;
      }
      if (!queue.size || next) vocalQueues.delete(title);
      if (next) {
        if (queue.size) vocalQueues.set(title, queue);
        break;
      }
    }
    if (!next) return;
    const { key, pair, context } = next;
    const controller = new AbortController();
    runningCardVocals.set(key, { key, pair, context, controller, startedAt: Date.now() });
    vocalAttempted.delete(key);
    vocalAttempted.set(key, Date.now());
    while (vocalAttempted.size > 512) vocalAttempted.delete(vocalAttempted.keys().next().value);
    vocalProbeStats.lastStatus = 'running';
    recordVocal(pair, context, 'running', { windowRejections: {}, measurements: [], durationMs: null });
    void executeCardVocal(key, pair, context, controller);

  }
}

function enqueueCardVocals(options, type, identifier, refillOnly = false, prefetch = false) {
  if (prefetch && (pendingVocalCount() || runningCardVocals.size)) return;
  const pendingCardVocals = vocalQueues.get(identifier) || new Map();
  const candidates = new Map(), videos = new Set();
  const preview = (activeSearches.get(identifier) || searches.get(identifier))?.preview || [];
  const trials = visiblePairs(preview.filter(pair => pair.requiresProof && finalCardEligible(pair) &&
    cardSyncState(pair) === cardSyncStates.pending), config.profile)
    .slice(0, vocalQueueLimit).map(pair => ({ pair }));
  for (const { pair } of [...options, ...trials]) {
    if (!pairAvailable(pair) || pair.video.source === pair.audio.source || config.audioOffsetSeconds || config.sources?.some(row =>
      row.enabled && row.url === pair.audio.source.addonManifest && row.audioOffsetSec)) continue;
    if (!Number.isFinite(pair.duration) || pair.duration < syncSampleSeconds) continue;
    const context = vocalContext(pair);
    if (!context) {
      if (!refillOnly) {
        vocalProbeStats.skippedNoRef++;
        countVocalOutcome('no_reference');
      }
      continue;
    }
    if (syncCache.get(context.key) === incompatibleEdition || vocalOffset(pair, context) !== undefined) continue;
    const { video, queueKey: fingerprint } = vocalQueueIdentity(pair, context);
    const queueKey = identifier + '/' + fingerprint;
    if (videos.has(video) || candidates.has(queueKey)) continue;
    videos.add(video);
    candidates.set(queueKey, { pair, context: { ...context, type, identifier, queueKey, videoIdentity: video } });
    if (candidates.size >= vocalQueueLimit) break;
  }
  // Refresh replaces obsolete pending combinations, never accumulates history.
  for (const key of pendingCardVocals.keys()) {
    if (!candidates.has(key)) pendingCardVocals.delete(key);
  }
  for (const [key, { pair, context }] of candidates) {
    if (pendingCardVocals.has(key) || runningCardVocals.has(key)) continue;
    const attempted = vocalAttempted.get(key);
    if (attempted !== undefined && (refillOnly || Date.now() - attempted < 60000)) continue;
    if (vocalRetries.get(context.key) > Date.now()) continue;
    const recorded = vocalReleaseStats.get(context.key);
    if (refillOnly && recorded && !['queue_full', 'queued', 'superseded'].includes(recorded.status)) continue;
    const occupied = pendingCardVocals.size + [...runningCardVocals.values()].filter(
      job => job.context.identifier === identifier && !pendingCardVocals.has(job.key)).length;
    if (occupied >= vocalQueueLimit) {
      if (recorded?.status !== 'queue_full') {
        countVocalOutcome('queue_full');
        recordVocal(pair, context, 'queue_full');
      }
      continue;
    }
    pendingCardVocals.set(key, { pair, context });
    vocalProbeStats.queued++;
    vocalProbeStats.lastStatus = 'queued';
    recordVocal(pair, context, 'queued');
  }
  if (!pendingCardVocals.size) vocalQueues.delete(identifier);
  else if (!vocalQueues.has(identifier)) titleQueue(identifier, pendingCardVocals);
  runNextCardVocal();
}

function audioAdjustment(job, pair) {
  const manual = job.sourceOffsets.get(pair.audio.source.addonManifest) || 0;
  if (manual || job.audioOffsetSeconds) return { offset: job.audioOffsetSeconds + manual, tempo: 1 };
  const { offset, tempo } = vocalModel(pair) ?? { offset: 0, tempo: 1 };
  // u = tempo*t - offset. Delay after atempo is expressed in video seconds.
  return { offset: offset / tempo, tempo };
}

function muxAudioOptions(track, adjustment, accurateSeek, lockClock = true, timestampShift = 0, tempo = 1) {
  const filters = [];
  if (tempo !== 1) filters.push('atempo=' + tempo.toFixed(9), 'asetpts=N/SR/TB');
  const trim = Math.max(0, -adjustment);
  const delay = Math.max(0, adjustment);
  if (trim > 0) filters.push('atrim=start=' + trim.toFixed(3), 'asetpts=PTS-STARTPTS');
  if (delay > 0) {
    const milliseconds = Math.round(delay * 1000);
    filters.push('adelay=' + Array(Math.max(2, track.channels || 2)).fill(milliseconds).join('|'));
  }
  if (lockClock) filters.push('asetpts=PTS-STARTPTS', 'aresample=async=1:min_hard_comp=0.100000:first_pts=0');
  if (timestampShift) filters.push('asetpts=PTS+(' + timestampShift.toFixed(3) + ')/TB');
  const compatible = track.codec_name === 'aac' && track.profile === 'LC' &&
    track.channels === 2 && [44100, 48000].includes(Number(track.sample_rate));
  if (!accurateSeek && !filters.length && compatible) return ['-c:a:0', 'copy'];
  return [...(filters.length ? ['-filter:a:0', filters.join(',')] : []),
    '-c:a:0', 'aac', '-b:a:0', '192k', '-ac:a:0', '2', '-ar:a:0', '48000'];
}

function subtitleLanguage(track) {
  const tags = track.tags || {};
  const language = String(tags.language || '').trim().replace(/_/g, '-');
  const title = String(tags.title || '').replace(/_/g, ' ');
  return audioLanguage({ tags: { title, language: /^(?:ptb|pob|por-br|bra)$/i.test(language) ? 'pt-BR' : language } });
}

function forcedSubtitle(track) {
  const title = titleCore(track.tags?.title || '');
  if (/\b(?:(?:nao|non|not|no|sem)\s*(?:forced|forcad[ao]s?|placas?|signs?|songs?)|un\s*forced)\b/.test(title)) return false;
  return Number(track.disposition?.forced) === 1 || /\b(?:forced|forcadas?|placas?|signs?|songs?)\b/.test(title);
}

function preferredSubtitle(track) {
  return forcedSubtitle(track) && subtitleLanguage(track) === 'pt-BR';
}

function subtitleTracks(source, mode) {
  if (mode !== 'all' && mode !== 'pt-BR') return [];
  return source.tracks.filter(track => track.codec_type === 'subtitle' &&
    ['subrip', 'srt', 'ass', 'ssa', 'webvtt', 'vtt', 'mov_text', 'text'].includes(track.codec_name) &&
    (mode === 'all' || subtitleLanguage(track) === 'pt-BR'))
    .sort((a, b) => Number(preferredSubtitle(b)) - Number(preferredSubtitle(a)) ||
      Number(b.disposition?.forced || 0) - Number(a.disposition?.forced || 0));
}

function subtitleRendition(track, index) {
  const selected = index === 0 && preferredSubtitle(track) ? 'YES' : 'NO';
  return '#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",NAME="' + subtitleName(track) + ' [' + track.index +
    ']",LANGUAGE="' + (subtitleLanguage(track) || 'und') + '",DEFAULT=' + selected + ',AUTOSELECT=' + selected +
    ',FORCED=' + (forcedSubtitle(track) ? 'YES' : 'NO') + ',URI="sub-' + track.index + '.m3u8"';
}

function subtitleName(track) {
  return String(track.tags?.title || track.tags?.language || ('Legenda ' + (track.index + 1)))
    .replace(/["\r\n\x00-\x1f]/g, ' ').slice(0, 100);
}

function originalAudioTracks(video, audio) {
  return video.source.tracks.filter(track => track.codec_type === 'audio' &&
    (video.source !== audio.source || track.index !== audio.track.index));
}

function originalAudioOptions(originals) {
  return originals.flatMap((track, i) => {
    const specifier = ':a:' + (i + 1);
    return ['-map', '0:' + track.index, '-c' + specifier, 'aac', '-b' + specifier, '192k',
      '-ac' + specifier, '2', '-ar' + specifier, '48000', '-disposition' + specifier, '0',
      '-metadata:s' + specifier, 'language=' + muxTrackLanguage(track)];
  });
}

function audioRenditions(originals, selected) {
  if (!originals.length) return [];
  const primary = audioLanguage(selected);
  return [{ language: primary, name: audioLanguageName(primary) }, ...originals.map((track, index) => {
    const language = audioLanguage(track);
    const title = track.tags?.title || audioLanguageName(language);
    const name = String(title).replace(/["\x00-\x1f\x7f]/g, ' ').trim().slice(0, 80) || 'Original';
    return { language, name: name + ' (' + (index + 1) + ')' };
  })];
}

async function mux(job, combination, generation) {
  job.stableSince = 0;
  prioritizePlayback();
  const { video, audio, duration } = combination;
  const requestedOffset = job.seconds;
  const directSeek = requestedOffset > 0;
  let offset = requestedOffset;
  const initial = !job.ready;
  const { offset: adjustment, tempo } = audioAdjustment(job, combination);
  const originals = job.audioMode !== 'all' ? [] : originalAudioTracks(video, audio);
  const renditions = audioRenditions(originals, audio.track);
  if (!initial && JSON.stringify(job.renditions) !== JSON.stringify(renditions)) return false;
  let sameInput = video.source === audio.source;
  let muxAdjustment = adjustment;
  let inputs;
  let localAudio;
  let inputStage = 'video';
  try {
    const remoteVideo = await resolveMedia(video.source, job.controller.signal);
    if (directSeek) {
      offset = await remuxStart(remoteVideo, video.track, requestedOffset, job.controller.signal).catch(error => {
        if (job.controller.signal.aborted || mediaHttpStatus(error)) throw error;
      }) ?? requestedOffset;
    }
    if (requestedOffset && adjustment) sameInput = false;
    if (!sameInput) {
      inputStage = 'audio';
      try {
        const audioOffset = offset ? Math.max(0, offset - adjustment) * tempo : 0;
        if (offset) muxAdjustment = Math.max(0, adjustment - offset);
        localAudio = await prepareAudio(job, audio, audioOffset, muxAdjustment, tempo);
      } catch (error) {
        if (!job.controller.signal.aborted && !expireAudioLink(job, audio, error)) {
          (job.failedAudio ??= new Set()).add(probeCacheKey(audio.source));
        }
        throw error;
      }
    }
    inputs = mediaInput(remoteVideo, requestedOffset, directSeek, true);
    if (localAudio) {
      // With stream copy the keyframe pre-roll belongs on the audio input.
      if (localAudio.converted && directSeek && offset !== requestedOffset)
        inputs.push('-itsoffset', (offset - requestedOffset).toFixed(9));
      inputs.push('-protocol_whitelist', 'pipe', '-f', 'matroska', '-i', 'pipe:0');
    }
  } catch (error) {
    const status = mediaHttpStatus(error);
    if (initial && inputStage === 'audio')
      failOpening(job, combination, openingReason(error), status, error.exitCode, 'audio', audio.source);
    if (!job.controller.signal.aborted && inputStage === 'video') {
      recordPlaybackError(status ? 'upstream' : 'ffmpeg', job, status ? 'video_http_open' : 'video_open_or_seek_failed', status,
        { input: sameInput ? 'native' : 'video', provider: video.source.addonHost });
      expireVideoLink(job, video, status);
    }
    console.warn('[play] fonte %d indisponível: %s', generation + 1, failureReason(error));
    return false;
  }
  if (job.cancelled) return false;
  const prefix = 'part-' + (job.generationBase + generation) + '-';
  const list = variant => join(job.directory, 'run-' + generation + (variant === undefined ? '' : '-' + variant) + '.m3u8');
  const splitAudio = renditions.length > 0;
  // The bundled FFmpeg accepts agroup but not name/default/language in var_stream_map.
  // Serve a stable master with explicit rendition metadata across FFmpeg restarts.
  const hlsVariants = splitAudio ? ['-master_pl_name', 'master-' + generation + '.m3u8', '-var_stream_map',
    ['v:0,agroup:aud', ...renditions.map((_, i) => 'a:' + i + ',agroup:aud')].join(' ')] : [];
  const child = spawn(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-xerror', '-nostdin',
    ...inputs,
    '-map', '0:' + video.track.index, '-map', sameInput ? '0:' + audio.track.index : '1:a:0',
    '-c:v', 'copy',
    ...(localAudio?.converted ? ['-c:a:0', 'copy'] :
      muxAudioOptions(audio.track, muxAdjustment, offset > 0, !directSeek || !sameInput, directSeek && !sameInput ? offset - requestedOffset : 0, tempo)),
    '-disposition:a:0', 'default', '-metadata:s:a:0', 'language=' + muxTrackLanguage(audio.track), ...originalAudioOptions(originals),
    '-avoid_negative_ts', 'make_zero', '-max_muxing_queue_size', '1024', '-shortest', '-f', 'hls', '-hls_time', '3',
    '-hls_list_size', '0', '-hls_segment_type', 'mpegts', '-hls_playlist_type', 'event', '-hls_flags', 'temp_file',
    ...hlsVariants, '-hls_segment_filename', join(job.directory, prefix + (splitAudio ? '%v-' : '') + '%06d.ts'),
    list(splitAudio ? '%v' : undefined)],
  { windowsHide: true, stdio: [localAudio ? 'pipe' : 'ignore', 'ignore', 'pipe'] });
  const audioPipe = new AbortController();
  const feedingAudio = localAudio ? pipeline(Readable.from(readGrowingAudio(localAudio, audioPipe.signal)),
    child.stdin, { signal: audioPipe.signal }).catch(error => {
      if (audioPipe.signal.aborted) return;
      if (!['EPIPE', 'ERR_STREAM_PREMATURE_CLOSE'].includes(error.code)) logRuntimeError('ffmpeg: áudio', error);
      if (localAudio.error) child.kill();
    }) : Promise.resolve();
  let failureStatus;
  let stderrTail = '';
  child.stderr.setEncoding('utf8');
  child.stderr.on('error', error => logRuntimeError('ffmpeg: saída de diagnóstico', error));
  child.stderr.on('data', chunk => {
    stderrTail = (stderrTail + chunk).slice(-2048);
    const status = mediaHttpStatus({ stderr: stderrTail });
    if (expiredMediaStatuses.includes(status)) failureStatus ||= status;
  });
  job.child = child;
  let exitCode, spawnError;
  const finished = new Promise(resolve => {
    child.once('error', error => { spawnError = error; logRuntimeError('ffmpeg: mux', error); });
    child.once('close', code => { exitCode = code; resolve(); });
  });
  const variants = Array.from({ length: 1 + renditions.length }, () => ({ imported: 0, pending: [], stamp: '', seconds: 0, published: 0 }));
  let lastProgress = Date.now();
  const startedAt = lastProgress;
  let published = 0;
  let startupTimedOut = false;
  let stalled = false;
  const startupLimit = !offset && videoTier(video) === 2160 ? 10000 : 20000;
  async function readVariant(variant, path) {
    const info = await stat(path).catch(() => null);
    if (!info) return;
    const stamp = info.mtimeMs + ':' + info.size;
    if (stamp === variant.stamp) return;
    const playlist = await readFile(path, 'utf8').catch(() => '');
    if (!playlist) return;
    const entries = [...playlist.matchAll(/#EXTINF:([\d.]+),[^\r\n]*\r?\n(part-\d+-(?:\d+-)?\d+\.ts)/g)];
    for (const [, seconds, file] of entries.slice(variant.imported)) {
      const duration = Number(seconds);
      if (duration <= 0) { variant.imported++; continue; }
      const details = await stat(join(job.directory, file)).catch(() => null);
      if (!details?.isFile() || details.size === 0) break;
      variant.imported++;
      lastProgress = Date.now();
      variant.pending.push({ seconds, duration, file });
    }
    if (variant.imported >= entries.length) variant.stamp = stamp;
  }

  function publishVariant(variant, output, until = Infinity) {
    if (variant.pending.length && variant.seconds < until && !initial && !variant.published) {
      output.segments.push('#EXT-X-DISCONTINUITY');
    }
    while (variant.pending.length && variant.seconds < until) {
      const { seconds, duration, file } = variant.pending.shift();
      output.segments.push('#EXTINF:' + seconds + ',\n' + file);
      job.files.add(file);
      output.target = Math.max(output.target, Math.ceil(duration));
      variant.seconds += duration;
      variant.published++;
    }
  }

  async function importSegments() {
    await Promise.all(variants.map((variant, i) => readVariant(variant, list(splitAudio ? i : undefined))));
    const [primary, ...alternates] = variants;
    const finalSeekSegment = offset > 0 && exitCode === 0 && primary.pending.length === 1 &&
      offset + primary.pending[0].duration >= duration - 2;
    if (primary.pending.length && !primary.published && alternates.some(track => !track.pending.length)) return;
    if (!job.ready) {
      if (primary.pending.length < 2 && !finalSeekSegment) return;
      const preroll = requestedOffset - offset;
      // A long GOP still uses stream copy. Advertise the requested position
      // only once that point is covered by the published segments.
      if (preroll > 2 && primary.pending.reduce((total, entry) => total + entry.duration, 0) <= preroll) return;
      job.subtitleSource = { source: video.source, duration, offset, firstSegment: primary.pending[0].file };
      job.playlistStart = preroll > 2 ? preroll : 0;
      job.readyAt = Date.now();
      job.renditions = renditions;
      job.audioPlaylists = renditions.map(() => ({ segments: [], target: 1 }));
    }
    // A failed recovery with no new segment must not move the playback clock back.
    if (!primary.pending.length && !primary.published) return;
    publishVariant(primary, job);
    for (const [i, alternate] of alternates.entries()) {
      publishVariant(alternate, job.audioPlaylists[i], primary.seconds + (exitCode === 0 ? 0.25 : 0));
    }
    published = primary.published;
    job.seconds = offset + primary.seconds;
    job.copyingVideo = !requestedOffset || directSeek;
    job.stableSince ||= Date.now();
    job.ready = true;
  }
  try {
    while (exitCode === undefined && !job.cancelled && Date.now() - job.touched < sessionIdle) {
      await importSegments();
      const remaining = startupLimit - (Date.now() - startedAt);
      if (!job.ready && remaining <= 0) { startupTimedOut = true; break; }
      if (failureStatus) break;
      if (job.ready) {
        const generated = job.seconds - job.subtitleSource.offset;
        const ahead = generated - (job.playedUntil || 0);
        setMediaPaused(child, ahead >= (pausedMediaProcesses.has(child) ? hlsRefillSeconds : hlsAheadSeconds));
        if (localAudio && !localAudio.ended && localAudio.readers.size === 1) {
          const audioAhead = (localAudio.audioTime || 0) / 1e6 - variants[0].seconds;
          const wasPaused = pausedMediaProcesses.has(localAudio.child);
          setMediaPaused(localAudio.child, pausedMediaProcesses.has(child) ||
            audioAhead >= (wasPaused ? hlsAheadSeconds : 2 * hlsAheadSeconds));
          if (wasPaused && !pausedMediaProcesses.has(localAudio.child)) localAudio.lastProgress = Date.now();
        }
        if (pausedMediaProcesses.has(child)) lastProgress = Date.now();
      }
      stalled = Date.now() - lastProgress > (variants[0].imported ? 45000 : 16000);
      if (stalled) break;
      await pause(job.ready ? 200 : Math.min(200, remaining));
    }
    if (exitCode === undefined && !await stopFfmpeg(child, finished)) {
      job.cancelled = true;
      return false;
    }
    if (initial && !job.ready && !job.cancelled) {
      await importSegments();
      if (!variants[0].pending.length && !job.ready) {
        const error = spawnError || { stderr: stderrTail };
        const status = failureStatus || mediaHttpStatus(error);
        const reason = startupTimedOut ? 'opening_timeout' : stalled ? 'opening_stalled' : openingReason(error);
        failOpening(job, combination, reason, status, exitCode, sameInput ? 'native' : 'video', video.source);
        if (failureStatus) expireVideoLink(job, video, failureStatus);
        return false;
      }
    }
    if (startupTimedOut && !failureStatus && !job.ready) {
      if (!failureStatus && !job.controller.signal.aborted && startupLimit === 10000) {
        quarantine(video.source.url, '4K sem dois segmentos HLS em 10 s');
      }
      return false;
    }
    if (!failureStatus || job.ready) await importSegments();
    if (failureStatus) {
      recordPlaybackError('upstream', job, 'ffmpeg_http_input', failureStatus,
        { input: sameInput ? 'native' : 'video', provider: video.source.addonHost });
      expireVideoLink(job, video, failureStatus);
      // A native URL is both video and audio; do not blacklist that track
      // before re-resolving the same source or refreshing the addon list.
      console.warn('[play] FFmpeg HTTP %s na fonte %d, tentando próxima', failureStatus, generation + 1);
      return false;
    }
    const complete = published > 0 && (!initial || job.ready) &&
      (exitCode === 0 || job.seconds >= duration - 2) && job.seconds >= duration - 3;
    if (!complete && !job.cancelled) {
      recordPlaybackError('ffmpeg', job, stalled ? 'ffmpeg_stalled' : 'ffmpeg_incomplete', null,
        { input: 'unknown', provider: video.source.addonHost });
      const reason = /connection reset|timed out|end of file|I\/O error|broken pipe|invalid data/i.exec(stderrTail)?.[0];
      console.warn('[play] mux %s/%s fonte %d: %s/%s s; saída %s; %s', job.type, job.id, generation + 1,
        job.seconds.toFixed(2), duration.toFixed(2), exitCode,
        stalled ? 'sem segmentos novos no prazo' : reason || 'fim antes da duração esperada');
    }
    return complete;
  } finally {
    if (exitCode === undefined) await stopFfmpeg(child, finished);
    audioPipe.abort();
    await feedingAudio;
    releaseAudio(job, localAudio);
    job.child = null;
  }
}

function selectFallback(pairs) {
  const perVideo = new Map();
  return pairs.filter(pair => {
    const key = videoFingerprint(pair.video);
    const count = perVideo.get(key) || 0;
    perVideo.set(key, count + 1);
    return count < 3;
  }).slice(0, 16);
}

function playbackToken(type, id, option) {
  const selector = option ? '/' + option.tier + '/' + option.videoKey + '/' + audioCardKey(option.pair.audio) : '';
  const payload = Buffer.from(type + '/' + id + selector).toString('base64url');
  const signature = createHmac('sha256', config.token).update(payload).digest('hex');
  return payload + '.' + signature;
}

function playbackIdentity(token) {
  const match = /^([\w-]{1,330})\.([a-f0-9]{64})$/.exec(token);
  if (!match) return null;
  const expected = createHmac('sha256', config.token).update(match[1]).digest();
  if (!timingSafeEqual(expected, Buffer.from(match[2], 'hex'))) return null;
  const identity = /^(movie|series)\/([\w:.-]{1,200})(?:\/(\d{1,5})\/([a-f0-9]{16})(?:\/([a-f0-9]{16}))?)?$/.exec(Buffer.from(match[1], 'base64url').toString());
  return identity && { type: identity[1], id: identity[2],
    tier: identity[3] === undefined ? undefined : Number(identity[3]), videoKey: identity[4], audioKey: identity[5] };
}

function newJob(identity, pairs = []) {
  const sourceOffsets = new Map((config.sources || []).filter(row => row.enabled && row.url &&
    Number.isFinite(row.audioOffsetSec) && Math.abs(row.audioOffsetSec) <= 2).map(row => [row.url, row.audioOffsetSec]));
  return { ...identity, openedAt: Date.now(), clients: new Set(), audioMode: selectedAudioMode(config), forceDirectRemux: config.forceDirectRemux !== false, audioOffsetSeconds: config.audioOffsetSeconds || 0, sourceOffsets, pairs: selectFallback(pairs), segments: [], files: new Set(),
    profile: config.profile, localAudio: new Map(), controller: new AbortController(), seconds: identity.startAt || 0, target: 8, generationBase: randomBytes(5).readUIntBE(0, 5), touched: Date.now() };
}

function configuredTempDir() { return tmpdir(); }

const hlsDiskReserve = 256 * 1024 * 1024;
async function availableHlsSpace(directory) {
  const space = await statfs(directory);
  return Number(space.bavail) * Number(space.bsize);
}

async function requireHlsSpace(directory) {
  if (await availableHlsSpace(directory) < hlsDiskReserve) throw new Error('Espaço temporário insuficiente para HLS.');
}

async function createSessionDirectory() {
  await requireHlsSpace(tmpdir());
  return mkdtemp(join(tmpdir(), 'meustreammux-' + process.pid + '-'));
}

function watchTempSpace(job) {
  let checking = false;
  return setInterval(async () => {
    if (checking || job.controller.signal.aborted) return;
    checking = true;
    try { await requireHlsSpace(job.directory); }
    catch (error) {
      mediaLog('hls', error.message);
      job.diskExhausted = true;
      job.cancelled = true;
      if (job.vod) { job.ready = false; job.ended = true; }
      clearInterval(job.diskMonitor);
      job.controller.abort();
      job.child?.kill();
    } finally { checking = false; }
  }, 1000).unref();
}

const vodSegmentSeconds = 6;
const hlsRetainedSeconds = 480;
const hlsAnnouncedGraceMs = sessionIdle;
const hlsAheadSeconds = 30;
const hlsRefillSeconds = 15;
const vodCachedChunks = Math.ceil(hlsRetainedSeconds / vodSegmentSeconds);
const vodCacheBytes = 192 * 1024 * 1024;
let vodWorkers = 0;

function initVod(job, pair) {
  if (job.startAt || job.forceDirectRemux || !Number.isFinite(pair?.duration) || pair.duration <= job.seconds ||
      pair.duration - job.seconds > 24 * 60 * 60) return false;
  const { video, audio, duration } = pair;
  job.vod = { pair, audioFallbacks: job.pairs.filter(candidate => candidate !== pair && sameVideoFile(pair, candidate)), chunks: new Map(), count: Math.ceil((duration - job.seconds) / vodSegmentSeconds) };
  job.renditions = job.audioMode !== 'all' ? [] : audioRenditions(originalAudioTracks(video, audio), audio.track);
  job.subtitleSource = { source: video.source, duration, offset: job.seconds };
  job.ready = true;
  return true;
}

function hlsDurationTags(res, source) {
  const duration = source?.duration;
  if (!Number.isFinite(duration) || duration <= 0) return [];
  res.setHeader('X-Stream-Duration-Ms', String(Math.round(duration * 1000)));
  return ['#EXT-X-TOTAL-DURATION:' + duration];
}

function vodPlaylist(job, rendition, durationTags) {
  const { duration, offset } = job.subtitleSource;
  const entries = Array.from({ length: job.vod.count }, (_, index) => {
    const span = Math.min(vodSegmentSeconds, duration - offset - index * vodSegmentSeconds);
    return (index ? '#EXT-X-DISCONTINUITY\n' : '') + '#EXTINF:' + span.toFixed(3) +
      ',\nvod-' + rendition + '-' + index + '.ts';
  });
  return ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + vodSegmentSeconds, ...durationTags,
    '#EXT-X-MEDIA-SEQUENCE:0', '#EXT-X-PLAYLIST-TYPE:VOD', ...entries, '#EXT-X-ENDLIST', ''].join('\n');
}

async function generateVodChunk(job, rendition, index, file) {
  await requireHlsSpace(job.directory);
  const dub = rendition === (job.renditions.length ? 1 : 0);
  let failure;
  const signal = AbortSignal.any([job.controller.signal, AbortSignal.timeout(30000)]);
  for (const pair of dub ? [job.vod.pair, ...job.vod.audioFallbacks] : [job.vod.pair]) {
    if (signal.aborted) break;
    if (dub && pair !== job.vod.pair && !playablePair(pair)) continue;
    if (dub && job.failedAudio?.has(probeCacheKey(pair.audio.source))) continue;
    try { return await writeVodChunk(job, rendition, index, file, pair, signal); }
    catch (error) {
      if (dub && (rendition !== 0 || error.audioInputFailure)) expireAudioLink(job, pair.audio, error);
      failure = error;
    }
  }
  throw failure || new Error('Sessao VOD encerrada.');
}

async function writeVodChunk(job, rendition, index, file, pair, signal) {
  const { video, audio } = pair;
  const { duration, offset } = job.subtitleSource;
  const at = offset + index * vodSegmentSeconds;
  const seconds = Math.min(vodSegmentSeconds, duration - at);
  const split = job.renditions.length > 0;
  const withVideo = rendition === 0;
  const withDub = (!split && withVideo) || rendition === 1;
  const audioTrack = withDub ? audio.track : rendition > 1 ? originalAudioTracks(video, audio)[rendition - 2] : null;
  const { offset: adjustment, tempo } = withDub ? (pair === job.vod.pair ? job.vod.audioAdjustment : await audioAdjustment(job, pair)) : { offset: 0, tempo: 1 };
  const audioAt = Math.max(0, at - adjustment) * tempo;
  const videoMedia = withVideo || (!withDub && audioTrack) ? await resolveMedia(video.source, signal) : null;
  const inputs = videoMedia ? mediaInput(videoMedia, at) : [];
  let audioInput = 0;
  if (withDub && (!withVideo || video.source !== audio.source || audioAt !== at)) {
    audioInput = withVideo ? 1 : 0;
    const remote = video.source === audio.source && videoMedia ? videoMedia : await resolveMedia(audio.source, signal)
      .catch(error => { error.audioInputFailure = true; throw error; });
    inputs.push(...mediaInput(remote, audioAt));
  }
  const videoArgs = withVideo ? ['-map', '0:' + video.track.index, '-c:v',
    ['hevc', 'h265', 'av1'].includes(video.track.codec_name) ? 'libx265' : 'libx264',
    '-preset', 'ultrafast', '-crf', '18'] : [];
  const audioArgs = audioTrack ? ['-map', audioInput + ':' + audioTrack.index,
    ...muxAudioOptions(audioTrack, withDub ? Math.max(0, adjustment - at) : 0, true, withDub, 0, tempo),
    '-metadata:s:a:0', 'language=' + muxTrackLanguage(audioTrack)] : [];
  const prefix = file.slice(0, -3);
  const playlist = join(job.directory, prefix + '.m3u8');
  const segment = join(job.directory, file);
  try {
    await exec(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-nostdin', '-y', ...inputs,
      ...videoArgs, ...audioArgs, '-t', seconds.toFixed(3), '-avoid_negative_ts', 'make_zero',
      '-f', 'hls', '-hls_time', String(vodSegmentSeconds + 1), '-hls_list_size', '1',
      '-hls_flags', 'temp_file+delete_segments', '-hls_segment_filename', join(job.directory, prefix + '-%d.ts'), playlist],
    { signal, timeout: 28000, maxBuffer: 256 * 1024, windowsHide: true });
    const completed = join(job.directory, prefix + '-0.ts');
    const { size } = await stat(completed);
    if (!size) throw new Error('Segmento vazio.');
    await rename(completed, segment);
    return size;
  } finally {
    await Promise.allSettled([playlist, playlist + '.tmp', join(job.directory, prefix + '-0.ts'),
      join(job.directory, prefix + '-0.ts.tmp')].map(path => rm(path, { force: true })));
  }
}

async function getVodChunk(job, rendition, index, file) {
  const chunks = job.vod.chunks;
  let entry = chunks.get(file);
  if (entry) {
    if (entry.evicting) { await entry.evicting; return getVodChunk(job, rendition, index, file); }
    chunks.delete(file);
    chunks.set(file, entry);
    entry.readers++;
  } else {
    if (vodWorkers + activeJobs >= maxStreams()) return null;
    const bytes = [...chunks.values()].reduce((sum, item) => sum + (item.bytes || 0), 0);
    if (bytes >= vodCacheBytes || chunks.size >= vodCachedChunks * (job.renditions.length + 1)) {
      const oldest = [...chunks].find(([, item]) => item.ready && !item.readers && !item.evicting);
      if (!oldest) return null;
      const [name, item] = oldest;
      item.evicting = rm(join(job.directory, name), { force: true }).finally(() => {
        item.evicting = undefined;
      });
      await item.evicting;
      chunks.delete(name);
      return getVodChunk(job, rendition, index, file);
    }
    vodWorkers++;
    entry = { readers: 1, ready: false };
    chunks.set(file, entry);
    entry.promise = generateVodChunk(job, rendition, index, file).then(bytes => { entry.bytes = bytes; entry.ready = true; }, error => {
      chunks.delete(file);
      throw error;
    }).finally(() => { vodWorkers--; });
  }
  await entry.promise;
  return entry;
}

function reapRetiredSegments(job, now = Date.now()) {
  for (const [name, expires] of job.retiredSegments || []) {
    if (expires > now || job.segmentReaders?.has(name)) continue;
    job.retiredSegments.delete(name);
    job.files.delete(name);
    if (name !== job.subtitleSource?.firstSegment) {
      const segment = join(job.directory, name);
      rm(segment, { force: true }).catch(() => pendingSegmentCleanup.add(segment));
    }
  }
}
function pruneWatchedSegments(job, file) {
  reapRetiredSegments(job);
  const outputs = [job, ...(job.audioPlaylists || [])];
  let playedUntil;
  let videoSegment = false;
  for (const output of outputs) {
    let time = output.removedSeconds || 0;
    for (const entry of output.segments) {
      if (!entry.startsWith('#EXTINF:')) continue;
      const [label, name] = entry.split('\n');
      time += Number(label.slice(8, -1));
      if (name === file) { playedUntil = time; videoSegment = output === job; break; }
    }
    if (playedUntil !== undefined) break;
  }
  if (playedUntil === undefined) return;
  // Only video requests advance the production window. Audio or playlist polling
  // can continue while the player has stopped consuming video.
  if (videoSegment) job.playedUntil = Math.max(job.playedUntil || 0, playedUntil);
  if (job.eventPlaylist || !job.playedUntil) return;
  const before = job.playedUntil - hlsRetainedSeconds;
  for (const output of outputs) {
    while (output.segments.length > 2) {
      const marker = output.segments[0] === '#EXT-X-DISCONTINUITY';
      const [label, name] = output.segments[Number(marker)].split('\n');
      const end = (output.removedSeconds || 0) + Number(label.slice(8, -1));
      if (end >= before || job.segmentReaders?.has(name)) break;
      output.segments.splice(0, marker ? 2 : 1);
      output.removedSeconds = end;
      output.mediaSequence = (output.mediaSequence || 0) + 1;
      if (marker) output.discontinuitySequence = (output.discontinuitySequence || 0) + 1;
      // Remove from the advertised window, but keep serving the old URI
      // for clients whose previous playlist has not been refreshed yet.
      (job.retiredSegments ??= new Map()).set(name, Date.now() + hlsAnnouncedGraceMs);
    }
  }
}

async function start(job) {
  activeJobs++;
  try {
    const cached = lookupSearch(job.type + '/' + job.id);
    if (!job.pairs.some(playablePair)) {
      const previous = rememberedPairs(job.type + '/' + job.id);
      const current = cached && cached.expiry >= Date.now() ? await cached.result : [];
      job.pairs = playbackPairs(keepConfirmedPairs(previous, current), job);
      if (job.videoKey && !job.pairs.some(pair => videoFingerprint(pair.video) === job.videoKey &&
          (!job.audioKey || audioCardKey(pair.audio) === job.audioKey))) {
        const exact = previous.filter(pair => videoFingerprint(pair.video) === job.videoKey &&
          (!job.audioKey || audioCardKey(pair.audio) === job.audioKey));
        if (exact.length) job.pairs = playbackPairs([...exact, ...current], job);
      }
    }
    if (!job.pairs.some(playablePair)) {
      job.pairs = playbackPairs(await findSources(job.type, job.id, { ...config, language: job.audioMode }, 9000, false), job);
    }
    job.directory = await createSessionDirectory(job);
    job.diskMonitor = watchTempSpace(job);
    const vodPair = job.pairs.find(playablePair);
    if (initVod(job, vodPair)) {
      job.ready = false;
      job.vod.audioAdjustment = await audioAdjustment(job, vodPair);
      job.ready = true;
      return;
    }
    let generation = 0;
    let resumptions = 0;
    let emptyAttempts = 0;
    const active = () => !job.cancelled && Date.now() - job.touched < sessionIdle;
    async function tryPairs(pairs) {
      const pending = [...pairs];
      while (pending.length) {
        const pair = pending.shift();
        if (job.ready && job.pairs.length && Math.abs(pair.duration - job.pairs[0].duration) > 5) continue;
        const audioKey = probeCacheKey(pair.audio.source);
        while (active() && playablePair(pair) && !job.failedAudio?.has(audioKey) && pair.duration - job.seconds >= 0.5) {
          const before = job.seconds;
          if (job.ready) {
            // mux() already checks the actual end. A short unfinished tail still needs recovery.
            if (resumptions >= 30) break;
            await pause(1500);
            if (!active() || !playablePair(pair)) break;
            resumptions++;
          }
          job.completed = await mux(job, pair, generation++);
          if (job.completed) return true;
          if (job.failedAudio?.has(audioKey)) {
            const fallback = pending.findIndex(candidate => sameVideoFile(pair, candidate) &&
              playablePair(candidate) && !job.failedAudio.has(probeCacheKey(candidate.audio.source)));
            if (fallback > 0) pending.unshift(...pending.splice(fallback, 1));
            break;
          }
          const advanced = job.seconds - before;
          emptyAttempts = advanced <= 0 ? emptyAttempts + 1 : 0;
          if (emptyAttempts >= 3) {
            if (job.refreshVideo && !job.refreshedSources) return false;
            job.exhaustedWithoutProgress = true;
            return true;
          }
          const remaining = pair.duration - job.seconds;
          if (advanced > 0 && remaining >= 0.5 && remaining <= 10) continue;
          if (advanced < 15 && (advanced > 0 || before === 0)) break;
        }
      }
      return false;
    }
    if (await tryPairs(job.pairs)) return;
    if ((!job.ready || job.failedAudio?.size || job.refreshVideo) && active()) {
      job.refreshedSources = true;
      emptyAttempts = 0;
      const refreshed = await findSources(job.type, job.id, { ...config, language: job.audioMode }, 9000, false);
      const pairs = playbackPairs(refreshed, job);
      if (!job.pairs.length) job.pairs = pairs;
      await tryPairs(pairs);
    }
  } finally {
    if (!job.vod) {
      clearInterval(job.diskMonitor);
      job.controller.abort();
      for (const capture of job.localAudio.values()) releaseAudio(job, capture);
      job.ended = true;
    }
    job.pairs = [];
    activeJobs--;
  }
}

function json(res, status, value) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(value));
}

function segmentByteRange(header, size) {
  if (!header || !/^bytes=/i.test(header) || header.includes(',')) return null;
  const match = /^bytes=(\d*)-(\d*)$/i.exec(header.trim());
  if (!match || (!match[1] && !match[2]) || !size) return false;
  const from = match[1] === '' ? null : Number(match[1]);
  const to = match[2] === '' ? null : Number(match[2]);
  if (from === null) return to > 0 ? { start: Math.max(0, size - to), end: size - 1 } : false;
  if (from >= size || (to !== null && to < from)) return false;
  return { start: from, end: Math.min(size - 1, to ?? size - 1) };
}

function isLocal(req) {
  return ['127.0.0.1', '::1', '::ffff:127.0.0.1'].includes(req.socket.remoteAddress) &&
    ['localhost:' + port, '127.0.0.1:' + port, '[::1]:' + port].includes(req.headers.host);
}

function isLocalPanel(req) {
  if (allowLanPanel && canAccessConfiguration(req)) return true;
  const plainIP = address => address?.replace(/^::ffff:/, '');
  return isLocal(req) || (req.headers.host === new URL(lanOrigin).host &&
    plainIP(req.socket.remoteAddress) === lan && plainIP(req.socket.localAddress) === lan);
}

function sameOrigin(req) {
  const origin = req.headers.origin;
  const host = req.headers.host;
  if (!origin || !host) return false;
  if (origin === 'http://' + host) return true;
  return allowLanPanel && (origin === 'https://' + host || origin === publicOrigin);
}

function canAccessConfiguration(req) {
  const normalize = address => {
    const value = address?.toLowerCase();
    const mapped = /^::ffff:([a-f0-9]{1,4}):([a-f0-9]{1,4})$/.exec(value || '');
    if (mapped) {
      const high = parseInt(mapped[1], 16), low = parseInt(mapped[2], 16);
      return [high >> 8, high & 255, low >> 8, low & 255].join('.');
    }
    return value?.replace(/^::ffff:/, '');
  };
  const peer = normalize(req.socket.remoteAddress);
  const v4 = isIPv4(peer || '');
  const [first, second] = v4 ? peer.split('.').map(Number) : [];
  const loopback = peer === '::1' || first === 127;
  const privateNetwork = first === 10 || (first === 192 && second === 168) ||
    (first === 172 && second >= 16 && second <= 31);
  if (!loopback && !privateNetwork) return false;
  if (allowLanPanel) return true;

  // Accept the direct listener address so a public DNS name cannot rebind to the panel.
  const host = req.headers.host?.toLowerCase();
  const local = req.socket.localAddress?.toLowerCase();
  if (!host || !local) return false;
  const addresses = [local, normalize(local)].filter(Boolean).map(ip => ip.includes(':') ? '[' + ip + ']' : ip);
  if (loopback) addresses.push('localhost', '127.0.0.1', '[::1]');
  return addresses.some(address => host === address + ':' + port || (port === 80 && host === address));
}

function addonStreamURL(manifest, type, id) {
  const url = new URL(manifestURL(manifest));
  // Replace only the resource suffix; keep the serialized configuration and query.
  const resource = 'stream/' + type + '/' + encodeURIComponent(id) + '.json';
  return new URL(url.origin + url.pathname.slice(0, -'manifest.json'.length) + resource + url.search);
}

function manifestURL(value) {
  const url = sourceURL(value);
  const path = url.pathname.replace(/\/+$/, '');
  url.pathname = path.endsWith('/manifest.json') ? path : path + '/manifest.json';
  return url.href;
}

function readConfiguration(input) {
  if (input.language !== undefined && !['pt-BR', 'pt-PT'].includes(input.language)) throw new Error('Selecione um idioma válido.');
  const next = { ...config, language: input.language ?? config.language };
  if (input.ptBrOnlyMode !== undefined) {
    if (typeof input.ptBrOnlyMode !== 'boolean') throw new Error('Modo PT-BR invalido.');
    next.ptBrOnlyMode = input.ptBrOnlyMode;
    next.audioMode = input.ptBrOnlyMode ? 'pt-BR' : 'all';
  }
  if (input.audioMode !== undefined) {
    if (![...exclusiveAudioModes, 'all'].includes(input.audioMode)) throw new Error('Idioma de audio invalido.');
    next.audioMode = input.audioMode;
    next.ptBrOnlyMode = input.audioMode === 'pt-BR';
  }
  // Android always uses its app-private cache directory.
  delete next.tempDirPath;
  if (input.debridEconomyMode !== undefined) {
    if (typeof input.debridEconomyMode !== 'boolean') throw new Error('Informe uma opção válida de modo econômico.');
    next.debridEconomyMode = input.debridEconomyMode;
  }
  if (input.forceDirectRemux !== undefined) {
    if (typeof input.forceDirectRemux !== 'boolean') throw new Error('Informe uma opção válida de remux.');
    next.forceDirectRemux = input.forceDirectRemux;
  }
  if (input.maxConcurrentStreams !== undefined) {
    if (![1, 2, 4, 6].includes(input.maxConcurrentStreams)) throw new Error('Selecione 1, 2, 4 ou 6 telas simultâneas.');
    next.maxConcurrentStreams = input.maxConcurrentStreams;
  }
  if (input.vodM3u !== undefined) {
    if (typeof input.vodM3u !== 'string' || input.vodM3u.length > 8192) throw new Error('URL M3U inválida.');
    const vod = input.vodM3u.trim();
    next.vodM3u = vod ? sourceURL(vod).href : '';
  }
  if (input.audioOffsetSeconds !== undefined) {
    const offset = input.audioOffsetSeconds;
    if (!Number.isFinite(offset) || Math.abs(offset) > 2) throw new Error('O ajuste de áudio deve estar entre -2 e +2 segundos.');
    next.audioOffsetSeconds = Math.round(offset * 1000) / 1000;
  }
  if (Array.isArray(input.sources)) {
    if (input.sources.length > 16) throw new Error('Use até 16 linhas de fontes.');
    next.sources = input.sources.map(source => {
      if (!source || typeof source.url !== 'string' || typeof source.enabled !== 'boolean') {
        throw new Error('Fonte inválida.');
      }
      const value = source.url.trim();
      const id = String(source.id || '').slice(0, 60);
      const url = value ? manifestURL(value) : '';
      const previous = config.sources?.find(row => row.id === id && row.url === url);
      const offset = source.audioOffsetSec ?? previous?.audioOffsetSec ?? 0;
      if (!Number.isFinite(offset) || Math.abs(offset) > 2) throw new Error('O ajuste de áudio da fonte deve estar entre -2 e +2 segundos.');
      return { id, name: String(source.name || '').trim().slice(0, 100), url, enabled: source.enabled,
        audioOffsetSec: Math.round(offset * 1000) / 1000 };
    });
    const active = next.sources.filter(source => source.enabled && source.url).map(source => source.url);
    next.addons = [...new Set([...config.addons.filter(url => active.includes(url)), ...active])];
    const profile = input.profile;
    if (!profile || !['default', '4k', '1080p'].includes(profile.mode) ||
        (profile.maxGB !== null && (!Number.isFinite(profile.maxGB) || profile.maxGB <= 0))) {
      throw new Error('Perfil ou tamanho máximo inválido.');
    }
    next.profile = profile;
  } else {
    if (!Array.isArray(input.addons) || !input.addons.length || input.addons.length > 12) {
      throw new Error('Informe de 1 a 12 addons.');
    }
    next.addons = [...new Set(input.addons.map(manifestURL))];
    delete next.sources;
  }
  if (next.addons.length > 12) throw new Error('Ative até 12 fontes.');
  return next;
}

function currentOptions(pairs) {
  const mode = selectedAudioMode(config);
  return streamOptions(visiblePairs(pairs.filter(pair =>
    pairAvailable(pair) && audioPriority(pair.audio.track, mode) > 0), config.profile));
}

function visiblePairs(pairs, profile) {
  if (!profile || (profile.mode === 'default' && profile.maxGB === null)) return pairs;
  return pairs.filter(pair => {
    const tier = videoTier(pair.video);
    if ((profile.mode === '4k' && tier !== 2160) || (profile.mode === '1080p' && tier !== 1080)) return false;
    const bytes = pair.video.source.size;
    return profile.maxGB === null || (bytes > 0 && bytes <= profile.maxGB * 1e9);
  });
}

function televisionStream(option, origin, type, id) {
  const { pair, tier } = option;
  const quality = tier === 2160 ? '4K' : tier + 'p';
  const { source, track } = pair.video;
  const label = sourceVideoTags(source);
  const dv = dolbyVisionLabel.test(label) || !!dolbyConfig(track);
  const base = dv && dolbyBase(track);
  const hdr10 = base ? base === 'hdr10' : /\bhdr[\s._-]?10\b/i.test(label) || (track.color_transfer === 'smpte2084' && !dv);
  const sdr = base ? base === 'sdr' : /\bsdr\b/i.test(label) ||
    ['bt709', 'smpte170m', 'bt2020-10', 'bt2020-12'].includes(track.color_transfer);
  const format = tier === 2160 ? (hdr10 ? (dv ? ' DV / HDR10' : ' HDR10') : sdr ? (dv ? ' DV / SDR' : ' SDR') : '') : '';
  const size = sizeLabel(source.displaySize);
  const warning = pair.difference > 2.5 ? ' [~' + Number(pair.difference.toFixed(1)) + 's diff]' : '';
  const title = audioLanguageName(audioLanguage(pair.audio.track)) + ' · ' + quality + ' · ' + (size || 'Tamanho indisponível') + warning;
  const codec = { hevc: 'HEVC', h265: 'HEVC', h264: 'H.264', av1: 'AV1', mpeg2video: 'MPEG-2' };
  const addonNames = { torrentio: 'Torrentio', comet: 'Comet', proxy: 'AIOStreams/Meteor', fenix: 'FenixFlix',
    torz: 'StremThru Torz', jackettio: 'Jackettio', bestcine: 'BestCine' };
  const addonName = media => {
    const host = media.addonHost || new URL(media.url).hostname;
    if (/^brasil-?rd(?:[.-]|$)/i.test(host)) return 'Brasil RD';
    if (/^meteor(?:[.-]|$)/i.test(host)) return 'AIOStreams/Meteor';
    return addonNames[media.addonRole || addonRole(host)] || host;
  };
  const { track: audioTrack, source: audioSource } = pair.audio;
  const language = audioLanguage(audioTrack);
  const nativeAudio = source === audioSource;
  const hasOriginalEnglish = nativeAudio && selectedAudioMode(config) === 'all' &&
    originalAudioTracks(pair.video, pair.audio).some(original => audioLanguage(original) === 'en');
  const state = cardSyncState(pair);
  const vocalConfirmed = state === cardSyncStates.confirmed;
  let audioBadge = '';
  if (state === cardSyncStates.incompatible) {
    audioBadge = '⚠ Cortes/Edição incompatíveis';
  } else if (language === 'pt-BR') {
    if (nativeAudio) audioBadge = '🟢 Áudio PT-BR Nativo' + (hasOriginalEnglish ? ' + Original' : '');
    else audioBadge = vocalConfirmed
      ? '🟢 Sincronia Vocal Confirmada • PT-BR Externo'
      : '🟡 Sincronia Externa PT-BR • Verificar Áudio';
  } else if (!nativeAudio) {
    audioBadge = vocalConfirmed ? '[Sincronia Vocal Confirmada]' : '[⚠ Risco de Delay / Não Verificado]';
  }
  const layout = /^(\d+\.\d+)(?:\(|$)/.exec(audioTrack.channel_layout || '')?.[1];
  const channels = layout || ({ mono: '1.0', stereo: '2.0' })[audioTrack.channel_layout] ||
    (audioTrack.channels ? audioTrack.channels + ' canais' : 'canais indisponíveis');
  const release = source.filename || source.label || 'Release indisponível';
  const releaseLine = release.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();
  return {
    name: 'MeuStreamMux ⚡\n' + quality + format, title,
    description: [title, ...(audioBadge ? [audioBadge] : []), '🎬 ' + (releaseLine || 'Release indisponível'),
      '🔊 Áudio: ' + audioLanguageName(audioLanguage(audioTrack)) + ' (' + channels + ') · Fonte Áudio: ' + addonName(audioSource),
      '📦 Vídeo: ' + (codec[track.codec_name] || track.codec_name || 'Codec indisponível') +
        ' · Fonte Vídeo: ' + addonName(source)].join('\n'),
    url: origin + '/hls/' + playbackToken(type, id, option) + '/index.m3u8',
    behaviorHints: { notWebReady: false }
  };
}

function manifestLinks(token) {
  const path = '/a/' + token + '/manifest.json';
  return { lan: lanOrigin + path, client: publicOrigin + path, local: 'http://127.0.0.1:' + port + path };
}

function measureHlsBytes() {
  if (hlsUsageSample && Date.now() - hlsUsageSample.at < 8000) return hlsUsageSample.value;
  const dirs = new Set([...pendingCleanup, ...[...playback.values()].map(job => job.directory).filter(Boolean)]);
  for (const capture of audioCaptures.values()) if (capture.directory) dirs.add(capture.directory);
  const value = (async () => {
    let bytes = 0;
    for (const directory of dirs) {
      const files = await readdir(directory, { withFileTypes: true }).catch(() => []);
      for (const entry of files) {
        if (!entry.isFile()) continue;
        const info = await stat(join(directory, entry.name)).catch(() => null);
        bytes += info?.size || 0;
      }
    }
    return bytes;
  })();
  hlsUsageSample = { at: Date.now(), value };
  return value;
}

const server = http.createServer(async (req, res) => {
  try {
    const requestURL = new URL(req.url, localOrigin);
    const path = requestURL.pathname;
    if (path === '/ping' && ['GET', 'HEAD'].includes(req.method)) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      return res.end(req.method === 'HEAD' ? undefined : '<!doctype html><html lang="pt-BR"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>MeuStreamMux Online</title><style>body{display:grid;place-items:center;min-height:95vh;margin:0;padding:0 1rem;background:#0b1220;color:#87f0b6;font:600 clamp(1rem,4vw,1.5rem)/1.5 system-ui,sans-serif;text-align:center}main{max-width:36rem}</style><main>MeuStreamMux Online! Sua TV ou celular conectou com sucesso ao servidor na rede Wi-Fi.</main></html>');
    }
    if (path === '/' && ['GET', 'HEAD'].includes(req.method)) {
      res.writeHead(302, { Location: '/configure', 'Cache-Control': 'no-store' });
      return res.end();
    }
    if (path === '/play-latest.m3u8') {
      if (!isLocalPanel(req)) return json(res, 403, { error: 'Abra o link no PC do servidor.' });
      if (!['GET', 'HEAD'].includes(req.method)) return json(res, 405, { error: 'Use GET ou HEAD.' });
      const latest = [...playback.keys()].at(-1);
      res.setHeader('Cache-Control', 'no-store');
      if (!latest) return json(res, 404, { error: 'Ainda não há sessão HLS disponível.' });
      res.writeHead(302, { Location: '/hls/' + latest + '/index.m3u8?event=1' });
      return res.end();
    }
    if (path === '/api/status') {
      if (!canAccessConfiguration(req)) return json(res, 403, {});
      res.setHeader('Cache-Control', 'no-store');
      if (requestURL.searchParams.get('badges') === '1') {
        return json(res, 200, { lastBackgroundPairAt, hlsTempBytes: await measureHlsBytes(),
          profile: config.profile?.mode || 'default', port });
      }
      const light = new URL(req.url, localOrigin).searchParams.get('light') === '1';
      const hlsTempBytes = light ? undefined : await measureHlsBytes();
      const now = Date.now();
      const activeStreams = [...playback.values()].filter(job => job.started && !job.cancelled &&
        (!job.ended || (job.ready && now - (job.lastPlaybackGetAt || 0) < 20000))).length;
      const { rss, heapUsed } = process.memoryUsage();
      return json(res, 200, { activeJobs, activeStreams, hlsTempBytes, maxConcurrentStreams: maxStreams(),
        activeProbes, queuedProbes: probeWaiters.size, sessions: playback.size, searches: searches.size + activeSearches.size,
        activeSearches: activeSearches.size, cachedSearches: searches.size,
        pendingCleanup: pendingCleanup.size, lastBackgroundPairAt, rss, heapUsed,
        playbackTelemetry: [...playbackTelemetry].reverse(), playbackTelemetryWriteFailures,
        vocalProbeStats: { ...vocalProbeStats, pending: pendingVocalCount(), titles: vocalQueues.size, running: runningCardVocals.size > 0,
          active: runningCardVocals.size, concurrency: vocalConcurrency, queueLimit: vocalQueueLimit,
          pcmCache: { ...vocalSampleStats, entries: vocalSamples.size, inFlight: vocalSampleFlights.size },
          releases: vocalStatusReleases(), persistedReleases: [...vocalTelemetry.values()].reverse(),
          telemetryWriteFailures: vocalTelemetryWriteFailures, runtimeFaults: { ...runtimeFaults } } });
    }
    if (path === '/api/test-sources' || path === '/api/test-m3u' || path === '/api/clear-cache') {
      if (!canAccessConfiguration(req)) {
        return json(res, 403, { error: 'Abra a configuração pelo endereço local do servidor.' });
      }
      if (!sameOrigin(req)) {
        return json(res, 403, { error: 'Origem inválida.' });
      }
      if (req.method !== 'POST') return json(res, 405, { error: 'Use POST.' });
      if (!/^application\/json(?:;|$)/i.test(req.headers['content-type'] || '')) {
        return json(res, 415, { error: 'Use application/json.' });
      }
      if (path === '/api/test-m3u') {
        const input = await collect(req, 12 * 1024);
        if (typeof input?.url !== 'string' || input.url.length > 8192) return json(res, 400, { error: 'Informe uma URL M3U válida.' });
        const url = sourceURL(input.url);
        const started = performance.now();
        const response = await fetch(url, { headers: mediaHeaders(), signal: AbortSignal.timeout(4500) }).catch(() => null);
        if (!response?.ok || !response.body) {
          await response?.body?.cancel();
          return json(res, 200, { online: false, latencyMs: Math.round(performance.now() - started),
            reason: response ? 'HTTP ' + response.status : 'Sem resposta em até 4,5 s.' });
        }
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let prefix = '';
        try {
          while (!prefix.includes('\n') && prefix.length < 1024) {
            const { done, value } = await reader.read();
            if (done) break;
            prefix += decoder.decode(value.subarray(0, 1024 - prefix.length), { stream: true });
          }
          const online = /^\s*#EXTM3U(?:[ \t]|\r?\n|$)/.test(prefix);
          return json(res, 200, { online, latencyMs: Math.round(performance.now() - started),
            reason: online ? undefined : 'O conteúdo não começa com #EXTM3U.' });
        } catch {
          return json(res, 200, { online: false, latencyMs: Math.round(performance.now() - started),
            reason: 'Não foi possível ler o início da lista no prazo.' });
        } finally {
          reader.cancel().catch(() => {});
        }
      }
      if (path === '/api/clear-cache') {
        clearSearches();
        negativeMedia.clear();
        providerHealth.clear();
        displayedPairs.clear();
        clearEpisodePrefetches();
        quarantined.clear();
        probeCacheGeneration++;
        probeCache.clear();
        for (const capture of audioCaptures.values()) retireAudio(capture);
        syncCache.clear();
        vocalRetries.clear();
        pauseCardVocal(false);
        await persistSyncCache();
        vodPlaylistCache = undefined;
        await flushProbeCache();
        await sweep(true);
        hlsUsageSample = undefined;
        return json(res, 200, { ok: true });
      }
      const input = await collect(req, 96 * 1024);
      if (!Array.isArray(input.urls) || input.urls.length > 16 ||
          input.urls.some(url => typeof url !== 'string')) {
        return json(res, 400, { error: 'Informe até 16 URLs de fontes.' });
      }
      const tests = new Map();
      for (const url of input.urls) {
        if (tests.has(url)) continue;
        tests.set(url, (async () => {
          try {
            const manifest = manifestURL(url);
            const response = await fetchAddon(manifest, AbortSignal.timeout(4500));
            if (!response.ok || !response.body) {
              await response.body?.cancel();
              return { online: false };
            }
            const data = await collect(Readable.fromWeb(response.body), 256 * 1024);
            const online = typeof data?.id === 'string' && !!data.id && Array.isArray(data.resources);
            let logo = '';
            if (online && typeof data.logo === 'string' && data.logo.trim() && data.logo.length <= 96 * 1024) {
              if (/^data:image\/(png|jpeg|webp|gif|avif|svg\+xml|x-icon|vnd\.microsoft\.icon)[;,]/i.test(data.logo)) {
                logo = data.logo;
              } else {
                try {
                  const image = new URL(data.logo, response.url || manifest);
                  if (['https:', 'http:'].includes(image.protocol) && !image.username && !image.password && image.href.length <= 4096) logo = image.href;
                } catch {}
              }
            }
            return { online, logo };
          } catch {
            return { online: false };
          }
        })());
      }
      const results = await Promise.all(input.urls.map(url => tests.get(url)));
      return json(res, 200, { results });
    }
    const canonical = '/a/' + config.token;
    const alias = '/' + config.token;
    const configurePage = ['/configure', canonical + '/configure', alias + '/configure'].includes(path.replace(/\/$/, ''));
    if (configurePage || path === '/api/config') {
      if (!canAccessConfiguration(req)) return json(res, 403, { error: 'Abra a configuração pelo endereço local do servidor.' });
      if (configurePage && req.method === 'GET') {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
        return res.end(await readFile(join(root, 'configure.html')));
      }
      if (path === '/api/config' && req.method === 'POST') {
        if (!sameOrigin(req) ||
            !/^application\/json(?:;|$)/i.test(req.headers['content-type'] || '')) {
          return json(res, 403, { error: 'Origem inválida.' });
        }
        if (saving) return json(res, 409, { error: 'Aguarde o salvamento anterior.' });
        saving = true;
        try {
          const input = await collect(req, 96 * 1024);
          const next = readConfiguration(input);
          await writeFile(stateFile + '.tmp', JSON.stringify(next, null, 2), { mode: 0o600 });
          await rename(stateFile + '.tmp', stateFile);
          const changed = selectedAudioMode(config) !== selectedAudioMode(next) || config.language !== next.language || config.vodM3u !== next.vodM3u ||
            config.profile?.mode !== next.profile?.mode || config.profile?.maxGB !== next.profile?.maxGB ||
            (config.debridEconomyMode !== false) !== (next.debridEconomyMode !== false) ||
            JSON.stringify(config.addons) !== JSON.stringify(next.addons);
          config = next;
          if (changed) {
            clearSearches();
            displayedPairs.clear();
            clearEpisodePrefetches();
            pauseCardVocal(false);
          }
        } finally { saving = false; }
      } else if (path !== '/api/config' || req.method !== 'GET') {
        return json(res, 405, { error: 'Método indisponível.' });
      }
      return json(res, 200, {
        addons: config.addons, language: config.language, ready: await toolsReady,
        sources: config.sources || null, profile: config.profile || { mode: 'default', maxGB: null },
        version: manifest.version, port, vodM3u: config.vodM3u || '', audioOffsetSeconds: config.audioOffsetSeconds || 0,
        maxConcurrentStreams: maxStreams(), debridEconomyMode: config.debridEconomyMode !== false,
        forceDirectRemux: config.forceDirectRemux !== false,
        audioMode: selectedAudioMode(config), ptBrOnlyMode: selectedAudioMode(config) === 'pt-BR',
        links: manifestLinks(config.token)
      });
    }

    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', '*');
    res.setHeader('Access-Control-Expose-Headers', '*, X-Stream-Duration-Ms');
    if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
    if (!['GET', 'HEAD'].includes(req.method)) return json(res, 405, {});
    if (path === '/logo.svg') {
      const logo = await readFile(join(root, 'logo.svg'));
      res.writeHead(200, { 'Content-Type': 'image/svg+xml', 'Content-Length': logo.length,
        'Cache-Control': 'public, max-age=300', 'X-Content-Type-Options': 'nosniff' });
      return res.end(req.method === 'HEAD' ? undefined : logo);
    }
    const localBase = isLocal(req) || req.headers.host === new URL(lanOrigin).host;
    const addon = path.startsWith(canonical + '/') ? canonical : path.startsWith(alias + '/') ? alias :
      localBase ? '' : null;
    if (path === '/manifest.json' || path === canonical + '/manifest.json' || path === alias + '/manifest.json') {
      const origin = isLocal(req) ? 'http://127.0.0.1:' + port : req.headers.host === new URL(lanOrigin).host ? lanOrigin : publicOrigin;
      return json(res, 200, { ...manifest, logo: origin + '/logo.svg' });
    }
    const stream = addon !== null && path.startsWith(addon + '/') && /^\/stream\/(movie|series)\/([^/]{1,640})\.json$/.exec(path.slice(addon.length));
    if (stream) {
      const requestedAt = Date.now();
      const [, type, encodedID] = stream;
      const id = decodeURIComponent(encodedID);
      if (!/^[\w:.-]{1,200}$/.test(id)) return json(res, 200, { streams: [] });
      const identifier = type + '/' + id;
      const origin = isLocal(req) ? 'http://127.0.0.1:' + port : req.headers.host === new URL(lanOrigin).host ? lanOrigin : publicOrigin;
      if (requestURL.searchParams.get('muxCached') === '1') {
        // Read live confirmation state even after the short-lived search has expired.
        const entry = displayedPairs.get(identifier);
        const latest = entry?.expiry > Date.now() ? entry.latest : undefined;
        const pairs = latest ? pollingSelection([...latest], [...entry.pairs.values()]) : [];
        const generation = probeCacheGeneration;
        if (latest) setImmediate(() => {
          if (generation !== probeCacheGeneration || displayedPairs.get(identifier)?.latest !== latest) return;
          enqueueCardVocals(pairs.map(pair => ({ pair })), type, identifier, true);
        });
        return json(res, 200, { streams: pairs.map(pair => televisionStream({
          pair, tier: videoTier(pair.video), videoKey: videoFingerprint(pair.video)
        }, origin, type, id)) });
      }
      const toolsAvailable = config.addons.length > 0 && await toolsReady;
      if (!toolsAvailable) {
        console.warn('[stream] %s: %s', type, config.addons.length ? 'FFmpeg ou FFprobe indisponível' : 'nenhum addon ativo');
        return json(res, 200, { streams: [] });
      }
      const agent = req.headers['user-agent'] || '';
      const client = /stremio/i.test(agent) ? 'Stremio' : /nuvio/i.test(agent) ? 'Nuvio' : 'não identificado';
      console.log('[stream] %s %s host=%s cliente=%s', req.method, identifier,
        isLocal(req) ? 'loopback' : 'rede', client);
      res.once('finish', () => console.log('[stream] %s HTTP %d em %d ms',
        identifier, res.statusCode, Date.now() - requestedAt));
      res.once('close', () => {
        if (!res.writableFinished) console.log('[stream] %s cliente desconectou em %d ms',
          identifier, Date.now() - requestedAt);
      });
      const warmed = episodePrefetches.get(identifier);
      let search = lookupSearch(identifier);
      if (!search && warmed?.collected && warmed.expiry > Date.now() && warmed.pairs.some(pairAvailable)) {
        search = { expiry: warmed.expiry, preview: warmed.pairs, result: Promise.resolve(warmed.pairs), prefetch: warmed };
        cacheSearch(identifier, search);
      }
      if (!search) {
        if (activeSearches.size >= maxActiveSearches) return json(res, 503, { streams: [] });
        const settings = { ...config, language: selectedAudioMode(config) };
        const previousPairs = rememberedPairs(identifier);
        let preview = previousPairs.filter(pair => pairAvailable(pair) && cardSyncState(pair) === cardSyncStates.confirmed);
        const hdOnly = settings.profile?.mode === '1080p';
        const firstCheck = hdOnly ? 4000 : 5000;
        let released = false, publishPreview;
        const firstPreview = new Promise(resolve => { publishPreview = resolve; });
        const entry = { expiry: Infinity, result: firstPreview, preview, publishedCount: 0 };
        search = entry;
        activeSearches.set(identifier, entry);

        // A timer is necessary even if all remaining providers go silent.
        const timers = [];
        const release = () => {
          if (released) return;
          released = true;
          for (const timer of timers) clearTimeout(timer);
          entry.publishedCount = preview.length;
          publishPreview(preview);
        };
        const controller = new AbortController();
        entry.cancel = () => {
          entry.invalidated = true;
          controller.abort();
          preview = [];
          release();
        };
        const complete = ttl => {
          if (activeSearches.get(identifier) !== entry) return;
          activeSearches.delete(identifier);
          delete entry.cancel;
          entry.expiry = Date.now() + ttl;
          entry.result = Promise.resolve(preview);
          cacheSearch(identifier, entry);
        };
        const checkPreview = (threshold = 0) => {
          if (released) return;
          const elapsed = Math.max(threshold, Date.now() - requestedAt);
          if (elapsed >= streamTimeoutMs) return release();
          if (elapsed < firstCheck || !preview.length) return;
          const options = currentOptions(preview);
          if (!options.length) return;
          if (hdOnly || options.some(option => option.tier === 2160) ||
              options.length >= 3 || elapsed >= 6000) release();
        };
        for (const at of [firstCheck, 6000, streamTimeoutMs]) {
          timers.push(setTimeout(() => checkPreview(at), Math.max(0, requestedAt + at - Date.now())));
        }
        const update = (pairs, final) => {
          if (activeSearches.get(identifier) !== entry) return;
          preview = keepConfirmedPairs(preview, pairs.filter(pairAvailable));
          entry.preview = preview;
          if (!released) {
            if (final) release();
            else checkPreview();
          } else {
            entry.result = Promise.resolve(preview);
            if (preview.length > entry.publishedCount) lastBackgroundPairAt = Date.now();
            entry.publishedCount = preview.length;
            rememberDisplayed(identifier, currentOptions(preview));
          }
          if (final) complete(preview.length ? 60000 : 3000);
        };
        const hasAggregator = settings.addons.some(addonURL =>
          addonRole(new URL(addonURL).hostname) === 'proxy');
        findSources(type, id, settings, hasAggregator ? 120000 : 60000, true,
          pairs => update(pairs, false), { signal: controller.signal,
            responses: warmed?.collected && warmed.expiry > Date.now() && !warmed.used ? warmed.responses : undefined })
          .then(pairs => update(pairs, true))
          .catch(error => {
            logRuntimeError('stream: discovery', error);
            release();
            complete(3000);
          });
        if (warmed) warmed.used = true;
      }
      const found = await search.result;
      if (search.invalidated) return json(res, 200, { muxCachedSupported: true, streams: [] });
      const pairs = keepConfirmedPairs(rememberedPairs(identifier), found);
      const options = currentOptions(pairs);
      if ((activeSearches.get(identifier) || searches.get(identifier)) === search) {
        rememberDisplayed(identifier, options);
        const snapshot = displayedPairs.get(identifier);
        setImmediate(() => {
          if (displayedPairs.get(identifier) === snapshot) enqueueCardVocals(options, type, identifier);
        });
      }
      const response = { muxCachedSupported: true, streams: options.map(option => televisionStream(option, origin, type, id)) };
      if (!response.streams.length) {
        console.log('[stream] %s: %d pares verificados, nenhum elegível para as vagas do perfil', identifier, pairs.length);
      }
      console.log('[stream] %s JSON: %s', identifier, JSON.stringify({ streams: response.streams.map(stream => ({
        ...stream, url: origin + '/hls/[token]/index.m3u8'
      })) }));
      return json(res, 200, response);
    }

    const hls = /^\/hls\/([\w.-]{1,395})(?:\/at\/(\d{1,6}\.\d{3}))?\/(index\.m3u8|media\.m3u8|audio-\d+\.m3u8|sub-\d+\.(?:m3u8|vtt)|vod-\d+-\d+\.ts|part-\d+-(?:\d+-)?\d+\.ts)$/.exec(path);
    const identity = hls && playbackIdentity(hls[1]);
    if (!identity) {
      if (path.startsWith('/hls/')) recordPlaybackError('local_hls', null, 'invalid_hls_route_or_token', 404);
      return json(res, 404, {});
    }
    const [, token, startPath, file] = hls;
    const requestedStart = requestURL.searchParams.get('startSec') ?? requestURL.searchParams.get('start');
    if (file === 'index.m3u8' && !startPath && requestedStart !== null) {
      if (!/^\d{1,6}(?:\.\d{1,3})?$/.test(requestedStart)) return json(res, 400, { error: 'Timestamp inválido.' });
      if (Number(requestedStart) > 0) {
        const eventQuery = requestURL.searchParams.get('event') === '1' ? '?event=1' : '';
        res.writeHead(302, { Location: '/hls/' + token + '/at/' + Number(requestedStart).toFixed(3) + '/index.m3u8' + eventQuery, 'Cache-Control': 'no-store' });
        return res.end();
      }
    }
    identity.startAt = Number(startPath || 0);
    const sessionKey = token + (startPath ? '/at/' + startPath : '');
    let job = playback.get(sessionKey);
    let localFailure;
    res.once('finish', () => {
      if (res.statusCode >= 400) recordPlaybackError('local_hls', job || identity,
        localFailure || 'hls_http_response', res.statusCode,
        { file, sessionPresent: Boolean(job) });
    });
    const hlsMissing = reason => {
      localFailure = reason;
      return json(res, 404, {});
    };
    const clientKey = req.socket.remoteAddress + '\0' + (req.headers['user-agent'] || '');
    const audioPlaylist = /^audio-(\d+)\.m3u8$/.exec(file);
    if (file === 'index.m3u8' || file === 'media.m3u8' || audioPlaylist) {
      if (file !== 'index.m3u8' && !job) return hlsMissing('session_missing_playlist');
      // Deliver the end marker once to an active player; a later GET is a replay.
      if (!job && req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end();
      }
      if (file === 'index.m3u8' && req.method === 'GET' && !job?.clients.has(clientKey)) {
        retireOtherSources(identity, token, clientKey);
        job = playback.get(sessionKey);
      }
      if (!job || (file === 'index.m3u8' && req.method === 'GET' && job.ended && (job.cancelled || !job.ready || (job.endSent && Date.now() - job.touched >= sessionIdle)))) {
        if (req.method === 'GET') prioritizePlayback();
        let seekPairs = [];
        if (req.method === 'GET' && file === 'index.m3u8' && startPath) {
          for (const [key, previous] of [...playback]) {
            if (key === sessionKey || !(key === token || key.startsWith(token + '/at/')) ||
                previous.vod || previous.clients.size !== 1 || !previous.clients.has(clientKey)) continue;
            if (!seekPairs.length) seekPairs = previous.pairs.filter(playablePair);
            if (!previous.ended) {
              previous.cancelled = true;
              previous.controller.abort();
              previous.child?.kill();
              await previous.task;
            }
            // A concurrent request may have replaced this entry while the encoder stopped.
            if (playback.get(key) === previous && previous.clients.size === 1 && previous.ended) {
              playback.delete(key);
              if (previous.directory) {
                clearInterval(previous.diskMonitor);
                clearTimeout(previous.idleTimer);
                pendingCleanup.add(previous.directory);
                requestIdleSweep();
              }
            }
          }
          if (res.destroyed) return;
          const existing = playback.get(sessionKey);
          if (existing && existing !== job) job = existing;
        }
        if (req.method === 'GET' && [...playback.values()].some(previous =>
          previous !== job && previous.clients.size === 1 && previous.clients.has(clientKey) &&
          Date.now() - previous.touched >= sessionIdle)) {
          await sweep(false, clientKey, sessionKey);
          job = playback.get(sessionKey);
        }
        // A second GET may have opened this exact session while we waited for capacity.
        const admitUntil = Date.now() + 4000;
        while ((!job || job.ended) && (activeJobs >= maxStreams() || (!job && playback.size >= 12))) {
          if (!job && playback.size >= 12) {
            for (const [key, old] of playback) {
              if (!old.ended || old.ready || hlsReaders.has(old.directory)) continue;
              playback.delete(key);
              clearInterval(old.diskMonitor);
              clearTimeout(old.idleTimer);
              if (old.directory) { pendingCleanup.add(old.directory); requestIdleSweep(); }
              break;
            }
            if (playback.size < 12 && activeJobs < maxStreams()) break;
          }
          if (Date.now() >= admitUntil) {
            localFailure = activeJobs >= maxStreams() ? 'hls_worker_limit' : 'hls_session_limit';
            res.setHeader('Retry-After', '2');
            return json(res, 503, {});
          }
          await pause(150);
          if (res.destroyed) return;
          job = playback.get(sessionKey);
        }
        if (!job || job.ended) {
          const previous = job;
          job = newJob(identity, seekPairs);
          playback.delete(sessionKey); // Refresh insertion order when an existing token starts a new session.
          playback.set(sessionKey, job);
          clearInterval(previous?.diskMonitor);
          clearTimeout(previous?.idleTimer);
          armSegmentExpiry(job);
          if (previous?.directory) pendingCleanup.add(previous.directory);
        }
      }
      if (req.method === 'GET') job.clients.add(clientKey);
      if (req.method === 'GET' && !job.ended) {
        if (!job.started || Date.now() - job.lastPlaybackGetAt > 15000) prioritizePlayback();
        else checkPlaybackLoad();
        job.lastPlaybackGetAt = Date.now();
      }
      if (req.method === 'HEAD' && !job.started) {
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl' });
        return res.end();
      }
      if (!job.started) {
        if (activeJobs >= maxStreams()) return json(res, 503, { error: 'Limite de reproduções simultâneas atingido.' });
        job.started = true;
        job.task = start(job).catch(error => {
          if (!job.cancelled) logRuntimeError('hls: sessão', error);
          job.ended = true;
        }).finally(() => {
          if (job.cancelled) requestIdleSweep();
        });
      }
      // Preserve the two-segment readiness rule and give an opening GET a bounded grace period.
      const deadline = Date.now() + (file === 'index.m3u8' && req.method === 'GET' ? 29000 : 24000);
      while (!job.ready && !job.ended && !res.destroyed && Date.now() < deadline) await pause(200);
      if (res.destroyed) return;
      if (!job.ready) localFailure = job.ended ? 'hls_open_failed' : 'hls_startup_pending';
      if (!job.ready && !job.ended) res.setHeader('Retry-After', '2');
      if (!job.ready) return json(res, job.ended ? 502 : 503, { error: 'Nenhuma combinação iniciou a reprodução.' });
      if (job.ended && !job.completed && !job.exhaustedWithoutProgress) {
        if (req.method === 'GET') job.endSent = true;
        return json(res, 502, { error: 'A reprodução foi interrompida antes do fim.' });
      }
      // Failed playlists must not extend a dead session on every player retry.
      touchJob(job);
      if (req.method === 'GET' && job.ended) job.lastPlaybackGetAt = job.touched;
      const durationTags = hlsDurationTags(res, job.subtitleSource);
      const subtitles = job.subtitleSource ? subtitleTracks(job.subtitleSource.source, job.audioMode) : [];
      const audioGroup = job.renditions || [];
      if (file === 'index.m3u8' && req.method === 'GET' && !job.vod && !job.ended &&
          !job.eventPlaylist && !job.mediaSequence && requestURL.searchParams.get('event') === '1') {
        const { source, duration, offset } = job.subtitleSource;
        const remaining = duration - offset;
        const expected = remaining * (source.size / duration + (1 + audioGroup.length) * 100000);
        const available = await availableHlsSpace(job.directory).catch(() => 0);
        // EVENT is append-only. Keep the sliding window when the beginning is gone or storage is insufficient.
        if (!job.mediaSequence && (job.audioPlaylists || []).every(output => !output.mediaSequence) &&
            source.size > 0 && expected < (available - hlsDiskReserve) * 0.75) {
          job.eventPlaylist = true;
        }
      }
      if (file === 'index.m3u8' && (audioGroup.length || subtitles.length)) {
        const master = ['#EXTM3U', '#EXT-X-VERSION:3', ...durationTags, ...audioGroup.map(({ language, name }, i) =>
          '#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="aud",NAME="' + name + '",LANGUAGE="' + language +
          '",DEFAULT=' + (i === 0 ? 'YES' : 'NO') + ',AUTOSELECT=YES,URI="audio-' + i + '.m3u8"'),
          ...subtitles.map(subtitleRendition),
          '#EXT-X-STREAM-INF:BANDWIDTH=' + Math.max(1000000, Math.ceil(8 * (job.subtitleSource.source.size || 0) / job.subtitleSource.duration)) +
          (audioGroup.length ? ',AUDIO="aud"' : '') + (subtitles.length ? ',SUBTITLES="subs"' : ''),
          'media.m3u8', ''].join('\n');
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end(req.method === 'HEAD' ? undefined : master);
      }
      if (job.vod) {
        const rendition = audioPlaylist ? Number(audioPlaylist[1]) + 1 : 0;
        if (rendition > job.renditions.length) return json(res, 404, {});
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end(req.method === 'HEAD' ? undefined : vodPlaylist(job, rendition, durationTags));
      }
      const output = audioPlaylist ? job.audioPlaylists?.[Number(audioPlaylist[1])] : job;
      if (!output) return json(res, 404, {});
      const ended = job.ended && (job.completed || job.exhaustedWithoutProgress);
      const startOffset = output.mediaSequence ? 0 : job.playlistStart || 0;
      const playlist = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + output.target, ...durationTags,
        ...(job.eventPlaylist ? ['#EXT-X-PLAYLIST-TYPE:EVENT'] : []),
        ...(!ended || startOffset ? ['#EXT-X-START:TIME-OFFSET=' + startOffset.toFixed(3) + ',PRECISE=YES'] : []),
        '#EXT-X-MEDIA-SEQUENCE:' + (output.mediaSequence || 0),
        '#EXT-X-DISCONTINUITY-SEQUENCE:' + (output.discontinuitySequence || 0), ...output.segments,
        ...(ended ? ['#EXT-X-ENDLIST'] : []), ''].join('\n');
      if (job.ended && req.method === 'GET' && !audioPlaylist) job.endSent = true;
      res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
      return res.end(req.method === 'HEAD' ? undefined : playlist);
    }
    if (!job) return hlsMissing('session_missing_segment');
    const subtitle = /^sub-(\d+)\.(m3u8|vtt)$/.exec(file);
    if (subtitle) {
      const media = job.subtitleSource;
      const track = media && subtitleTracks(media.source, job.audioMode).find(item => item.index === Number(subtitle[1]));
      if (!track) return json(res, 404, {});
      if (req.method === 'GET') {
        job.lastPlaybackGetAt = Date.now();
        checkPlaybackLoad();
      }
      const playlistRequest = subtitle[2] === 'm3u8';
      const duration = Math.max(0.001, media.duration - media.offset);
      let body;
      if (playlistRequest) {
        body = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + Math.ceil(duration),
          ...hlsDurationTags(res, media),
          '#EXT-X-MEDIA-SEQUENCE:0', '#EXT-X-PLAYLIST-TYPE:VOD', '#EXTINF:' + duration.toFixed(3) + ',',
          'sub-' + track.index + '.vtt', '#EXT-X-ENDLIST', ''].join('\n');
      } else if (req.method !== 'HEAD') {
        media.subtitles ??= new Map();
        if (!media.subtitles.has(track.index)) {
          const releaseDirectory = retainHlsDirectory(job.directory);
          const extraction = (async () => {
            const signal = AbortSignal.timeout(65000);
            const source = await resolveMedia(media.source, AbortSignal.any([signal, AbortSignal.timeout(20000)]));
            const { stdout } = await exec(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-nostdin',
              ...mediaInput(source, media.offset, false, true), '-map', '0:' + track.index, '-c:s', 'webvtt', '-f', 'webvtt', 'pipe:1'],
            { signal, timeout: 45000, maxBuffer: 2 * 1024 * 1024, windowsHide: true });
            if (job.vod) return stdout;
            const result = await exec(ffprobe, ['-v', 'error', '-select_streams', 'v:0',
              '-show_entries', 'stream=start_time', '-of', 'json', join(job.directory, media.firstSegment)],
            { timeout: 5000, maxBuffer: 128 * 1024, windowsHide: true });
            const pts = Number(JSON.parse(result.stdout).streams?.[0]?.start_time);
            return Number.isFinite(pts) ? stdout.replace(/^WEBVTT[^\r\n]*\r?\n/, match =>
              match + 'X-TIMESTAMP-MAP=LOCAL:00:00:00.000,MPEGTS:' + Math.round(pts * 90000) + '\n') : stdout;
          })().finally(releaseDirectory).catch(error => { media.subtitles.delete(track.index); throw error; });
          media.subtitles.set(track.index, extraction);
        }
        try { body = await media.subtitles.get(track.index); }
        catch { return json(res, 502, { error: 'Legenda indisponível.' }); }
      }
      touchJob(job);
      res.writeHead(200, { 'Content-Type': playlistRequest ? 'application/vnd.apple.mpegurl' : 'text/vtt; charset=utf-8',
        'Cache-Control': 'no-store' });
      return res.end(req.method === 'HEAD' ? undefined : body);
    }
    const vodSegment = /^vod-(\d+)-(\d+)\.ts$/.exec(file);
    let lease;
    if (vodSegment && job.vod) {
      const rendition = Number(vodSegment[1]);
      const index = Number(vodSegment[2]);
      if (rendition > job.renditions.length || index >= job.vod.count ||
          file !== 'vod-' + rendition + '-' + index + '.ts') return json(res, 404, {});
      job.lastPlaybackGetAt = Date.now();
      prioritizePlayback();
      try { lease = await getVodChunk(job, rendition, index, file); }
      catch (error) {
        console.warn('[hls] segmento VOD indisponivel: %s', error.code || error.name);
        return json(res, 502, {});
      }
      if (!lease) { res.setHeader('Retry-After', '1'); return json(res, 503, {}); }
      if (res.destroyed) { lease.readers--; return; }
      touchJob(job);
      res.once('close', () => { lease.readers--; });
    } else if (!job.files.has(file)) return hlsMissing('segment_not_registered_or_expired');
    const directory = job.directory;
    if (!job.vod) {
      job.segmentReaders ??= new Map();
      job.segmentReaders.set(file, (job.segmentReaders.get(file) || 0) + 1);
      res.once('close', () => {
        const count = job.segmentReaders.get(file) - 1;
        if (count) job.segmentReaders.set(file, count);
        else job.segmentReaders.delete(file);
      });
    }
    if (req.method === 'GET') {
      job.clients.add(clientKey);
      touchJob(job);
      const resumed = job.lastSegmentAt && job.touched - job.lastSegmentAt > 15000;
      job.lastSegmentAt = job.lastPlaybackGetAt = job.touched;
      armSegmentExpiry(job);
      trackEpisodePlayback(job);
      if (!job.vod) pruneWatchedSegments(job, file);
      if (resumed) prioritizePlayback();
      else checkPlaybackLoad();
    }
    res.once('close', retainHlsDirectory(directory));
    const segment = join(directory, file);
    const handle = await open(segment, 'r').catch(error => {
      if (error.code !== 'ENOENT') throw error;
      return null;
    });
    if (!handle) return hlsMissing('segment_missing_on_disk');
    try {
      const { size } = await handle.stat();
      if (res.destroyed) return;
      const range = segmentByteRange(req.headers.range, size);
      const headers = { 'Content-Type': 'video/mp2t', 'Accept-Ranges': 'bytes' };
      if (range === false) {
        res.writeHead(416, { ...headers, 'Content-Range': 'bytes */' + size });
        return res.end();
      }
      if (range) headers['Content-Range'] = 'bytes ' + range.start + '-' + range.end + '/' + size;
      headers['Content-Length'] = range ? range.end - range.start + 1 : size;
      res.writeHead(range ? 206 : 200, headers);
      if (req.method === 'HEAD') return res.end();
      await pipeline(handle.createReadStream(range || undefined), res).catch(error => {
        if (!['ERR_STREAM_PREMATURE_CLOSE', 'ECONNRESET'].includes(error.code)) {
          logRuntimeError('hls: segmento', error);
        }
      });
    } finally {
      await handle.close();
    }
  } catch (error) {
    if (res.destroyed) return;
    if (!res.headersSent) json(res, 400, { error: isLocal(req) ? error.message : 'Solicitação inválida.' });
    else res.destroy();
  }
});

let sweeping;

function requestIdleSweep() {
  const current = sweeping;
  return (current ? current.then(() => sweep()) : sweep())
    .catch(error => console.warn('[hls] %s', error.code || error.name));
}

function nextEpisodeFromCatalog(videos, currentId) {
  const episodes = (Array.isArray(videos) ? videos : []).filter(item =>
    typeof item.id === 'string' && /^[\w:.-]{1,200}$/.test(item.id) &&
    Number.isInteger(item.season) && Number.isInteger(item.episode) &&
    item.season > 0 && item.episode > 0).sort((a, b) => a.season - b.season || a.episode - b.episode);
  const current = episodes.find(item => item.id === currentId);
  if (!current) return undefined;
  return episodes.find(item => (item.season > current.season ||
    item.season === current.season && item.episode > current.episode) &&
    (!item.released || !Number.isFinite(Date.parse(item.released)) ||
      Date.parse(item.released) <= Date.now()))?.id;
}

function clearEpisodePrefetches() {
  episodeCollection?.controller.abort();
  episodeSondage?.controller.abort();
  episodePrefetches.clear();
}

async function collectNextEpisode(job, controller) {
  const settings = { ...config, language: selectedAudioMode(config) };
  const match = /^(.*):\d+:\d+$/.exec(job.id);
  if (!match) return;
  const key = match[1];
  const endpoints = settings.addons.map(addon => {
    const url = new URL(manifestURL(addon));
    url.pathname = url.pathname.replace(/manifest\.json$/, 'meta/series/' + encodeURIComponent(key) + '.json');
    return url;
  });
  if (/^tt\d+$/.test(key)) endpoints.unshift(new URL('https://v3-cinemeta.strem.io/meta/series/' + key + '.json'));
  const lookupDeadline = AbortSignal.any([controller.signal, AbortSignal.timeout(12000)]);
  let id;
  for (const endpoint of endpoints) {
    if (lookupDeadline.aborted) return;
    const signal = AbortSignal.any([lookupDeadline, AbortSignal.timeout(3000)]);
    try {
      const { meta } = await upstream(endpoint, signal);
      id = nextEpisodeFromCatalog(meta?.videos, job.id);
      if (id) break;
    } catch { /* Try the next configured catalog. */ }
  }
  if (!id || controller.signal.aborted) return;
  const identifier = 'series/' + id;
  const existing = episodePrefetches.get(identifier);
  if (existing?.expiry > Date.now()) return;
  for (const [entryId, entry] of episodePrefetches) {
    if (entry.expiry <= Date.now()) episodePrefetches.delete(entryId);
  }
  if (episodePrefetches.size >= 2) episodePrefetches.delete(episodePrefetches.keys().next().value);
  const duration = job.subtitleSource?.duration;
  const lifetime = Math.max(2 * 60 * 60, Number.isFinite(duration) ? duration + 900 : 0);
  const entry = { id, expiry: Date.now() + lifetime * 1000, responses: new Map(), pairs: [], collected: false };
  episodePrefetches.set(identifier, entry);
  try {
    const collected = await findSources('series', id, settings, 120000, false, undefined,
      { collectOnly: true, responses: entry.responses, signal: controller.signal });
    if (episodePrefetches.get(identifier) !== entry || controller.signal.aborted) return;
    entry.pairs = collected.filter(pairAvailable);
    entry.collected = entry.responses.size > 0;
  } finally {
    if (!entry.collected && episodePrefetches.get(identifier) === entry) episodePrefetches.delete(identifier);
  }
}

function trackEpisodePlayback(job) {
  if (job.type !== 'series' || job.nextEpisodeRequested) return;
  const now = Date.now();
  const previous = job.episodePlaybackAt;
  job.episodePlaybackAt = now;
  const elapsed = previous ? now - previous : 0;
  if (elapsed <= sessionIdle) job.episodePlaybackMs = (job.episodePlaybackMs || 0) + elapsed;
  if (job.episodePlaybackMs < 180000 || episodeCollection) return;
  job.nextEpisodeRequested = true;
  const controller = new AbortController();
  episodeCollection = { controller };
  collectNextEpisode(job, controller).catch(error => logRuntimeError('prefetch', error))
    .finally(() => { episodeCollection = undefined; });
}

function probePrefetchedEpisode() {
  if (episodeSondage || hasActiveHls() || activeProbes || runningCardVocals.size) return;
  const entry = [...episodePrefetches.values()].find(item => item.collected && !item.probed &&
    item.expiry > Date.now() && (item.retryAt || 0) <= Date.now());
  if (!entry) return;
  const controller = new AbortController();
  episodeSondage = { controller };
  const settings = { ...config, language: selectedAudioMode(config) };
  const identifier = 'series/' + entry.id;
  findSources('series', entry.id, settings, 60000, false, undefined,
    { idle: true, responses: entry.responses, signal: controller.signal }).then(pairs => {
    if (episodePrefetches.get(identifier) !== entry) return;
    pairs = pairs.filter(pairAvailable);
    if (pairs.length) {
      entry.pairs = pairs;
      const search = searches.get(identifier);
      if (search?.prefetch === entry) {
        search.preview = pairs;
        search.result = Promise.resolve(pairs);
        rememberDisplayed(identifier, currentOptions(keepConfirmedPairs(rememberedPairs(identifier), pairs)));
      }
    }
    if (controller.signal.aborted) return;
    entry.probed = true;
    enqueueCardVocals(streamOptions(visiblePairs(entry.pairs, settings.profile)), 'series', identifier, false, true);
  }).catch(error => logRuntimeError('prefetch', error)).finally(() => {
    entry.retryAt = Date.now() + sessionIdle;
    episodeSondage = undefined;
  });
}

function retainHlsDirectory(directory) {
  hlsReaders.set(directory, (hlsReaders.get(directory) || 0) + 1);
  return () => {
    const remaining = hlsReaders.get(directory) - 1;
    if (remaining) hlsReaders.set(directory, remaining);
    else {
      hlsReaders.delete(directory);
      if (pendingCleanup.has(directory) || [...playback.values()].some(job =>
          job.directory === directory && (job.replaced || Date.now() - (job.lastSegmentAt ?? job.openedAt) >= segmentIdleMs)))
        requestIdleSweep();
    }
  };
}

// Only media segment GETs renew the two-minute lease. Keep playlist
// timestamps separate for the existing playback and prefetch logic.
function armSegmentExpiry(job) {
  clearTimeout(job.idleTimer);
  job.idleTimer = setTimeout(requestIdleSweep, segmentIdleMs).unref();
}

function retireOtherSources(identity, token, clientKey) {
  let changed = false;
  for (const [key, previous] of playback) {
    if (key === token || key.startsWith(token + '/at/') ||
        previous.type !== identity.type || previous.id !== identity.id ||
        !previous.clients.delete(clientKey) || previous.clients.size) continue;
    previous.replaced = true;
    changed = true;
  }
  if (changed) requestIdleSweep();
}

function touchJob(job) {
  job.touched = Date.now();
}

function sweep(manual = false, clientKey, keep) {
  if (sweeping) return manual || clientKey ? sweeping.then(() => sweep(manual, clientKey, keep)) : sweeping;
  sweeping = sweepInactive(manual, clientKey, keep).finally(() => { sweeping = undefined; });
  return sweeping;
}

async function sweepInactive(manual, clientKey, keep) {
    const now = Date.now();
    pruneAudio(now);
    if (pruneProbeCache()) scheduleProbeCacheWrite();
    for (const [url, expires] of quarantined) if (expires <= now) quarantined.delete(url);
    for (const [id, entry] of searches) if (entry.expiry < now) searches.delete(id);
    for (const [key, expiry] of failedOpenings) if (expiry <= now) failedOpenings.delete(key);
    for (const [key, expiry] of negativeMedia) if (expiry <= now) negativeMedia.delete(key);
    for (const [key, state] of providerHealth) {
      if (!state.testing && state.until + 600000 < now) providerHealth.delete(key);
    }
    for (const [id, entry] of episodePrefetches) if (entry.expiry <= now) episodePrefetches.delete(id);
    if (!manual && !clientKey) {
      runNextCardVocal();
      probePrefetchedEpisode();
    }
    for (const [id, job] of playback) {
      reapRetiredSegments(job, now);
      if (clientKey && (id === keep || job.clients.size !== 1 || !job.clients.has(clientKey))) continue;
      const lastSegment = job.lastSegmentAt ?? job.openedAt ?? job.touched;
      if ((!job.diskExhausted && !job.replaced && now - lastSegment < segmentIdleMs) || hlsReaders.has(job.directory)) continue;
      if (job.vod && [...job.vod.chunks.values()].some(chunk => !chunk.ready || chunk.readers)) continue;
      if (job.started && !job.ended && !job.vod) {
        if (manual) continue;
        job.cancelled = true;
        job.controller.abort();
        job.child?.kill();
        if (!clientKey) continue;
        await job.task;
        if (playback.get(id) !== job || hlsReaders.has(job.directory)) continue;
      }
      clearInterval(job.diskMonitor);
      clearTimeout(job.idleTimer);
      playback.delete(id);
      if (job.directory) pendingCleanup.add(job.directory);
    }
    for (const directory of pendingCleanup) {
      if (hlsReaders.has(directory)) continue;
      try {
        await rm(directory, { recursive: true, force: true, maxRetries: 2, retryDelay: 100 });
        pendingCleanup.delete(directory);
        console.log('[hls] pasta temporária removida');
      } catch (error) {
        console.warn('[hls] limpeza reagendada: %s', error.code || error.name);
      }
    }
    for (const segment of pendingSegmentCleanup) {
      try {
        await rm(segment, { force: true });
        pendingSegmentCleanup.delete(segment);
      } catch { /* Retry at the next sweep, including after an open file handle is released. */ }
    }
}

async function recoverOrphans() {
  for (const directory of new Set([tmpdir(), configuredTempDir()].filter(Boolean))) {
    const entries = await readdir(directory, { withFileTypes: true }).catch(() => []);
    for (const entry of entries) {
      const name = /^meustreammux-(\d+)-[a-zA-Z0-9]{6}$/.exec(entry.name);
      if (!entry.isDirectory() || !name) continue;
      try { process.kill(Number(name[1]), 0); }
      catch (error) {
        if (error.code === 'ESRCH') pendingCleanup.add(join(directory, entry.name));
      }
    }
  }
  await sweep();
}
setInterval(() => { sweep().catch(error => console.warn('[hls] %s', error.code || error.name)); }, sweepInterval).unref();
recoverOrphans().catch(error => console.warn('[hls] %s', error.code || error.name));
async function listenWithFallback(listener, first) {
  const last = first === 7000 ? 7010 : first;
  for (let candidate = first; candidate <= last; candidate++) {
    try {
      await new Promise((resolve, reject) => {
        const ready = () => { listener.off('error', failed); resolve(); };
        const failed = error => { listener.off('listening', ready); reject(error); };
        listener.once('error', failed);
        listener.once('listening', ready);
        listener.listen(candidate);
      });
      return listener.address().port;
    } catch (error) {
      if (error.code !== 'EADDRINUSE' || candidate === last) throw error;
    }
  }
}

try {
  port = await listenWithFallback(server, port);
  lanOrigin = 'http://' + lan + ':' + port;
  localOrigin = 'http://localhost:' + port;
  publicOrigin = process.env.STREAMMUX_ORIGIN ? new URL(process.env.STREAMMUX_ORIGIN).origin : lanOrigin;
  console.log('MUX_LISTENING=' + port);
} catch (error) {
  console.error(error.code === 'EADDRINUSE' ? 'Error: portas 7000 a 7010 ocupadas.' : 'Error: ' + error.code);
  process.exit(1);
}
