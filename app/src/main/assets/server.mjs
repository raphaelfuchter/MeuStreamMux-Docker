import http from 'node:http';
import { isIPv4 } from 'node:net';
import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { execFile, spawn as nativeSpawn } from 'node:child_process';
import { inspect, promisify } from 'node:util';
import { readFile, writeFile, rename, mkdtemp, open, readdir, rm, stat, statfs, copyFile } from 'node:fs/promises';
import { createReadStream, existsSync } from 'node:fs';
import { join, resolve, isAbsolute } from 'node:path';
import { tmpdir, networkInterfaces } from 'node:os';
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
const port = Number(process.env.PORT || 7000);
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
const lanOrigin = 'http://' + lan + ':' + port;
const localOrigin = 'http://localhost:' + port;
const publicOrigin = process.env.STREAMMUX_ORIGIN ? new URL(process.env.STREAMMUX_ORIGIN).origin : lanOrigin;
const allowLanPanel = ['1', 'true', 'yes'].includes(String(process.env.STREAMMUX_ALLOW_LAN || '').toLowerCase());
const envMaxJobs = Number.parseInt(process.env.STREAMMUX_MAX_JOBS || '', 10);
const dataDir = process.env.DATA_DIR || root;
const stateFile = join(dataDir, 'config.local.json');
const key = () => randomBytes(24).toString('hex');
let config = { addons: [], language: 'pt-BR', token: key() };
try {
  config = JSON.parse(await readFile(stateFile, 'utf8'));
} catch (error) {
  if (error.code !== 'ENOENT') throw error;
  const fenixUrl = 'https://fenixflix.fenixhub.online/qualities=4k,1080p,720p,sd%7Caudio=dublado,legendado%7Ccatalogs=none/manifest.json';
  const torboxKey = String(process.env.TORBOX_API_KEY || '').trim();
  const initialSources = [{ id: 'fenixflix', name: 'FenixFlix', url: fenixUrl, enabled: true }];
  if (torboxKey) {
    const tbUrl = 'https://torrentio.strem.fun/providers=yts,eztv,rarbg,1337x,thepiratebay,kickasstorrents,torrentgalaxy,magnetdl,horriblesubs,nyaasi,tokyotosho,anidex,rutor,rutracker,comando,bludv,micoleaodublado|torbox=' +
      encodeURIComponent(torboxKey) + '/manifest.json';
    initialSources.unshift({ id: 'torrentio', name: 'Torrentio', url: tbUrl, enabled: true });
  }
  config.sources = initialSources;
  config.addons = initialSources.map(item => item.url);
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
  id: 'local.meustreammux', version: '1.5.0', name: 'MeuStreamMux',
  description: 'Uma opção de reprodução com áudio em português.',
  resources: ['stream'], types: ['movie', 'series'], catalogs: [], idPrefixes: ['tt'],
  behaviorHints: { configurable: true, configurationRequired: false }
};
const streamTimeoutMs = 22000;
const streamCardLimit = 30;
const greenCardReserve = 8;
const vocalQueueLimit = 12;
const vocalConcurrency = 2;
const formatList = 'matroska,webm,mov,mp4,m4a,3gp,3g2,mj2,mpegts,mpeg,avi,flv,hls';
const playback = new Map();
const searches = new Map();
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
function rememberDisplayed(identifier, options) {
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
  displayedPairs.delete(identifier);
  displayedPairs.set(identifier, { expiry: Date.now() + displayedPairTTL,
    pairs: new Map(ranked.slice(0, streamCardLimit * 3)), latest: new Set(options.map(({ pair }) => pair)) });
  while (displayedPairs.size > displayedTitleLimit) displayedPairs.delete(displayedPairs.keys().next().value);
}
const episodePrefetches = new Map();
let episodeCollection, episodeSondage;
const quarantined = new Map();
const quarantineDuration = 12 * 60 * 60 * 1000;
let activeJobs = 0;
let activeProbes = 0;
const probeBatchSize = 4;
const audioProviderTarget = 4;
const early4KTarget = 3;
const strongPortugueseHint = /🇧🇷|\b(?:pt[ ._-]?br|portugu[eê]s|portuguese|dub(?:lad[oa]s?)?|dual(?:[ ._-]?audio)?|brazil|brazuca|comando|bludv|mico[ ._-]?le[aã]o(?:dublado)?)\b/iu;
const probeWaiters = new Set();
const pendingCleanup = new Set();
const pendingSegmentCleanup = new Set();
const hlsReaders = new Map();
let hlsUsageSample;
const maxStreams = () => [2, 4, 6].includes(config.maxConcurrentStreams)
  ? config.maxConcurrentStreams
  : (Number.isFinite(envMaxJobs) && envMaxJobs >= 1 ? envMaxJobs : 4);
const sessionIdle = 120000;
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

function probeCacheKey(stream) {
  return createHash('sha256').update(JSON.stringify([stream.url, Object.entries(stream.headers).sort()])).digest('hex');
}

function retainProbeTracks(tracks) {
  return tracks.filter(track => ['audio', 'video', 'subtitle'].includes(track.codec_type)).map(track => {
    const { index, codec_type, codec_name, profile, width, height, duration, color_transfer, avg_frame_rate,
      r_frame_rate, channels, channel_layout, sample_rate, tags, disposition, side_data_list } = track;
    return { index, codec_type, codec_name, profile, width, height, duration, color_transfer, avg_frame_rate,
      r_frame_rate, channels, channel_layout, sample_rate,
      tags: { language: tags?.language, title: tags?.title?.slice(0, 256), DURATION: tags?.DURATION, duration: tags?.duration },
      disposition: { attached_pic: disposition?.attached_pic, comment: disposition?.comment, default: disposition?.default },
      side_data_list: side_data_list?.map(item => ({ side_data_type: item.side_data_type })) };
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

async function upstream(url, signal) {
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
    if (!response.ok || !response.body) throw new Error('HTTP ' + response.status);
    return await collect(Readable.fromWeb(response.body), 2 * 1024 * 1024);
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
  if (/^(?:por|pt|pt-br|portugues|portuguese|dublado|nacional)$/.test(tag)) return 'pt-BR';
  if (/^(?:spa|es(?:-\w+)?|lat|latino|espanol|spanish|castellano)$/.test(tag)) return 'es-419';
  if (/^(?:eng|en(?:-\w+)?|english|original)$/.test(tag)) return 'en';
  if (/^[a-z]{2,3}(?:-[a-z0-9]{2,8})*$/.test(tag) && !/^(?:und|mis|mul|zxx)$/.test(tag)) {
    return ({ fra: 'fr', fre: 'fr', deu: 'de', ger: 'de', jpn: 'ja', ita: 'it' })[tag] || tag;
  }
  if (/\b(?:es[ ._-]?lat|es[ ._-]?419|espanol|spanish|castellano|latino|latam)\b/.test(title)) return 'es-419';
  if (/\b(?:pt[ ._-]?br|portugues|portuguese|brasil|brazil|dublad[oa]|nacional)\b/.test(title)) return 'pt-BR';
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

const brazilianAddon = /\b(?:king[\s._-]*cine|fast[\s._-]*cine|kydra(?:[\s._-]*web)?)\b/i;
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
  let url = sourceURL(source.url);
  const timeout = AbortSignal.timeout(resolveTimeoutMs ?? (url.pathname.includes('/resolve/') ? 18000 : 8000));
  const requestSignal = signal ? AbortSignal.any([signal, timeout]) : timeout;
  let headers = mediaHeaders(source.headers);
  for (let hop = 0; hop <= 5; hop++) {
    const request = { method: 'GET', headers, redirect: 'manual', signal: requestSignal };
    // Give the addon's own resolver a plain GET. The redirected media can
    // still use Range, with the normal cross-origin header filtering.
    const addonResolver = hop === 0 && source.nativeProbePriority && url.hostname === source.addonHost;
    const ranged = !addonResolver && !rangeBypassHosts.has(url.hostname) && !/\.(?:m3u8|mpd)$/i.test(url.pathname);
    let response = await fetch(url, ranged ? { ...request, headers: { ...headers, range: 'bytes=0-1' } } : request);
    if (ranged && [400, 403, 416, 502].includes(response.status)) {
      const remember = response.status !== 400;
      await response.body?.cancel();
      response = await fetch(url, request);
      if (remember && (response.ok || (response.headers.has('location') &&
          [301, 302, 303, 307, 308].includes(response.status)))) {
        if (rangeBypassHosts.size >= 256) rangeBypassHosts.delete(rangeBypassHosts.values().next().value);
        rangeBypassHosts.add(url.hostname);
      }
    }
    const location = response.headers.get('location');
    await response.body?.cancel();
    if (location && [301, 302, 303, 307, 308].includes(response.status)) {
      const next = sourceURL(new URL(location, url));
      if (source.audioReserve && debridOrDownload(next)) throw new Error('Reserva de áudio redirecionou para Debrid ou download');
      if (next.origin !== url.origin) {
        headers = Object.fromEntries(Object.entries(headers).filter(([name]) =>
          /^(referer|user-agent|origin|accept|accept-language|sec-fetch-.+)$/i.test(name)));
      }
      url = next;
      continue;
    }
    if (!response.ok) throw new Error('HTTP ' + response.status);
    return { ...source, url: url.href, headers, httpSize: responseSize(response, url) };
  }
  throw new Error('Limite de redirecionamentos');
}

async function probe(stream, signal) {
  signal.throwIfAborted();
  const cached = cachedProbe(stream);
  if (cached) return cached;
  while (activeProbes >= probeBatchSize) {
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
function expireVideoLink(job, video, status) {
  if (!expiredMediaStatuses.includes(status)) return;
  job.refreshVideo = true;
  if (probeCache.delete(probeCacheKey(video.source))) scheduleProbeCacheWrite();
  searches.delete(job.type + '/' + job.id);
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
  if (probeCache.delete(key)) scheduleProbeCacheWrite();
  searches.delete(job.type + '/' + job.id);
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
  if (error.message === 'Limite de redirecionamentos') return error.message;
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

function cachedProbe(stream, key = probeCacheKey(stream)) {
  const cached = probeCache.get(key);
  if (cached?.expires > Date.now() && Number.isFinite(cached.duration) && cached.duration > 0 && Array.isArray(cached.tracks)) {
    const { duration, probedSize, httpSize, isPlaylist, tracks } = cached;
    const size = canonicalVideoSize(stream, probedSize, httpSize, isPlaylist);
    return { ...stream, duration, size, displaySize: size, tracks: inferBrazilianAudio(stream, tracks) };
  }
}

async function inspectMedia(stream, signal) {
  signal?.throwIfAborted();
  const key = probeCacheKey(stream);
  const cached = cachedProbe(stream, key);
  if (cached) return cached;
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
    const size = canonicalVideoSize(stream, probedSize, media.httpSize, isPlaylist);
    const duration = Number(data.format?.duration);
    const tracks = retainProbeTracks(data.streams || []);
    if (generation === probeCacheGeneration && duration > 0 && Number.isFinite(duration) && tracks.length) {
      const previous = probeCache.get(key);
      probeCache.delete(key);
      probeCache.set(key, { expires: Date.now() + probeCacheTTL, duration,
        probedSize, httpSize: media.httpSize, isPlaylist, tracks,
        vocalOffsets: previous?.expires > Date.now() ? previous.vocalOffsets : undefined });
      if (probeCache.size > probeCacheLimit) probeCache.delete(probeCache.keys().next().value);
      scheduleProbeCacheWrite();
    }
    return { ...stream, duration, size, displaySize: size, tracks: inferBrazilianAudio(stream, tracks) };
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
const portugueseHint = /🇧🇷|\b(?:pt[ ._-]?br|dub(?:lad[oa]s?)?|dual|portugu[eê]s|portuguese|multi(?:[ ._-]?audio)?|brazil|brazuca|comando|bludv|mico[ ._-]?le[aã]o(?:dublado)?)\b/iu;

function resolutionHint(label) {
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

function advertised4KAvc(label, tier) {
  return tier === 2160 && /\b(?:avc1?|[hx][\s._-]*264)\b/i.test(label);
}

const dolbyVisionLabel = /\b(?:dv|dovi|dolby[\s._-]*vision)\b/i;
const hdrLabel = /\bhdr(?:[\s._-]?10(?:\+|plus)?)?\b/i;

function advertised4KDolbyVisionOnly(label, tier) {
  return tier === 2160 && dolbyVisionLabel.test(label) && !hdrLabel.test(label);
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
  const pack = /\b(?:0*(\d{1,2})\s*(?:[ao]\s*)?temporada|temporada\s+0*(\d{1,2}))\b/.exec(text);
  return pack ? { index: pack.index, season: Number(pack[1] || pack[2]), number: null } : null;
}

function seriesIdentity(source) {
  const explicit = typeof source.filename === 'string' ? source.filename.split(/[\\/]/).at(-1) : '';
  const title = String(source.seriesTitle || source.title || '').split(/[\r\n]/).find(line => line.trim()) || '';
  const titleText = titleCore(title);
  const filename = explicit ? titleCore(explicit.replace(/\.(?:mkv|mp4|m4v|mov|avi|webm|ts|m3u8)$/i, ''))
    : (source.url && normalizedVideoFilename(source, true)) || titleText;
  if (!filename) return null;
  const episode = episodeIdentity(filename);
  const titleEpisode = episodeIdentity(titleText);
  const numbering = episode?.number != null ? episode : titleEpisode || episode;
  const label = (episode ? filename.slice(0, episode.index) : filename.split(/\b(?:2160p|1080p|720p|480p|web dl|bluray|hevc|h264|x264)\b/)[0]).trim();
  const year = /\b(?:19\d{2}|20(?:0\d|1\d|2\d|3\d))\b/.exec(filename.split(/\b(?:2160p|1080p|720p|480p|web dl|bluray|hevc|h264|x264)\b/)[0])?.[0];
  const name = titleCore(label.replace(/\b(?:19\d{2}|20(?:0\d|1\d|2\d|3\d))\b/g, ''));
  const sequel = /(?:^|\s)(?:0(\d)|(?:adventure|season|part|series|temporada)\s+(\d{1,2}))$/.exec(name);
  return { name, year, sequel: sequel ? Number(sequel[1] || sequel[2]) : null,
    season: numbering?.season ?? null, number: numbering?.number ?? null,
    conflictingEpisode: episodeConflict(episode, titleEpisode) };
}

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

function compatibleTitles(video, audio, catalogTitles, requestedEpisode) {
  const a = seriesIdentity(video.source), b = seriesIdentity(audio.source);
  const sourceMarkers = (source, identity) => {
    const title = String(source.seriesTitle || '').split(/[\r\n]/).find(line => line.trim());
    const names = [identity?.name, title].filter(Boolean);
    return new Set((names.length ? names : [source.filename || source.release || source.label]).flatMap(name => [...sequelMarkers(name)]));
  };
  const left = sourceMarkers(video.source, a), right = sourceMarkers(audio.source, b);
  if (catalogTitles.length) {
    const catalog = new Set(catalogTitles.flatMap(title => [...sequelMarkers(title)]));
    if ([...left, ...right].some(marker => !catalog.has(marker))) return false;
  } else if (left.size !== right.size || [...left].some(marker => !right.has(marker))) return false;
  if (a?.conflictingEpisode || b?.conflictingEpisode || episodeConflict(a, requestedEpisode) ||
      episodeConflict(b, requestedEpisode) || episodeConflict(a, b)) return false;
  if (video.source === audio.source) return true;
  if (!a || !b) return true;
  if (a.year && b.year && a.year !== b.year) return false;
  if (a.sequel !== null && b.sequel !== null && a.sequel !== b.sequel) return false;
  const numbered = a.sequel !== null ? a : b.sequel !== null ? b : null;
  if (numbered?.name && catalogTitles.some(title => (' ' + titleCore(title) + ' ').includes(' ' + numbered.name + ' '))) return true;
  if ((a.sequel !== null || b.sequel !== null) && a.name && b.name && a.name !== b.name &&
      (a.name.startsWith(b.name + ' ') || b.name.startsWith(a.name + ' '))) return false;
  return true;
}

function externalReleaseMetadata(source) {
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
    regional: /\b(?:dual lat(?:am|ino)?|lat|ita|rus|hindi|cze|thepiratebay|the pirate bay)\b/.test(label),
    clean: /\b(?:web dl|bluray|blu ray|remux|hdr ?10|dv|dovi|dolby vision)\b/.test(label)
  };
}

function editionMetadata(source) {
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
}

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

function rank(sources, language, type, officialTitle, id) {
  const aliases = officialTitle.map(titleCore);
  const episode = type === 'series' && /:(\d+):(\d+)$/.exec(id || '');
  const requestedEpisode = episode ? { season: Number(episode[1]), number: Number(episode[2]) } : null;
  const editions = new Map(sources.map(source => [source, editionMetadata(source)]));
  const videos = sources.filter(source => source.cachedDebridVideo ?? !source.audioReserve).flatMap(source => source.tracks.filter(track =>
    track.codec_type === 'video' && !track.disposition?.attached_pic &&
    [1080, 2160].includes(resolution(track)) && supportedVideoCodec(track) && !advertised4KDolbyVisionOnly(source.release || source.label, resolution(track))
  ).map(track => ({ source, track })));
  const audios = sources.flatMap(source => {
    const sourceFps = sourceFrameRate(source);
    return source.tracks.filter(track => track.codec_type === 'audio')
      .map(track => ({ source, track, sourceFps, priority: audioPriority(track, language) }))
      .filter(audio => audio.priority);
  });
  const duration = ({ track, source }) => {
    const seconds = Number(track.duration);
    if (Number.isFinite(seconds) && seconds > 0) return seconds;
    const tag = track.tags?.DURATION || track.tags?.duration;
    const match = /^(\d+):(\d{2}):(\d{2}(?:\.\d+)?)$/.exec(tag || '');
    if (match) return Number(match[1]) * 3600 + Number(match[2]) * 60 + Number(match[3]);
    return source.duration;
  };
  const groups = videos.map(video => {
    const videoDuration = duration(video);
    const compatible = audios.flatMap(audio => {
      const native = video.source === audio.source;
      const videoEdition = editions.get(video.source), audioEdition = editions.get(audio.source);
      if (!native && (videoEdition.regional || audioEdition.regional || videoEdition.cut !== audioEdition.cut)) return [];
      const audioDuration = duration(audio);
      // Tracks in a single container already share timestamps. The duration
      // tolerance protects cross-release pairing, not native audio selection.
      const difference = native ? 0 : Math.abs(audioDuration - videoDuration);
      if (!(videoDuration > 0) || (!native &&
          !(audioDuration > 0 && difference <= 25 && compatibleFrameRates(video, audio)))) return [];
      if (!compatibleTitles(video, audio, officialTitle, requestedEpisode)) return [];
      const syncConfidence = native || difference <= 1.5 ? 2 : difference <= 3.5 ? 1 : difference <= 8 ? 0 : -1;
      const pair = { video, audio, duration: videoDuration, difference, syncConfidence, native,
        cleanRelease: Number(videoEdition.clean) + Number(audioEdition.clean),
        edition: editionAffinity(videoEdition, audioEdition, aliases) };
      pair.syncVerified = !native && Number.isFinite(vocalOffset(pair));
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

function videoFingerprint(video) {
  return createHash('sha256').update(JSON.stringify([video.source.url, video.source.headers, video.track.index]))
    .digest('hex').slice(0, 16);
}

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

function pairAvailable(pair) {
  return !isQuarantined(pair.video.source.url) && !isQuarantined(pair.audio.source.url);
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
  const distinct = [];
  for (const pair of pairs) {
    if (pairAvailable(pair) && [2160, 1080].includes(videoTier(pair.video)) &&
        !distinct.some(previous => sameVideoFile(previous, pair, allowSizeMatch))) distinct.push(pair);
  }
  return distinct;
}

const cardSyncStates = { incompatible: 0, pending: 1, confirmed: 2, native: 3 };

function cardSyncState(pair) {
  if (pair.native) return audioLanguage(pair.audio.track) === 'pt-BR' ? cardSyncStates.native : cardSyncStates.pending;
  const context = vocalContext(pair);
  if (context && syncCache.get(context.key) === incompatibleEdition) return cardSyncStates.incompatible;
  const manual = config.audioOffsetSeconds || config.sources?.some(row =>
    row.enabled && row.url === pair.audio.source.addonManifest && row.audioOffsetSec);
  return !manual && context && Number.isFinite(vocalOffset(pair, context))
    ? cardSyncStates.confirmed : cardSyncStates.pending;
}

function finalCardEligible(pair) {
  const { source, track } = pair.video;
  const capture = /\b(?:hd[ ._-]?)?(?:cam(?:rip)?|telesync|telecine)\b|\b(?:hdts|hdtc)\b|(?:^|[\s[.(])(?:ts|tc|sd)(?=$|[\s\]).])/i;
  return [1080, 2160].includes(resolution(track)) && supportedVideoCodec(track) &&
    !track.disposition?.attached_pic && !capture.test(source.release || source.label || '');
}

function cardHdr({ video: { source, track } }) {
  const label = source.release || source.label || '';
  const hdr = track.color_transfer === 'smpte2084' || hdrLabel.test(label);
  const dv = dolbyVisionLabel.test(label) ||
    track.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type));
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
  if (finalList) pairs = pairs.filter(finalCardEligible);
  const states = new Map(finalList ? pairs.map(pair => [pair, cardSyncState(pair)]) : []);
  const confirmed = new Set(finalList ? pairs.filter(pair => states.get(pair) >= cardSyncStates.confirmed) : []);
  const compare = finalList
    ? (a, b) => states.get(b) - states.get(a) || compareFinalCards(a, b)
    : compareRankedVideos;
  const bestByTrack = new Map();
  for (const pair of pairs) {
    if (!pairAvailable(pair)) continue;
    const key = videoFingerprint(pair.video);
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
  const perQuality = config.profile?.maxPerQuality;
  const applyPerQuality = list => {
    if (![2, 3, 4, 5, 6].includes(perQuality)) return list;
    const counts = new Map();
    return list.filter(pair => {
      const tier = videoTier(pair.video);
      const n = counts.get(tier) || 0;
      if (n >= perQuality) return false;
      counts.set(tier, n + 1);
      return true;
    });
  };
  const selected = finalList
    ? applyPerQuality(balancedFinalCards(distinct, confirmed, limit))
    : [...ultra, primary, backup, ...extras].filter(Boolean);
  const usedTracks = new Set(), usedAddons = new Set();
  const choices = selected.map(primaryPair =>
    pairs.filter(pair => pairAvailable(pair) && videoFingerprint(pair.video) === videoFingerprint(primaryPair.video) &&
      states.get(pair) === states.get(primaryPair) &&
      pair.native === primaryPair.native && pair.syncConfidence === primaryPair.syncConfidence &&
      (!finalList || !!pair.confirmed1080Dub === !!primaryPair.confirmed1080Dub) &&
      Number.isFinite(vocalOffset(pair)) === Number.isFinite(vocalOffset(primaryPair)))
      .sort(finalList ? compareCardAudio : (a, b) => b.edition - a.edition || a.difference - b.difference));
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

function audioCardKey(audio) {
  return createHash('sha256').update(JSON.stringify([audio.source.url, audio.track.index])).digest('hex').slice(0, 16);
}

function playbackPairs(pairs, identity) {
  const available = visiblePairs(pairs, identity.profile ?? config.profile).filter(pair => pairAvailable(pair) &&
    audioPriority(pair.audio.track, identity.audioMode || selectedAudioMode(config)) > 0 && [1080, 2160].includes(videoTier(pair.video)));
  if (identity.tier === undefined) return selectFallback(available);
  const sameTier = available.filter(pair => videoTier(pair.video) === identity.tier);
  const sameVideo = sameTier.filter(pair => videoFingerprint(pair.video) === identity.videoKey);
  const first = sameVideo.find(pair => identity.audioKey === audioCardKey(pair.audio)) || sameVideo[0];
  const eligible = identity.tier === 2160 ? available : sameTier;
  const options = distinctVideoPairs([first, ...streamOptions(eligible, 4).map(option => option.pair), ...eligible].filter(Boolean));
  return selectFallback([...new Set([first, ...options.flatMap(option => eligible.filter(pair => sameVideoFile(option, pair)))].filter(Boolean))]);
}

function addonRole(host) {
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
  const queues = settings.addons.map(manifestURL => {
    const host = new URL(manifestURL).hostname;
    return { host, role: addonRole(host), pending: [], loaded: false, attempts: 0 };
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
          audioRow.tracks?.some(track => audioPriority(track, settings.language) && track.codec_type === 'audio' &&
            (syncCache.has(vocalPairKey({ source: video }, { source: audio, track }, reference.index)) ||
              Number.isFinite(audioRow.vocalOffsets?.[vocalPairKey({ source: video }, { source: audio, track }, reference.index)]))))) score += 32;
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
  let publishedCount = -1;
  let publishedReady = false;
  await new Promise(resolve => {
    const finish = () => { settled = true; resolve(); };
    deadline.addEventListener('abort', finish, { once: true });
    const reportProgress = () => {
      if (settled || !early || !catalogReady || !verified.length) return;
      const ready = upstreamCount === queues.length && !inFlight.size && !queues.some(queue => queue.pending.length);
      if (publishedCount === verified.length && publishedReady === ready) return;
      publishedCount = verified.length;
      publishedReady = ready;
      onProgress?.(rank(verified, settings.language, type, officialTitle, id), ready);
    };
    catalog.then(reportProgress);
    function pump() {
      if (settled) return;
      for (const queue of queues) queue.pending = queue.pending.filter(stream => {
        if (isQuarantined(stream.url)) return false;
        const cached = cachedProbe(stream);
        if (!cached) return true;
        verified.push(cached);
        return false;
      });
      reportProgress();
      if (prefetch?.collectOnly) {
        if (upstreamCount === queues.length) finish();
        return;
      }
      while (active < (prefetch?.idle ? 1 : probeBatchSize)) {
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
      const configuredName = settings.sources?.find(source => source.url === configuredManifest)?.name || '';
      const brazilianSource = brazilianAddon.test(queue.host) || brazilianAddon.test(configuredName);
      const audioDonor = brazilianSource || queue.role === 'fenix' ||
        /\b(?:froststream|brasil[ ._-]*rd|iracemaflix|mico[ ._-]*le[aã]o)\b/iu.test(queue.host + ' ' + configuredName);
      const url = addonStreamURL(configuredManifest, type, id);
      const addonStarted = Date.now();
      const addonSignal = queue.role === 'proxy'
        ? AbortSignal.any([deadline, AbortSignal.timeout(20000)])
        : deadline;
      const cachedResponse = prefetch?.responses.get(configuredManifest);
      return (cachedResponse ? Promise.resolve(cachedResponse) : upstream(url, addonSignal))
        .then(data => {
          if (deadline.aborted) return;
          if (prefetch?.collectOnly) prefetch.responses.set(configuredManifest, data);
          const streams = Array.isArray(data.streams) ? data.streams : [];
          received += streams.length;
          const batch = [];
          for (const stream of streams) {
            if (!stream?.url || isQuarantined(stream.url)) continue;
            const label = [stream.name, stream.title, stream.description].join(' ');
            const filename = stream.behaviorHints?.filename || '';
            const release = label + ' ' + filename;
            const tier = resolutionHint(release);
            const videoRejected = advertised4KAvc(release, tier) || advertised4KDolbyVisionOnly(release, tier) || /\bvc[\s._-]*1\b/i.test(release);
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
                (allowedResolution || !tier && cached) &&
                (!profile?.maxGB || !size || size <= profile.maxGB * 1e9);
              const nativeProbePriority = queue.role === 'proxy' && cachedDebridVideo && tier === 2160;
              const preferredAudio = audioDonor || reserve || brazilianAudioHint ||
                portugueseHint.test(release) || dubbedAudioHint.test(release);
              if (!cachedDebridVideo && !preferredAudio) { rejectedCache++; continue; }

              if (isQuarantined(url)) continue;
              const headers = inputHeaders(stream);
              const identity = JSON.stringify([url, headers]);
              if (seen.has(identity)) continue;
              seen.add(identity);
              batch.push({ url, headers, label, release,
                videoFilenameKey: normalizedVideoFilename({ url, filename, title: stream.title, description: stream.description }),
                filename: typeof filename === 'string' ? filename : '',
                seriesTitle: typeof stream.title === 'string' ? stream.title.slice(0, 512) : '',
                audioReserve: reserve && !cachedDebridVideo, audioDonor, cachedDebridVideo, nativeProbePriority,
                addonHost: queue.host, addonManifest: configuredManifest, size, resolutionHint: tier,
                fileIndex: Number.isSafeInteger(stream.fileIdx) && stream.fileIdx >= 0 ? stream.fileIdx : undefined,
                infoHash: typeof stream.infoHash === 'string' ? stream.infoHash.trim().toLowerCase() : '',
                brazilianAudioHint, ptBrGroup, descriptionBrazilianAudio: descriptionAudioHint, preferredAudio,
                strongPortuguese: brazilianAudioHint || ptBrGroup || strongPortugueseHint.test(release),
                directVideo: ['torrentio', 'comet'].includes(queue.role) && addonRole(parsedURL.hostname) !== 'proxy' });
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
      !pairs.some(pair => [1080, 2160].includes(videoTier(pair.video))) &&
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

async function stopFfmpeg(child, done) {
  child.kill();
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

function mediaInput(source, offset, preservePreroll = false) {
  const remote = /^https?:\/\//i.test(source.url);
  const reconnect = remote ? [
    '-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_at_eof', '1', '-reconnect_delay_max', '5'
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
  if (!keyframes.length) throw new Error('Quadro-chave indisponivel para remux.');
  return Math.max(0, ...keyframes);
}

async function prepareAudio(job, audio, offset) {
  const key = createHash('sha256').update(JSON.stringify([
    audio.source.url, audio.source.headers, audio.track.index, offset
  ])).digest('hex').slice(0, 24);
  const cached = job.localAudio.get(key);
  if (cached) {
    await cached.ready;
    return cached;
  }

  const path = join(job.directory, 'audio-' + key + '.mka');
  const opening = AbortSignal.timeout(8000);
  const source = await resolveMedia(audio.source, AbortSignal.any([job.controller.signal, opening]));
  opening.throwIfAborted();
  const maxBytes = 512 * 1024 * 1024;
  const child = spawn(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-xerror', '-nostdin', '-y',
    ...mediaInput(source, offset), '-map', '0:' + audio.track.index,
    ...(offset ? ['-c:a', 'aac', '-b:a', '192k', '-ac', '2', '-ar', '48000'] : ['-c:a', 'copy']),
    '-live', '1', '-cluster_time_limit', '0', '-flush_packets', '1',
    '-fs', String(maxBytes), '-progress', 'pipe:1', '-f', 'matroska', path],
  { signal: job.controller.signal, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] });
  let audioErrors = '';
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', chunk => { audioErrors = (audioErrors + chunk).slice(-4096); });
  const capture = { path, child, ended: false, error: null };
  job.localAudio.set(key, capture);
  capture.ready = new Promise((resolve, reject) => {
    let bufferTimer, stallTimer, audioTime = 0;
    const fail = message => {
      capture.error ||= new Error(message);
      stopFfmpeg(child, capture.done).then(stopped => {
        if (!stopped) job.cancelled = true;
        reject(capture.error);
      });
    };
    const noFirstBytes = () => fail('Áudio sem dados iniciais em 8 s');
    opening.addEventListener('abort', noFirstBytes, { once: true });
    const progress = createInterface({ input: child.stdout });
    progress.on('error', error => {
      if (job.controller.signal.aborted) return;
      logRuntimeError('ffmpeg: progresso do áudio', error);
      fail('Falha ao ler o progresso da extração de áudio');
    });
    progress.on('line', line => {
      const match = /^out_time_(?:us|ms)=(\d+)$/.exec(line);
      const nextTime = match ? Number(match[1]) : 0;
      if (capture.error || nextTime <= audioTime) return;
      if (!audioTime) {
        opening.removeEventListener('abort', noFirstBytes);
        bufferTimer = setTimeout(() => fail('Áudio sem buffer inicial de 6 s'), 20000);
      }
      audioTime = nextTime;
      clearTimeout(stallTimer);
      stallTimer = setTimeout(() => fail('Áudio sem progresso em 15 s'), 15000);
      if (audioTime >= 6000000) {
        clearTimeout(bufferTimer);
        resolve();
      }
    });
    capture.done = new Promise(done => {
      child.once('error', error => { capture.error = error; });
      child.once('close', async (code, signal) => {
        opening.removeEventListener('abort', noFirstBytes);
        clearTimeout(bufferTimer);
        clearTimeout(stallTimer);
        try {
          const size = (await stat(path)).size;
          if (capture.error || code !== 0 || size === 0 || size >= maxBytes) throw new Error('Extração de áudio incompleta');
          resolve(); // Clips shorter than the initial buffer can play once complete.
        } catch (error) {
          capture.error ||= Object.assign(error, { stderr: audioErrors });
          if (!job.controller.signal.aborted && !capture.stopped) {
            console.warn('[play] áudio %s/%s incompleto (saída %s, sinal %s)', job.type, job.id, code, signal);
            if (!expireAudioLink(job, audio, capture.error)) {
              recordPlaybackError('ffmpeg', job, 'audio_extraction_incomplete', null, { input: 'audio', provider: audio.source.addonHost });
              (job.failedAudio ??= new Set()).add(probeCacheKey(audio.source));
            }
          }
          reject(capture.error);
          job.localAudio.delete(key);
        } finally {
          capture.ended = true;
          done();
        }
      });
    });
  });
  await capture.ready;
  return capture;
}

async function* readGrowingAudio(capture, signal) {
  const file = await open(capture.path, 'r');
  let offset = 0;
  try {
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
    await file.close();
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

function persistSyncCache() {
  const write = syncCacheWrite.then(() =>
    writeCacheAtomically(syncCachePath, [[syncWindowMarker, true], ...syncCache]));
  syncCacheWrite = write.catch(error => console.warn('[sync] cache: %s', error.code || error.name));
  return write;
}

try {
  {
    const entries = await readCacheEntries(syncCachePath, 512 * 1024, [[syncWindowMarker, true]]);
    if (Array.isArray(entries)) {
      const wideWindow = entries.some(entry => Array.isArray(entry) && entry[0] === syncWindowMarker && entry[1] === true);
      for (const entry of entries.filter(entry => Array.isArray(entry) && entry[0] !== syncWindowMarker).slice(-syncCacheLimit)) {
        const [key, offset] = entry;
        if (/^[a-f0-9]{64}$/.test(key) && (offset === incompatibleEdition || (Number.isFinite(offset) && Math.abs(offset) <= syncCachedMaxOffset)) &&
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
  let sum = 0, squares = 0;
  for (let start = 0; start + frameBytes <= pcm.length; start += frameBytes) {
    let energy = 0;
    for (let i = start; i < start + frameBytes; i += 2) energy += pcm.readInt16LE(i) ** 2;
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
  return { envelope, activity, onsets: speechOnsets(activity) };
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

function sampleAudioOffset(reference, dub, seconds = syncSampleSeconds, maxLag = syncMaxLag, report = () => {}, lagOrigin = 0, measure = () => {}) {
  const { scores, reason } = acousticScores(reference, dub, seconds, maxLag, lagOrigin);
  if (reason) {
    report(reason);
    measure({ offsetMs: null, correlacao: null, standardScore: null, aprovada: false, motivo: reason });
    return null;
  }
  return judgeAcousticScores(scores, report, measure);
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
  return best ? { offset: Math.round(median(best)) / 20 } : {};
}

async function syncPcm(media, track, start, signal, seconds) {
  const { stdout } = await exec(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-nostdin',
    ...inputOptions(1000000, 1000000, 8000000), ...tlsInputOptions(media.url), ...ffHeaders(media.headers),
    '-ss', start.toFixed(3), '-i', media.url, '-map', '0:' + track.index,
    '-t', String(seconds), '-af', 'highpass=f=300,lowpass=f=3000,aresample=' + syncPcmRate,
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
async function cachedVocalSample(source, media, track, start, signal, seconds) {
  signal.throwIfAborted();
  const key = JSON.stringify([probeCacheKey(source), track.index, start.toFixed(3), seconds, syncPcmRate]);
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
    const deadline = AbortSignal.any([controller.signal, AbortSignal.timeout(syncAnalysisTimeoutMs)]);
    flight.promise = syncPcm(media, track, start, deadline, seconds).then(value => {
      deadline.throwIfAborted();
      if (value.envelope?.length >= seconds * 20 - 10) {
        vocalSamples.set(key, { value, expiry: Date.now() + vocalSampleTTL });
        while (vocalSamples.size > vocalSampleLimit) vocalSamples.delete(vocalSamples.keys().next().value);
      }
      return value;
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

async function measurePairSync(video, audio, reference, duration, type, requestSignal, report, reportWindow = countVocalWindow, reportMeasurement = () => {}) {
  const scoped = ms => AbortSignal.any([AbortSignal.timeout(ms), ...(requestSignal ? [requestSignal] : [])]);
  const resolving = scoped(18000);
  let resolved = false;
  try {
    const [original, dub] = await Promise.all([resolveMedia(video.source, resolving),
      video.source === audio.source ? undefined : resolveMedia(audio.source, resolving)]);
    resolved = true;
    const signal = scoped(syncAnalysisTimeoutMs);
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
          const ref = await syncPcm(original, reference, pos, signal, seconds);
          const scores = new Map();
          // Extract centered on each candidate to retain full overlap even
          // for offsets near +/-35s. Compare both on the same reference.
          for (const target of targets) {
            const dubStart = Math.max(0, Math.min(duration - seconds, pos - target / 20));
            const origin = Math.round((dubStart - pos) * 20);
            const b = await cachedVocalSample(audio.source, dub || original, audio.track, dubStart, signal, seconds);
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
        const a = await syncPcm(original, reference, start, signal, seconds);
        const b = await cachedVocalSample(audio.source, dub || original, audio.track, start, signal, seconds);
        signal.throwIfAborted();
        decoded++;
        if (a.envelope && b.envelope) usable++;
        const lag = sampleAudioOffset(a, b, seconds, syncMaxLag, reportWindow, 0, metrics =>
          reportMeasurement({ startSec: start, audioStartSec: start, ...metrics }));
        if (lag !== null) samples.push({ start, lag });
        else if (a.envelope && b.envelope) unresolved.push({ start, reference: a });
      } catch (error) {
        const reason = requestSignal?.aborted ? 'canceled_by_hls_or_reset' :
          signal.aborted ? 'pcm_timeout' : /timed?\s*out|timeout/i.test(error.stderr || '') ? 'pcm_tempo limite' : 'pcm_' + failureReason(error);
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
            const b = await cachedVocalSample(audio.source, dub || original, audio.track, dubStart, signal, seconds);
            signal.throwIfAborted();
            const lag = sampleAudioOffset(pending.reference, b, seconds, syncMaxLag, reportWindow, origin, metrics =>
              reportMeasurement({ startSec: pending.start, audioStartSec: dubStart, ...metrics }));
            if (lag !== null) votes.push(lag);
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
  } catch {
    report(resolved ? 'analysis_failed' : resolving.aborted ? 'resolve_timeout' : 'resolve_failed');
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

function vocalOffset(pair, context = vocalContext(pair)) {
  if (!context || pendingVocalWrites.has(context.key) ||
      (context.releaseKey && pendingVocalWrites.has(context.releaseKey)) ||
      syncCache.get(context.key) === incompatibleEdition) return undefined;
  const row = probeCache.get(probeCacheKey(pair.audio.source));
  const offset = (row?.expires > Date.now() ? row.vocalOffsets?.[context.key] : undefined) ??
    syncCache.get(context.key) ?? syncCache.get(context.releaseKey);
  return Number.isFinite(offset) && Math.abs(offset) <= syncCachedMaxOffset ? offset : undefined;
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
async function requestVocal(pair, context, signal) {
  const { reference, key, releaseKey, type } = context;
  const { video, audio, duration } = pair;
  const generation = probeCacheGeneration;
  let outcome = 'no_consensus';
  const started = Date.now();
  const windowRejections = {};
  const measurements = [];
  const offset = await measurePairSync(video, audio, reference, duration, type, signal, reason => { outcome = reason; }, reason => {
    const key = countVocalWindow(reason);
    windowRejections[key] = (windowRejections[key] || 0) + 1;
  }, measurement => {
    if (measurements.length < 20) measurements.push(measurement);
    if (!signal.aborted && generation === probeCacheGeneration)
      recordVocal(pair, context, 'running', { measurements: [...measurements], windowRejections: { ...windowRejections } });
  });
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
    const cacheKey = probeCacheKey(audio.source);
    const previous = probeCache.get(cacheKey);
    const row = previous?.expires > Date.now() ? previous : { expires: Date.now() + probeCacheTTL };
    row.vocalOffsets = Object.fromEntries([...Object.entries(row.vocalOffsets || {}).filter(([id]) => id !== key), [key, offset]].slice(-16));
    probeCache.delete(cacheKey);
    probeCache.set(cacheKey, row);
    if (probeCache.size > probeCacheLimit) probeCache.delete(probeCache.keys().next().value);
    for (const identity of [key, releaseKey].filter(Boolean)) {
      syncCache.delete(identity);
      syncCache.set(identity, offset);
    }
    while (syncCache.size > syncCacheLimit) syncCache.delete(syncCache.keys().next().value);
    const [durable, probeWrite] = await Promise.allSettled([persistSyncCache(), flushProbeCache()]);
    if (generation !== probeCacheGeneration) return;
    if (durable.status === 'fulfilled') {
      vocalProbeStats.completed++;
      vocalProbeStats.lastStatus = 'consensus_saved';
      recordVocal(pair, context, 'consensus_saved', { ...details, offsetSeconds: offset });
    } else {
      syncCache.delete(key);
      if (releaseKey) syncCache.delete(releaseKey);
      delete row.vocalOffsets[key];
      vocalProbeStats.lastStatus = 'cache_write_failed';
      countVocalOutcome('cache_write_failed');
      recordVocal(pair, context, 'cache_write_failed', details);
    }
    if (probeWrite.status === 'rejected' || durable.status === 'rejected') scheduleProbeCacheWrite();
  } finally {
    pendingVocalWrites.delete(key);
    if (releaseKey) pendingVocalWrites.delete(releaseKey);
  }
}

const pendingCardVocals = new Map();
const runningCardVocals = new Map();
const vocalAttempted = new Map();
let vocalCurrentTitle;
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
    (now - (job.lastPlaybackGetAt || 0) < sessionIdle || hlsReaders.has(job.directory)));
}

function pauseCardVocal(byHls = true) {
  if (byHls) episodeSondage?.controller.abort();
  if (!byHls) {
    pendingCardVocals.clear();
    vocalAttempted.clear();
    vocalCurrentTitle = undefined;
    vocalReleaseStats.clear();
    clearVocalSamples();
  }
  for (const [key, { controller, pair, context }] of runningCardVocals) {
    if (controller.signal.aborted) continue;
    if (byHls) {
      if (pendingCardVocals.size < vocalQueueLimit && vocalOffset(pair, context) === undefined)
        pendingCardVocals.set(key, { pair, context });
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
    if (pendingCardVocals.size) setImmediate(runNextCardVocal);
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
  if (runningCardVocals.size >= vocalConcurrency || !pendingCardVocals.size) return;
  if (hasActiveHls()) {
    vocalProbeStats.lastStatus = 'waiting_for_hls';
    return;
  }
  for (const [key, { pair, context }] of pendingCardVocals) {
    if (runningCardVocals.size >= vocalConcurrency) break;
    if (runningCardVocals.has(key) || [...runningCardVocals.values()].some(job =>
      job.context.videoIdentity === context.videoIdentity)) continue;
    if (context.releaseKey && [...runningCardVocals.values()].some(job => job.context.releaseKey === context.releaseKey)) continue;
    pendingCardVocals.delete(key);
    if (vocalOffset(pair, context) !== undefined || !pairAvailable(pair)) continue;
    const controller = new AbortController();
    runningCardVocals.set(key, { key, pair, context, controller });
    vocalAttempted.delete(key);
    vocalAttempted.set(key, Date.now());
    while (vocalAttempted.size > 512) vocalAttempted.delete(vocalAttempted.keys().next().value);
    vocalProbeStats.lastStatus = 'running';
    recordVocal(pair, context, 'running', { windowRejections: {}, measurements: [], durationMs: null });
    void executeCardVocal(key, pair, context, controller);

  }
}

function enqueueCardVocals(options, type, identifier, refillOnly = false, prefetch = false) {
  if (prefetch && (pendingCardVocals.size || runningCardVocals.size)) return;
  if (refillOnly && vocalCurrentTitle !== identifier) return;
  if (!refillOnly) {
    if (vocalCurrentTitle !== identifier) {
      pendingCardVocals.clear();
      for (const job of runningCardVocals.values()) {
        if (!job.controller.signal.aborted) {
          recordVocal(job.pair, job.context, 'superseded');
          job.controller.abort();
        }
      }
    }
    vocalCurrentTitle = identifier;
  }
  const candidates = new Map(), videos = new Set();
  for (const { pair } of options) {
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
    const { video, queueKey } = vocalQueueIdentity(pair, context);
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
    if (pendingCardVocals.has(key) || runningCardVocals.has(key) ||
        [...runningCardVocals.values()].some(job => job.context.videoIdentity === context.videoIdentity)) continue;
    const attempted = vocalAttempted.get(key);
    if (attempted !== undefined && (refillOnly || Date.now() - attempted < 60000)) continue;
    if (vocalRetries.get(context.key) > Date.now()) continue;
    const recorded = vocalReleaseStats.get(context.key);
    if (refillOnly && recorded && !['queue_full', 'queued', 'superseded'].includes(recorded.status)) continue;
    const occupied = new Set([...pendingCardVocals.keys(), ...runningCardVocals.keys()]).size;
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
  runNextCardVocal();
}

function audioAdjustment(job, pair) {
  const manual = job.sourceOffsets.get(pair.audio.source.addonManifest) || 0;
  if (manual || job.audioOffsetSeconds) return job.audioOffsetSeconds + manual;
  return vocalOffset(pair) ?? 0;
}

function muxAudioOptions(track, adjustment, accurateSeek, lockClock = true, timestampShift = 0) {
  const filters = [];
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

function subtitleTracks(source) {
  return source.tracks.filter(track => track.codec_type === 'subtitle' &&
    ['subrip', 'ass', 'ssa', 'webvtt', 'mov_text', 'text'].includes(track.codec_name));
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
  const { video, audio, duration } = combination;
  const requestedOffset = job.seconds;
  const directSeek = requestedOffset > 0 && job.forceDirectRemux;
  let offset = requestedOffset;
  const initial = !job.ready;
  const adjustment = await audioAdjustment(job, combination);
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
    if (directSeek) offset = await remuxStart(remoteVideo, video.track, requestedOffset, job.controller.signal);
    if (directSeek || (offset && adjustment)) sameInput = false;
    if (!sameInput) {
      inputStage = 'audio';
      try {
        const audioOffset = offset ? Math.max(0, offset - adjustment) : 0;
        if (offset) muxAdjustment = Math.max(0, adjustment - offset);
        localAudio = await prepareAudio(job, audio, audioOffset);
      } catch (error) {
        if (!job.controller.signal.aborted && !expireAudioLink(job, audio, error)) {
          (job.failedAudio ??= new Set()).add(probeCacheKey(audio.source));
        }
        throw error;
      }
    }
    inputs = mediaInput(remoteVideo, requestedOffset, directSeek);
    if (localAudio) {
      inputs.push('-protocol_whitelist', 'pipe', '-f', 'matroska', '-i', 'pipe:0');
    }
  } catch (error) {
    const status = mediaHttpStatus(error);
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
    // Decoding the seek pre-roll enables a frame-accurate cut between keyframes.
    ...(requestedOffset && !job.forceDirectRemux ? ['-c:v', ['hevc', 'h265', 'av1'].includes(video.track.codec_name) ? 'libx265' : 'libx264',
      '-preset', 'ultrafast', '-crf', '18', '-force_key_frames', 'expr:gte(t,n_forced*3)'] : ['-c:v', 'copy']),
    ...muxAudioOptions(audio.track, muxAdjustment, offset > 0, true, directSeek ? offset - requestedOffset : 0),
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
  let exitCode;
  const finished = new Promise(resolve => {
    child.once('error', error => { logRuntimeError('ffmpeg: mux', error); });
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
      job.subtitleSource = { source: video.source, duration, offset, firstSegment: primary.pending[0].file };
      job.renditions = renditions;
      job.audioPlaylists = renditions.map(() => ({ segments: [], target: 1 }));
    }
    publishVariant(primary, job);
    for (const [i, alternate] of alternates.entries()) {
      publishVariant(alternate, job.audioPlaylists[i], primary.seconds + (exitCode === 0 ? 0.25 : 0));
    }
    published = primary.published;
    job.seconds = offset + primary.seconds;
    job.ready = true;
  }
  try {
    while (exitCode === undefined && !job.cancelled && Date.now() - job.touched < sessionIdle) {
      await importSegments();
      const remaining = startupLimit - (Date.now() - startedAt);
      if (!job.ready && remaining <= 0) { startupTimedOut = true; break; }
      if (failureStatus) break;
      stalled = Date.now() - lastProgress > (variants[0].imported ? 45000 : 16000);
      if (stalled) break;
      await Promise.race([finished, pause(job.ready ? 350 : Math.min(350, remaining))]);
    }
    if (exitCode === undefined && !await stopFfmpeg(child, finished)) {
      job.cancelled = true;
      return false;
    }
    if (startupTimedOut && !failureStatus) {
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
    if (localAudio && !localAudio.ended) {
      localAudio.stopped = true;
      if (!await stopFfmpeg(localAudio.child, localAudio.done)) job.cancelled = true;
    }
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
  return { ...identity, clients: new Set(), audioMode: selectedAudioMode(config), forceDirectRemux: config.forceDirectRemux !== false, audioOffsetSeconds: config.audioOffsetSeconds || 0, sourceOffsets, pairs: selectFallback(pairs), segments: [], files: new Set(),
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
const hlsAnnouncedGraceMs = 120000;
const vodCachedChunks = Math.ceil(hlsRetainedSeconds / vodSegmentSeconds);
const vodCacheBytes = 192 * 1024 * 1024;
let vodWorkers = 0;

function initVod(job, pair) {
  if (job.forceDirectRemux || !Number.isFinite(pair?.duration) || pair.duration <= job.seconds ||
      pair.duration - job.seconds > 24 * 60 * 60) return false;
  const { video, audio, duration } = pair;
  job.vod = { pair, audioFallbacks: job.pairs.filter(candidate => candidate !== pair && sameVideoFile(pair, candidate)), chunks: new Map(), count: Math.ceil((duration - job.seconds) / vodSegmentSeconds) };
  job.renditions = job.audioMode !== 'all' ? [] : audioRenditions(originalAudioTracks(video, audio), audio.track);
  job.subtitleSource = { source: video.source, duration, offset: job.seconds };
  job.ready = true;
  return true;
}

function vodPlaylist(job, rendition) {
  const { duration, offset } = job.subtitleSource;
  const entries = Array.from({ length: job.vod.count }, (_, index) => {
    const span = Math.min(vodSegmentSeconds, duration - offset - index * vodSegmentSeconds);
    return (index ? '#EXT-X-DISCONTINUITY\n' : '') + '#EXTINF:' + span.toFixed(3) +
      ',\nvod-' + rendition + '-' + index + '.ts';
  });
  return ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + vodSegmentSeconds,
    '#EXT-X-MEDIA-SEQUENCE:0', '#EXT-X-PLAYLIST-TYPE:VOD', ...entries, '#EXT-X-ENDLIST', ''].join('\n');
}

async function generateVodChunk(job, rendition, index, file) {
  await requireHlsSpace(job.directory);
  const dub = rendition === (job.renditions.length ? 1 : 0);
  let failure;
  const signal = AbortSignal.any([job.controller.signal, AbortSignal.timeout(30000)]);
  for (const pair of dub ? [job.vod.pair, ...job.vod.audioFallbacks] : [job.vod.pair]) {
    if (signal.aborted) break;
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
  const adjustment = withDub ? (pair === job.vod.pair ? job.vod.audioAdjustment : await audioAdjustment(job, pair)) : 0;
  const audioAt = Math.max(0, at - adjustment);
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
    ...muxAudioOptions(audioTrack, withDub ? Math.max(0, adjustment - at) : 0, true, withDub),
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
  if (job.eventPlaylist) return;
  const outputs = [job, ...(job.audioPlaylists || [])];
  let playedUntil;
  for (const output of outputs) {
    let time = output.removedSeconds || 0;
    for (const entry of output.segments) {
      if (!entry.startsWith('#EXTINF:')) continue;
      const [label, name] = entry.split('\n');
      time += Number(label.slice(8, -1));
      if (name === file) { playedUntil = time; break; }
    }
    if (playedUntil !== undefined) break;
  }
  if (playedUntil === undefined) return;
  job.playedUntil = Math.max(job.playedUntil || 0, playedUntil);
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
    const cached = searches.get(job.type + '/' + job.id);
    if (!job.pairs.some(pairAvailable)) {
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
    if (!job.pairs.some(pairAvailable)) {
      job.pairs = playbackPairs(await findSources(job.type, job.id, { ...config, language: job.audioMode }, 9000, false), job);
    }
    job.directory = await createSessionDirectory(job);
    job.diskMonitor = watchTempSpace(job);
    const vodPair = job.pairs.find(pairAvailable);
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
        while (active() && pairAvailable(pair) && !job.failedAudio?.has(audioKey) && pair.duration - job.seconds >= 0.5) {
          const before = job.seconds;
          if (job.ready) {
            if (resumptions >= 30 || before >= pair.duration - 10) break;
            await pause(1500);
            if (!active() || !pairAvailable(pair)) break;
            resumptions++;
          }
          job.completed = await mux(job, pair, generation++);
          if (job.completed) return true;
          if (job.failedAudio?.has(audioKey)) {
            const fallback = pending.findIndex(candidate => sameVideoFile(pair, candidate) &&
              pairAvailable(candidate) && !job.failedAudio.has(probeCacheKey(candidate.audio.source)));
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
      await Promise.all([...job.localAudio.values()].map(capture =>
        capture.ended ? capture.done : stopFfmpeg(capture.child, capture.done)));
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
  if (input.forceDirectRemux !== undefined) {
    if (typeof input.forceDirectRemux !== 'boolean') throw new Error('Informe uma opção válida de remux.');
    next.forceDirectRemux = input.forceDirectRemux;
  }
  if (input.maxConcurrentStreams !== undefined) {
    if (![2, 4, 6].includes(input.maxConcurrentStreams)) throw new Error('Selecione 2, 4 ou 6 telas simultâneas.');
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
    const maxPerQuality = profile?.maxPerQuality ?? null;
    if (!profile || !['default', '4k', '1080p'].includes(profile.mode) ||
        (profile.maxGB !== null && (!Number.isFinite(profile.maxGB) || profile.maxGB <= 0)) ||
        (maxPerQuality !== null && ![2, 3, 4, 5, 6].includes(maxPerQuality))) {
      throw new Error('Perfil ou tamanho máximo inválido.');
    }
    next.profile = { mode: profile.mode, maxGB: profile.maxGB, maxPerQuality };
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
  const label = source.release || source.label || '';
  const hdr10 = /\bhdr[\s._-]?10\b/i.test(label) ||
    (track.color_transfer === 'smpte2084' && !dolbyVisionLabel.test(label));
  const sdr = /\bsdr\b/i.test(label) ||
    ['bt709', 'smpte170m', 'bt2020-10', 'bt2020-12'].includes(track.color_transfer);
  const dv = dolbyVisionLabel.test(label) ||
    track.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type));
  const format = tier === 2160 ? (hdr10 ? (dv ? ' DV / HDR10' : ' HDR10') : sdr ? ' SDR' : '') : '';
  const size = sizeLabel(source.displaySize);
  const warning = pair.difference > 2.5 ? ' [~' + Number(pair.difference.toFixed(1)) + 's diff]' : '';
  const title = audioLanguageName(audioLanguage(pair.audio.track)) + ' · ' + quality + ' · ' + (size || 'Tamanho indisponível') + warning;
  const codec = { hevc: 'HEVC', h265: 'HEVC', h264: 'H.264', av1: 'AV1', mpeg2video: 'MPEG-2' };
  const addonNames = { torrentio: 'Torrentio', comet: 'Comet', proxy: 'AIOStreams/Meteor', fenix: 'FenixFlix' };
  const addonName = media => {
    const host = media.addonHost || new URL(media.url).hostname;
    if (/^brasil-?rd(?:[.-]|$)/i.test(host)) return 'Brasil RD';
    if (/^meteor(?:[.-]|$)/i.test(host)) return 'AIOStreams/Meteor';
    return addonNames[addonRole(host)] || host;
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
    name: quality + format, title,
    description: [title, ...(audioBadge ? [audioBadge] : []), '🎬 ' + (releaseLine || 'Release indisponível'),
      '🔊 Áudio: ' + audioLanguageName(audioLanguage(audioTrack)) + ' (' + channels + ') · Fonte Áudio: ' + addonName(audioSource),
      '📦 Vídeo: ' + (codec[track.codec_name] || track.codec_name || 'Codec indisponível') +
        ' · Fonte Vídeo: ' + addonName(source)].join('\n'),
    url: origin + '/hls/' + playbackToken(type, id, option) + '/index.m3u8',
    behaviorHints: { notWebReady: false, ...(source.filename ? { filename: source.filename } : {}) }
  };
}

function manifestLinks(token) {
  const path = '/a/' + token + '/manifest.json';
  return { lan: lanOrigin + path, client: publicOrigin + path, local: 'http://127.0.0.1:' + port + path };
}

function measureHlsBytes() {
  if (hlsUsageSample && Date.now() - hlsUsageSample.at < 8000) return hlsUsageSample.value;
  const dirs = new Set([...pendingCleanup, ...[...playback.values()].map(job => job.directory).filter(Boolean)]);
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
    if (path === '/healthz' && ['GET', 'HEAD'].includes(req.method)) {
      return json(res, 200, { ok: true, activeJobs });
    }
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
      const light = new URL(req.url, localOrigin).searchParams.get('light') === '1';
      const hlsTempBytes = light ? undefined : await measureHlsBytes();
      const now = Date.now();
      const activeStreams = [...playback.values()].filter(job => job.started && !job.cancelled &&
        (!job.ended || (job.ready && now - (job.lastPlaybackGetAt || 0) < 20000))).length;
      const { rss, heapUsed } = process.memoryUsage();
      return json(res, 200, { activeJobs, activeStreams, hlsTempBytes, maxConcurrentStreams: maxStreams(),
        activeProbes, queuedProbes: probeWaiters.size, sessions: playback.size, searches: searches.size,
        pendingCleanup: pendingCleanup.size, lastBackgroundPairAt, rss, heapUsed,
        playbackTelemetry: [...playbackTelemetry].reverse(), playbackTelemetryWriteFailures,
        vocalProbeStats: { ...vocalProbeStats, pending: pendingCardVocals.size, running: runningCardVocals.size > 0,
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
        searches.clear();
        displayedPairs.clear();
        clearEpisodePrefetches();
        quarantined.clear();
        probeCacheGeneration++;
        probeCache.clear();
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
            (config.profile?.maxPerQuality ?? null) !== (next.profile?.maxPerQuality ?? null) ||
            JSON.stringify(config.addons) !== JSON.stringify(next.addons);
          config = next;
          if (changed) {
            searches.clear();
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
        sources: config.sources || null, profile: config.profile || { mode: 'default', maxGB: null, maxPerQuality: null },
        version: manifest.version, vodM3u: config.vodM3u || '', audioOffsetSeconds: config.audioOffsetSeconds || 0,
        maxConcurrentStreams: maxStreams(), forceDirectRemux: config.forceDirectRemux !== false,
        audioMode: selectedAudioMode(config), ptBrOnlyMode: selectedAudioMode(config) === 'pt-BR',
        tempDirPath: configuredTempDir(),
        links: manifestLinks(config.token)
      });
    }

    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', '*');
    res.setHeader('Access-Control-Expose-Headers', '*');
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
        // Return cached cards immediately; refill only pending unattempted vocal work.
        const pairs = visiblePairs(rememberedPairs(identifier).filter(pair =>
          pairAvailable(pair) && audioPriority(pair.audio.track, selectedAudioMode(config)) > 0), config.profile);
        const latest = displayedPairs.get(identifier)?.latest;
        const generation = probeCacheGeneration;
        if (!hasActiveHls()) setImmediate(() => {
          if (generation !== probeCacheGeneration || hasActiveHls() || displayedPairs.get(identifier)?.latest !== latest) return;
          const available = new Set(pairs);
          enqueueCardVocals([...latest || []].filter(pair => available.has(pair)).map(pair => ({ pair })), type, identifier, true);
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
      let search = searches.get(identifier);
      if (warmed?.collected && warmed.expiry > Date.now() && (!search || search.expiry < Date.now()) &&
          warmed.pairs.some(pairAvailable) && (search || searches.size < 12)) {
        search = { expiry: warmed.expiry, result: Promise.resolve(warmed.pairs), prefetch: warmed };
        searches.set(identifier, search);
      }
      if (search && Number.isFinite(search.expiry) && search.expiry >= Date.now()) {
        const cached = await search.result;
        if (cached.length && !cached.some(pairAvailable)) search.expiry = 0;
      }
      if (!search || search.expiry < Date.now()) {
        for (const [key, entry] of searches) if (entry.expiry < Date.now()) searches.delete(key);
        if (searches.size >= 12) return json(res, 503, { streams: [] });
        const settings = { ...config, language: selectedAudioMode(config) };
        const previousPairs = [...(search?.preview || []), ...rememberedPairs(identifier)];
        let preview = previousPairs.filter(pair => pairAvailable(pair) && cardSyncState(pair) === cardSyncStates.confirmed);
        let passedDeadline = false;
        let publishPreview;
        const firstPreview = new Promise(resolve => { publishPreview = resolve; });
        const hasAggregator = settings.addons.some(addonURL =>
          addonRole(new URL(addonURL).hostname) === 'proxy');
        const discovery = findSources(type, id, settings, hasAggregator ? 120000 : 60000, true, (pairs, ready) => {
          pairs = keepConfirmedPairs(preview, pairs);
          preview = pairs;
          entry.preview = pairs;
          if (passedDeadline && searches.get(identifier) === entry && pairs.length) {
            entry.result = Promise.resolve(pairs);
            if (pairs.length > entry.publishedCount) lastBackgroundPairAt = Date.now();
            entry.publishedCount = pairs.length;
          }
          if (!passedDeadline) {
            const eligible = visiblePairs(pairs, settings.profile).filter(pairAvailable);
            const options = streamOptions(eligible);
            const diverse = settings.language !== 'pt-BR' ||
              new Set(options.map(option => option.pair.audio.source.addonHost)).size >= audioProviderTarget;
            const complete = options.filter(option => option.tier === 2160).length >= early4KTarget && diverse;
            if (!options.length || (!complete && !ready)) return;
            passedDeadline = true;
            publishPreview(pairs);
          }
        }, warmed?.collected && warmed.expiry > Date.now() && !warmed.used
          ? { responses: warmed.responses } : undefined);
        if (warmed) warmed.used = true;
        let responseTimer;
        const responseTimeout = new Promise(resolve => {
          responseTimer = setTimeout(() => {
            passedDeadline = true;
            console.log('[stream] %s: prazo de %d ms atingido com %d pares parciais', identifier, streamTimeoutMs, preview.length);
            resolve(preview);
          }, Math.max(0, streamTimeoutMs - (Date.now() - requestedAt)));
        });
        const result = Promise.race([discovery.then(pairs => keepConfirmedPairs(preview, pairs)), responseTimeout, firstPreview]).finally(() => clearTimeout(responseTimer));
        const entry = { expiry: Infinity, result, preview, publishedCount: 0 };
        search = entry;
        searches.set(identifier, entry);
        discovery.then(pairs => {
          if (searches.get(identifier) !== entry) return;
          pairs = keepConfirmedPairs(preview, pairs);
          entry.preview = pairs;
          entry.result = Promise.resolve(pairs);
          entry.expiry = Date.now() + (pairs.length ? 60000 : 3000);
          if (passedDeadline && pairs.length) lastBackgroundPairAt = Date.now();
        }).catch(() => { entry.expiry = Date.now() + 3000; });
      }
      const pairs = keepConfirmedPairs(rememberedPairs(identifier), await search.result);
      if (!pairs.length) {
        console.log('[stream] %s JSON: %s', identifier, JSON.stringify({ streams: [] }));
        return json(res, 200, { streams: [] });
      }
      const options = streamOptions(visiblePairs(pairs.filter(pair =>
        audioPriority(pair.audio.track, selectedAudioMode(config)) > 0), config.profile));
      rememberDisplayed(identifier, options);
      const response = { muxCachedSupported: true, streams: options.map(option => televisionStream(option, origin, type, id)) };
      setImmediate(() => enqueueCardVocals(options, type, identifier));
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
    const requestedStart = requestURL.searchParams.get('start');
    if (file === 'index.m3u8' && !startPath && requestedStart !== null) {
      if (!/^\d{1,6}(?:\.\d{1,3})?$/.test(requestedStart)) return json(res, 400, { error: 'Timestamp inválido.' });
      if (Number(requestedStart) > 0) {
        res.writeHead(302, { Location: '/hls/' + token + '/at/' + Number(requestedStart).toFixed(3) + '/index.m3u8', 'Cache-Control': 'no-store' });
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
      if (!job || (file === 'index.m3u8' && req.method === 'GET' && job.ended && (job.cancelled || !job.ready || (job.endSent && Date.now() - job.touched >= sessionIdle)))) {
        let seekPairs = [];
        if (req.method === 'GET' && file === 'index.m3u8' && startPath) {
          for (const [key, previous] of [...playback]) {
            if (key === sessionKey || !(key === token || key.startsWith(token + '/at/')) ||
                previous.vod || previous.ended || previous.clients.size !== 1 || !previous.clients.has(clientKey)) continue;
            if (!seekPairs.length) seekPairs = previous.pairs.filter(pairAvailable);
            previous.cancelled = true;
            previous.controller.abort();
            clearInterval(previous.diskMonitor);
            previous.child?.kill();
            await previous.task;
          }
          if (res.destroyed) return;
          const existing = playback.get(sessionKey);
          if (existing && existing !== job) job = existing;
        }
        if (req.method === 'GET' && [...playback.values()].some(previous =>
          previous !== job && previous.clients.size === 1 && previous.clients.has(clientKey) &&
          (Date.now() - previous.touched >= sessionIdle || (previous.endSent && Date.now() - previous.touched >= sweepInterval)))) {
          await sweep(false, clientKey, sessionKey);
          job = playback.get(sessionKey);
        }
        if (!job || job.ended) {
          if (activeJobs >= maxStreams() || (!job && playback.size >= 12)) return json(res, 503, {});
          const previous = job;
          job = newJob(identity, seekPairs);
          playback.delete(sessionKey); // Refresh insertion order when an existing token starts a new session.
          playback.set(sessionKey, job);
          clearTimeout(previous?.idleTimer);
          if (previous?.directory) pendingCleanup.add(previous.directory);
        }
      }
      if (req.method === 'GET') job.clients.add(clientKey);
      if (['GET', 'HEAD'].includes(req.method)) touchJob(job);
      if (req.method === 'GET') {
        job.lastPlaybackGetAt = Date.now();
        pauseCardVocal();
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
      const deadline = Date.now() + 24000;
      while (!job.ready && !job.ended && !res.destroyed && Date.now() < deadline) await pause(200);
      if (res.destroyed) return;
      if (!job.ready && !job.ended) res.setHeader('Retry-After', '2');
      if (!job.ready) return json(res, job.ended ? 502 : 503, { error: 'Nenhuma combinação iniciou a reprodução.' });
      if (job.ended && !job.completed && !job.exhaustedWithoutProgress) {
        if (req.method === 'GET') job.endSent = true;
        return json(res, 502, { error: 'A reprodução foi interrompida antes do fim.' });
      }
      const subtitles = job.audioMode === 'all' && job.subtitleSource ? subtitleTracks(job.subtitleSource.source) : [];
      const audioGroup = job.renditions || [];
      if (file === 'index.m3u8' && req.method === 'GET' && !job.vod && !job.ended &&
          !job.eventPlaylist && !job.mediaSequence && requestURL.searchParams.get('event') === '1') {
        const { source, duration } = job.subtitleSource;
        const expected = source.size + duration * (1 + audioGroup.length) * 100000;
        const available = await availableHlsSpace(job.directory).catch(() => 0);
        // EVENT is append-only. Keep the sliding window when the beginning is gone or storage is insufficient.
        if (!job.mediaSequence && source.size > 0 && expected < (available - hlsDiskReserve) * 0.75) {
          job.eventPlaylist = true;
        }
      }
      if (file === 'index.m3u8' && (audioGroup.length || subtitles.length)) {
        const master = ['#EXTM3U', '#EXT-X-VERSION:3', ...audioGroup.map(({ language, name }, i) =>
          '#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="aud",NAME="' + name + '",LANGUAGE="' + language +
          '",DEFAULT=' + (i === 0 ? 'YES' : 'NO') + ',AUTOSELECT=YES,URI="audio-' + i + '.m3u8"'),
          ...subtitles.map(track =>
          '#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",NAME="' + subtitleName(track) + ' [' + track.index +
          ']",DEFAULT=NO,AUTOSELECT=NO,URI="sub-' + track.index + '.m3u8"'),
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
        return res.end(req.method === 'HEAD' ? undefined : vodPlaylist(job, rendition));
      }
      const output = audioPlaylist ? job.audioPlaylists?.[Number(audioPlaylist[1])] : job;
      if (!output) return json(res, 404, {});
      const ended = job.ended && (job.completed || job.exhaustedWithoutProgress);
      const playlist = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + output.target,
        ...(job.eventPlaylist ? ['#EXT-X-PLAYLIST-TYPE:EVENT'] : []),
        ...(!ended ? ['#EXT-X-START:TIME-OFFSET=0,PRECISE=YES'] : []),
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
      const track = job.audioMode === 'all' && media && subtitleTracks(media.source).find(item => item.index === Number(subtitle[1]));
      if (!track) return json(res, 404, {});
      if (['GET', 'HEAD'].includes(req.method)) touchJob(job);
      if (req.method === 'GET') {
        job.lastPlaybackGetAt = Date.now();
        pauseCardVocal();
      }
      const playlistRequest = subtitle[2] === 'm3u8';
      const duration = Math.max(0.001, media.duration - media.offset);
      let body;
      if (playlistRequest) {
        body = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + Math.ceil(duration),
          '#EXT-X-MEDIA-SEQUENCE:0', '#EXT-X-PLAYLIST-TYPE:VOD', '#EXTINF:' + duration.toFixed(3) + ',',
          'sub-' + track.index + '.vtt', '#EXT-X-ENDLIST', ''].join('\n');
      } else if (req.method !== 'HEAD') {
        media.subtitles ??= new Map();
        if (!media.subtitles.has(track.index)) {
          const extraction = (async () => {
            const signal = AbortSignal.timeout(65000);
            const source = await resolveMedia(media.source, AbortSignal.any([signal, AbortSignal.timeout(20000)]));
            const { stdout } = await exec(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-nostdin',
              ...mediaInput(source, media.offset), '-map', '0:' + track.index, '-c:s', 'webvtt', '-f', 'webvtt', 'pipe:1'],
            { signal, timeout: 45000, maxBuffer: 2 * 1024 * 1024, windowsHide: true });
            if (job.vod) return stdout;
            const result = await exec(ffprobe, ['-v', 'error', '-select_streams', 'v:0',
              '-show_entries', 'stream=start_time', '-of', 'json', join(job.directory, media.firstSegment)],
            { timeout: 5000, maxBuffer: 128 * 1024, windowsHide: true });
            const pts = Number(JSON.parse(result.stdout).streams?.[0]?.start_time);
            return Number.isFinite(pts) ? stdout.replace(/^WEBVTT[^\r\n]*\r?\n/, match =>
              match + 'X-TIMESTAMP-MAP=LOCAL:00:00:00.000,MPEGTS:' + Math.round(pts * 90000) + '\n') : stdout;
          })().catch(error => { media.subtitles.delete(track.index); throw error; });
          media.subtitles.set(track.index, extraction);
        }
        try { body = await media.subtitles.get(track.index); }
        catch { return json(res, 502, { error: 'Legenda indisponível.' }); }
      }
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
      touchJob(job);
      job.lastPlaybackGetAt = Date.now();
      pauseCardVocal();
      try { lease = await getVodChunk(job, rendition, index, file); }
      catch (error) {
        console.warn('[hls] segmento VOD indisponivel: %s', error.code || error.name);
        return json(res, 502, {});
      }
      if (!lease) { res.setHeader('Retry-After', '1'); return json(res, 503, {}); }
      if (res.destroyed) { lease.readers--; return; }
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
      job.lastPlaybackGetAt = job.touched;
      pauseCardVocal();
      trackEpisodePlayback(job);
      if (!job.vod) pruneWatchedSegments(job, file);
    }
    hlsReaders.set(directory, (hlsReaders.get(directory) || 0) + 1);
    res.once('close', () => {
      const remaining = hlsReaders.get(directory) - 1;
      if (remaining) hlsReaders.set(directory, remaining);
      else hlsReaders.delete(directory);
    });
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
    entry.pairs = await findSources('series', id, settings, 120000, false, undefined,
      { collectOnly: true, responses: entry.responses, signal: controller.signal });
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
    if (pairs.length) {
      entry.pairs = pairs;
      const search = searches.get(identifier);
      if (search?.prefetch === entry) search.result = Promise.resolve(pairs);
    }
    if (controller.signal.aborted) return;
    entry.probed = true;
    enqueueCardVocals(streamOptions(visiblePairs(entry.pairs, settings.profile)), 'series', identifier, false, true);
  }).catch(error => logRuntimeError('prefetch', error)).finally(() => {
    entry.retryAt = Date.now() + sessionIdle;
    episodeSondage = undefined;
  });
}

function touchJob(job) {
  job.touched = Date.now();
  if (job.idleTimer) job.idleTimer.refresh();
  else job.idleTimer = setTimeout(requestIdleSweep, sessionIdle).unref();
}

function sweep(manual = false, clientKey, keep) {
  if (sweeping) return manual || clientKey ? sweeping.then(() => sweep(manual, clientKey, keep)) : sweeping;
  sweeping = sweepInactive(manual, clientKey, keep).finally(() => { sweeping = undefined; });
  return sweeping;
}

async function sweepInactive(manual, clientKey, keep) {
    const now = Date.now();
    if (pruneProbeCache()) scheduleProbeCacheWrite();
    for (const [url, expires] of quarantined) if (expires <= now) quarantined.delete(url);
    for (const [id, entry] of searches) if (entry.expiry < now) searches.delete(id);
    for (const [id, entry] of episodePrefetches) if (entry.expiry <= now) episodePrefetches.delete(id);
    if (!manual && !clientKey) {
      runNextCardVocal();
      probePrefetchedEpisode();
    }
    for (const [id, job] of playback) {
      reapRetiredSegments(job, now);
      if (clientKey && (id === keep || job.clients.size !== 1 || !job.clients.has(clientKey))) continue;
      const idle = clientKey && job.endSent ? sweepInterval : sessionIdle;
      if (now - job.touched < idle || hlsReaders.has(job.directory)) continue;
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
      clearTimeout(job.idleTimer);
      clearInterval(job.diskMonitor);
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
      if (Number(name[1]) === process.pid) {
        pendingCleanup.add(join(directory, entry.name));
        continue;
      }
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
server.listen(port, () => console.log('Configuração: ' + localOrigin + '/configure\nRede: ' + lanOrigin));
