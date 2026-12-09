import http from 'node:http';
import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { execFile, spawn as nativeSpawn } from 'node:child_process';
import { inspect, promisify } from 'node:util';
import { readFile, writeFile, rename, mkdtemp, mkdir, open, readdir, rm, stat } from 'node:fs/promises';
import { createReadStream, existsSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { tmpdir, networkInterfaces } from 'node:os';
import { fileURLToPath } from 'node:url';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createInterface } from 'node:readline';

const root = fileURLToPath(new URL('.', import.meta.url));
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
function killChild(child) {
  if (!child) return;
  try { child.kill('SIGCONT'); } catch {}
  try { child.kill('SIGTERM'); } catch {}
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
    killChild(child);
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
const maxStreams = () => [2, 4, 6].includes(config.maxConcurrentStreams)
  ? config.maxConcurrentStreams
  : (Number.isFinite(envMaxJobs) && envMaxJobs >= 1 ? envMaxJobs : 4);
const maxPlaybackSessions = () => Math.max(maxStreams() * 4, 12);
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
const streamTimeoutMs = 15000;
const formatList = 'matroska,webm,mov,mp4,m4a,3gp,3g2,mj2,mpegts,mpeg,avi,flv,hls';
const playback = new Map();
const searches = new Map();
const quarantined = new Map();
const quarantineDuration = 12 * 60 * 60 * 1000;
let activeJobs = 0;
let activeProbes = 0;
let startedInBatch = 0;
const probeBatchSize = 4;
const probeBatchPause = 100;
const probeWaiters = new Set();
const pendingCleanup = new Set();
const hlsReaders = new Map();
let hlsUsageSample;
const minimumSessionIdle = 10 * 60 * 1000;
const configuredSessionIdle = Number(process.env.STREAMMUX_IDLE_MS);
const sessionIdle = Number.isFinite(configuredSessionIdle)
  ? Math.max(minimumSessionIdle, configuredSessionIdle) : minimumSessionIdle;
const sweepInterval = Math.min(15000, sessionIdle);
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

function flushProbeCache() {
  clearTimeout(probeCacheTimer);
  probeCacheTimer = undefined;
  const write = probeCacheWrite.then(async () => {
    const temporary = probeCachePath + '.' + process.pid + '.tmp';
    await writeFile(temporary, JSON.stringify([...probeCache]), { mode: 0o600 });
    await rename(temporary, probeCachePath);
  });
  probeCacheWrite = write.catch(error => console.warn('[sonda] cache: %s', error.code || error.name));
  return write;
}

function scheduleProbeCacheWrite() {
  probeCacheTimer ??= setTimeout(() => flushProbeCache().catch(() => {}), 500).unref();
}

try {
  if ((await stat(probeCachePath)).size > 12 * 1024 * 1024) throw new Error('cache muito grande');
  const entries = JSON.parse(await readFile(probeCachePath, 'utf8'));
  if (!Array.isArray(entries)) throw new Error('cache inválido');
  for (const [key, item] of entries.slice(-probeCacheLimit)) {
    if (/^[a-f0-9]{64}$/.test(key) && item?.v === 2 && Number.isFinite(item?.expires) &&
        Number.isFinite(item?.duration) && item.duration > 0 && Array.isArray(item.tracks)) probeCache.set(key, item);
  }
  if (pruneProbeCache() || entries.length !== probeCache.size) scheduleProbeCacheWrite();
} catch (error) {
  if (error.code !== 'ENOENT') console.warn('[sonda] cache ignorado: %s', error.code || error.message);
}

function probeCacheKey(stream) {
  return createHash('sha256').update(JSON.stringify([stream.url, Object.entries(stream.headers).sort()])).digest('hex');
}

const syncCachePath = join(dataDir, 'sync-cache.json');
const syncCacheTTL = 7 * 24 * 60 * 60 * 1000;
const syncCacheLimit = 1000;
const syncCache = new Map();
let syncCacheGeneration = 0;
let syncCacheTimer;
let syncCacheWrite = Promise.resolve();

function pruneSyncCache() {
  let changed = false;
  for (const [key, item] of syncCache) {
    if (item.expires > Date.now()) continue;
    syncCache.delete(key);
    changed = true;
  }
  return changed;
}

function flushSyncCache() {
  clearTimeout(syncCacheTimer);
  syncCacheTimer = undefined;
  const write = syncCacheWrite.then(async () => {
    const temporary = syncCachePath + '.' + process.pid + '.tmp';
    await writeFile(temporary, JSON.stringify([...syncCache]), { mode: 0o600 });
    await rename(temporary, syncCachePath);
  });
  syncCacheWrite = write.catch(error => console.warn('[sync] cache: %s', error.code || error.name));
  return write;
}

function scheduleSyncCacheWrite() {
  syncCacheTimer ??= setTimeout(() => flushSyncCache().catch(() => {}), 500).unref();
}

try {
  if ((await stat(syncCachePath)).size > 4 * 1024 * 1024) throw new Error('cache muito grande');
  const entries = JSON.parse(await readFile(syncCachePath, 'utf8'));
  if (!Array.isArray(entries)) throw new Error('cache inválido');
  for (const [key, item] of entries.slice(-syncCacheLimit)) {
    if (/^[a-f0-9]{64}$/.test(key) && Number.isFinite(item?.expires) &&
        Number.isFinite(item?.offset)) syncCache.set(key, item);
  }
  if (pruneSyncCache() || entries.length !== syncCache.size) scheduleSyncCacheWrite();
} catch (error) {
  if (error.code !== 'ENOENT') console.warn('[sync] cache ignorado: %s', error.code || error.message);
}

function syncCacheKey(pair) {
  return createHash('sha256').update(JSON.stringify([
    'voice-band-300-3000-v2', pair.video.source.url, pair.video.track.index, pair.audio.source.url, pair.audio.track.index
  ])).digest('hex');
}

function retainProbeTracks(tracks) {
  return tracks.filter(track => ['audio', 'video', 'subtitle'].includes(track.codec_type)).map(track => {
    const { index, codec_type, codec_name, profile, width, height, duration, color_transfer, avg_frame_rate,
      r_frame_rate, channels, channel_layout, sample_rate, tags, disposition, side_data_list } = track;
    return { index, codec_type, codec_name, profile, width, height, duration, color_transfer, avg_frame_rate,
      r_frame_rate, channels, channel_layout, sample_rate,
      tags: { language: tags?.language, title: tags?.title?.slice(0, 256), DURATION: tags?.DURATION, duration: tags?.duration },
      disposition: { attached_pic: disposition?.attached_pic, comment: disposition?.comment, default: disposition?.default, forced: disposition?.forced },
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
  return fetch(url, { method: 'GET', headers: addonHeaders, signal });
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

async function resolveMedia(source, signal) {
  let url = sourceURL(source.url);
  const timeout = AbortSignal.timeout(url.pathname.includes('/resolve/') ? 12000 : 4500);
  const requestSignal = signal ? AbortSignal.any([signal, timeout]) : timeout;
  let headers = mediaHeaders(source.headers);
  for (let hop = 0; hop <= 5; hop++) {
    const request = { method: 'GET', headers, redirect: 'manual', signal: requestSignal };
    const ranged = !/\.(?:m3u8|mpd)$/i.test(url.pathname);
    let response = await fetch(url, ranged ? { ...request, headers: { ...headers, range: 'bytes=0-1' } } : request);
    if (ranged && [400, 403, 416, 502].includes(response.status)) {
      await response.body?.cancel();
      response = await fetch(url, request);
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
    return { ...source, url: url.href, headers, httpSize: responseSize(response) };
  }
  throw new Error('Limite de redirecionamentos');
}

async function probe(stream, signal) {
  while (startedInBatch >= probeBatchSize) {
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
  startedInBatch++;
  try {
    return await inspectMedia(stream, signal);
  } finally {
    activeProbes--;
    if (activeProbes === 0) {
      startedInBatch = probeBatchSize;
      setTimeout(() => {
        startedInBatch = 0;
        for (const wake of probeWaiters) wake();
        probeWaiters.clear();
      }, probeBatchPause).unref();
    }
  }
}

function mediaHttpStatus(error) {
  return Number(/^HTTP (\d{3})$/.exec(error.message || '')?.[1] ||
    /(?:HTTP error|Server returned|HTTP\/\d(?:\.\d)?)\s+(\d{3})\b/i.exec(error.stderr || '')?.[1]) || 0;
}

function expireAudioLink(job, audio, error) {
  const status = mediaHttpStatus(error);
  if (![403, 410, 502].includes(status)) return false;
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

function immediateCacheLabel(label) {
  return torBoxLibrary(label) || /⚡|🌩️|\[(?:TB|TorBox)\s*\+?\]/iu.test(label);
}

function pendingDownload(stream, label) {
  const status = [stream.cached, stream.isCached, stream.behaviorHints?.cached, stream.behaviorHints?.isCached];
  return status.includes(false) ||
    /⏳|⌛|☁️|\b(?:uncached|not[ ._-]+cached|sem[ ._-]+cache|cache[ ._-]+miss|download(?:ing)?|queued|pending)\b|\[(?:TB|TorBox)-\]/iu.test(label);
}

function announcedCached(stream, label) {
  return !pendingDownload(stream, label) && (
    [stream.cached, stream.isCached, stream.behaviorHints?.cached, stream.behaviorHints?.isCached].includes(true) ||
    immediateCacheLabel(label) ||
    /🚀|\b(?:instant(?:âneo|aneo)?|cached|cache[ ._-]+hit|em[ ._-]+cache|pronto[ ._-]+para[ ._-]+baixar)\b/iu.test(label));
}

function additionalCachedVideo(stream, label, url) {
  return !pendingDownload(stream, label) && !/\[(?:RD|AD|PM|DL)\s*-\s*\]/i.test(label) &&
    !/\.torrent$/i.test(url.pathname) && /\[(?:RD|AD|PM|DL)\s*\+\s*\]/i.test(label);
}

function debridOrDownload(url) {
  return /(?:^|\.)(?:torbox\.app|real-debrid\.com|all-debrid\.com|alldebrid\.com|premiumize\.me)$/i.test(url.hostname) ||
    /(?:^|\/)(?:torbox|real-?debrid|all-?debrid|premiumize|debrid-?link|resolve|torrents?|magnet|download|debrid)(?:\/|$)|\.torrent$/i.test(url.pathname) ||
    /(?:^|[?&])(?:magnet|infohash|torrent|debrid|provider)=/i.test(url.search);
}

function audioReserve(stream, release, url) {
  return !pendingDownload(stream, release) && !stream.infoHash && !debridOrDownload(url);
}

async function inspectMedia(stream, signal) {
  signal?.throwIfAborted();
  const key = probeCacheKey(stream);
  const cached = probeCache.get(key);
  if (cached?.v === 2 && cached.expires > Date.now()) {
    const { duration, probedSize, httpSize, isPlaylist, tracks } = cached;
    return { ...stream, duration, size: probedSize || stream.size,
      displaySize: (isPlaylist ? 0 : probedSize || httpSize) || stream.size, tracks };
  }
  const generation = probeCacheGeneration;
  let media;
  try {
    media = await resolveMedia(stream, signal);
  } catch (error) {
    throw new Error('redirecionamento: ' + failureReason(error));
  }
  try {
    const { stdout } = await exec(ffprobe, ['-v', 'error', ...inputOptions(2000000, 2000000), ...tlsInputOptions(media.url), ...ffHeaders(media.headers),
    '-show_format', '-show_streams', '-of', 'json', media.url],
  { signal, timeout: Math.max(stream.size || 0, media.httpSize || 0) >= 8e9 ? 20000 : 15000, maxBuffer: 1024 * 1024, windowsHide: true });
    const data = JSON.parse(stdout);
    const probedSize = positiveSize(data.format?.size);
    const isPlaylist = data.format?.format_name === 'hls';
    const displaySize = (isPlaylist ? 0 : probedSize || media.httpSize) || stream.size;
    const duration = Number(data.format?.duration);
    const tracks = retainProbeTracks(data.streams || []);
    if (generation === probeCacheGeneration && duration > 0 && Number.isFinite(duration) && tracks.length) {
      probeCache.delete(key);
      probeCache.set(key, { v: 2, expires: Date.now() + probeCacheTTL, duration,
        probedSize, httpSize: media.httpSize, isPlaylist, tracks });
      if (probeCache.size > probeCacheLimit) probeCache.delete(probeCache.keys().next().value);
      scheduleProbeCacheWrite();
    }
    return { ...stream, duration, size: probedSize || stream.size, displaySize, tracks };
  } catch (error) {
    mediaLog('ffprobe', error.stderr || failureReason(error));
    throw new Error('FFprobe: ' + failureReason(error));
  }
}

function positiveSize(value) {
  const bytes = Number(value);
  return Number.isSafeInteger(bytes) && bytes > 0 ? bytes : 0;
}

function responseSize(response) {
  if (response.status === 206) {
    const range = /^bytes \d+-\d+\/(\d+)$/i.exec(response.headers.get('content-range') || '');
    return positiveSize(range?.[1]);
  }
  const encoding = response.headers.get('content-encoding');
  return response.status === 200 && (!encoding || encoding.toLowerCase() === 'identity')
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

function preferredSize(bytes) {
  if (bytes >= 4e9 && bytes <= 35e9) return 2;
  if (bytes > 60e9) return 0;
  return 1;
}

function videoWeight(bytes) {
  if (bytes >= 8e9) return 2;
  if (bytes > 0 && bytes < 4e9) return 0;
  return 1;
}

function heavyVideo(source) {
  return source.resolutionHint >= 1080 && videoWeight(source.size) === 2;
}

function isLarge(source) {
  return source.size >= 6e9;
}

function heavyFullHD(source) {
  return source.resolutionHint === 1080 && isLarge(source);
}

function lightFullHD(pair) {
  return videoTier(pair.video) === 1080 && videoWeight(pair.video.source.size) === 0;
}

const dubbedAudioHint = /\b(?:es[ ._-]?(?:419|lat)|latino|latam|spanish|espa[nñ]ol|castellano|english|ingles|original|eng)\b/iu;
const portugueseHint = /🇧🇷|\b(?:pt[ ._-]?br|dub(?:lad[oa]s?)?|dual|portugu[eê]s|portuguese|multi(?:[ ._-]?audio)?|brazil|brazuca|comando|bludv|mico[ ._-]?le[aã]o(?:dublado)?)\b/iu;

function selectProbeCandidates(batch, quota) {
  const ranked = [...batch].sort((a, b) =>
    preferredSize(b.size) - preferredSize(a.size) ||
    Number(portugueseHint.test(b.label) || dubbedAudioHint.test(b.label)) - Number(portugueseHint.test(a.label) || dubbedAudioHint.test(a.label)) ||
    b.size - a.size);
  const bySizeAndResolution = candidates => [2, 1, 0].flatMap(size =>
    mixResolutions(candidates.filter(source => preferredSize(source.size) === size)));
  const videos = [2, 1, 0].flatMap(weight =>
    bySizeAndResolution(ranked.filter(source => source.resolutionHint >= 1080 && videoWeight(source.size) === weight)))
    .slice(0, quota);
  const selected = new Set(videos);
  const audio = bySizeAndResolution(ranked.filter(source => !source.videoOnly && (portugueseHint.test(source.label) || dubbedAudioHint.test(source.label)) && !selected.has(source)))
    .slice(0, quota);
  if (!videos.length && !audio.length) return ranked.slice(0, quota);
  const queue = [];
  for (let index = 0; index < Math.max(videos.length, audio.length); index++) {
    if (videos[index]) queue.push(videos[index]);
    // Start both video tiers before filling the rest with audio candidates.
    if (index > 0 && audio[index - 1]) queue.push(audio[index - 1]);
  }
  if (audio.length >= videos.length && audio.length) queue.push(audio.at(-1));
  const excluded = new Set(queue);
  const lowerResolution = ranked.filter(source => source.resolutionHint < 1080 && !excluded.has(source));
  return queue.concat(lowerResolution).slice(0, quota * 2);
}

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

function compareVideo(a, b) {
  return videoQuality(b) - videoQuality(a) ||
    (b.source.size || 0) - (a.source.size || 0) ||
    b.track.width * b.track.height - a.track.width * a.track.height;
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

function normalizedVideoFilename(stream) {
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
    const normalized = name.replace(/\.[a-z0-9]+$/i, '').normalize('NFKC').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
    if (normalized.length >= 8 && !/^(?:video|stream|index|playlist|manifest|segment|file)(?: \d+)?$/.test(normalized)) return normalized;
  }
  return '';
}

function seriesIdentity(source) {
  const explicit = typeof source.filename === 'string' ? source.filename.split(/[\\/]/).at(-1) : '';
  const filename = explicit ? explicit.replace(/\.(?:mkv|mp4|m4v|mov|avi|webm|ts|m3u8)$/i, '')
    .normalize('NFKC').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim() : (source.seriesFilename || '');
  if (!filename) return null;
  const episode = /\b(?:s0*(\d{1,2})\s*e0*(\d{1,4})|0*(\d{1,2})x0*(\d{1,4}))\b/.exec(filename);
  const label = (episode ? filename.slice(0, episode.index) : filename.split(/\b(?:2160p|1080p|720p|480p|web dl|bluray|hevc|h264|x264)\b/)[0]).trim();
  const year = /\b(?:19\d{2}|20(?:0\d|1\d|2\d|3\d))\b/.exec(filename.split(/\b(?:2160p|1080p|720p|480p|web dl|bluray|hevc|h264|x264)\b/)[0])?.[0];
  const name = label.replace(/\b(?:19\d{2}|20(?:0\d|1\d|2\d|3\d))\b/g, '').trim().replace(/\s+/g, ' ');
  const sequel = /(?:^|\s)(?:0(\d)|(?:adventure|season|part|series|temporada)\s+(\d{1,2}))$/.exec(name);
  return { name, year, sequel: sequel ? Number(sequel[1] || sequel[2]) : null,
    season: episode ? Number(episode[1] || episode[3]) : null, number: episode ? Number(episode[2] || episode[4]) : null };
}

function compatibleSeries(video, audio) {
  if (video.source === audio.source) return true;
  const a = seriesIdentity(video.source), b = seriesIdentity(audio.source);
  if (!a || !b) return true;
  if (a.year && b.year && a.year !== b.year) return false;
  if (a.season !== null && b.season !== null && (a.season !== b.season || a.number !== b.number)) return false;
  if (a.sequel !== null && b.sequel !== null && a.sequel !== b.sequel) return false;
  if ((a.sequel !== null || b.sequel !== null) && a.name && b.name && a.name !== b.name &&
      (a.name.startsWith(b.name + ' ') || b.name.startsWith(a.name + ' '))) return false;
  return true;
}

function rank(sources, language, type) {
  const videos = sources.filter(source => source.cachedDebridVideo ?? !source.audioReserve).flatMap(source => source.tracks.filter(track =>
    track.codec_type === 'video' && !track.disposition?.attached_pic &&
    supportedVideoCodec(track) && !advertised4KDolbyVisionOnly(source.release || source.label, resolution(track))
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
  return videos.flatMap(video => audios.map(audio => ({
    video, audio, duration: duration(video), difference: Math.abs(duration(audio) - duration(video))
  })).filter(pair => pair.duration > 0 && duration(pair.audio) > 0 && pair.difference <= 8 &&
    compatibleFrameRates(pair.video, pair.audio) && (type !== 'series' || compatibleSeries(pair.video, pair.audio))))
    .sort((a, b) => Number(b.difference <= 1) - Number(a.difference <= 1) ||
      videoTier(b.video) - videoTier(a.video) ||
      (videoTier(a.video) === 2160 ? colorPreference(b.video.source.release || b.video.source.label, b.video.track) -
        colorPreference(a.video.source.release || a.video.source.label, a.video.track) ||
        Number(!!b.video.source.directVideo) - Number(!!a.video.source.directVideo) : 0) ||
      (videoTier(a.video) >= 1080 ? videoWeight(b.video.source.size) - videoWeight(a.video.source.size) : 0) ||
      b.audio.priority - a.audio.priority ||
      a.difference - b.difference || compareVideo(a.video, b.video) ||
      Math.min(b.audio.track.channels || 0, 6) - Math.min(a.audio.track.channels || 0, 6) ||
      Number(b.audio.source === b.video.source) - Number(a.audio.source === a.video.source));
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

function qualityLimits(profile) {
  const perQuality = profile?.maxPerQuality;
  if (![2, 3, 4, 5, 6].includes(perQuality)) return { ultra: 2, fullHD: 1 };
  return { ultra: perQuality, fullHD: perQuality };
}

function sameVideoFile(a, b) {
  const left = a.video.source;
  const right = b.video.source;
  const leftSize = left.displaySize || left.size;
  const rightSize = right.displaySize || right.size;
  if (left.infoHash && right.infoHash && left.infoHash === right.infoHash) return true;
  if (leftSize > 0 && rightSize > 0) return leftSize === rightSize;
  return a.duration > 0 && a.duration === b.duration;
}

function streamOptions(pairs, profile = config.profile) {
  const limits = qualityLimits(profile);
  const seen = new Set();
  const ultra = [];
  const fullHD = [];
  for (const pair of pairs) {
    if (!pairAvailable(pair)) continue;
    const tier = videoTier(pair.video);
    if ((tier !== 2160 && tier !== 1080) ||
        (tier === 2160 && ultra.length >= limits.ultra) ||
        (tier === 1080 && fullHD.length >= limits.fullHD)) continue;
    const list = tier === 2160 ? ultra : fullHD;
    if (list.some(option => sameVideoFile(option.pair, pair))) continue;
    const videoKey = videoFingerprint(pair.video);
    if (seen.has(videoKey)) continue;
    seen.add(videoKey);
    list.push({ pair, tier, videoKey, ordinal: list.length });
    if (ultra.length >= limits.ultra && fullHD.length >= limits.fullHD) break;
  }
  return [...ultra, ...fullHD];
}

function playbackPairs(pairs, identity) {
  const available = pairs.filter(pair => pairAvailable(pair) &&
    audioPriority(pair.audio.track, identity.audioMode || selectedAudioMode(config)) > 0 &&
    [1080, 2160].includes(videoTier(pair.video)));
  if (identity.tier === undefined) return selectFallback(available);
  const sameTier = available.filter(pair => videoTier(pair.video) === identity.tier);
  const first = sameTier.find(pair => videoFingerprint(pair.video) === identity.videoKey);
  const options = streamOptions(available, config.profile).filter(option =>
    identity.tier === 2160 || option.tier === identity.tier);
  const ordered = [first, ...options.map(option => option.pair), ...sameTier].filter(Boolean);
  return selectFallback([...new Set(ordered)]);
}

function addonRole(host) {
  if (/^fenixflix(?:[.-]|$)/i.test(host)) return 'fenix';
  if (/^froststream(?:[.-]|$)/i.test(host)) return 'froststream';
  if (host === 'torrentio.strem.fun' || /^torrentio(?:[.-]|$)/i.test(host)) return 'torrentio';
  if (/^comet(?:[.-]|$)/i.test(host)) return 'comet';
  if (/^meteor/i.test(host)) return 'meteor';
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

async function findSources(type, id, settings, budget = 9500, early = true, onProgress) {
  const started = Date.now();
  const deadline = AbortSignal.timeout(budget);
  const controller = new AbortController();
  const seen = new Set();
  const queues = settings.addons.map(configuredManifest => {
    const host = new URL(manifestURL(configuredManifest)).hostname;
    return { host, role: addonRole(host), pending: [], loaded: false, probed: false };
  });
  const verified = [];
  let active = 0;
  let received = 0;
  const failures = new Map();
  let rejectedCache = 0;
  let upstreamCount = 0;

  let settled = false;
  let drainingHeavy = false;
  let largeStarted = 0;
  let heavyFullHDStarted = 0;
  const largeLimit = 3;
  await new Promise(resolve => {
    const finish = () => { settled = true; resolve(); };
    deadline.addEventListener('abort', () => {
      if (!early) { finish(); return; }
      drainingHeavy = true;
      pump();
    }, { once: true });
    function pump() {
      if (settled || active) return;
      const direct = queues.filter(queue => queue.role !== 'proxy');
      const awaitingLibrary = queues.some(queue => queue.role === 'proxy' && !queue.loaded);
      const largeBatchLimit = awaitingLibrary ? largeLimit - 2 : largeLimit;
      const budgetAvailable = (stream, limit) => heavyFullHD(stream)
        ? heavyFullHDStarted < largeLimit : stream.audioReserve || !isLarge(stream) || largeStarted < limit;
      for (const queue of queues) queue.pending = queue.pending.filter(stream => !isQuarantined(stream.url) &&
        (!drainingHeavy || heavyFullHD(stream)) &&
        (!queue.probed || budgetAvailable(stream, largeLimit)));
      const available = direct.some(queue => queue.pending.some(stream => !stream.audioReserve) || !queue.loaded) ? direct : queues;
      const primary = queues.flatMap(queue => queue.pending.filter(stream => !stream.audioReserve));
      const hasVerifiedAudio = verified.some(source =>
        source.tracks.some(track => track.codec_type === 'audio' && audioPriority(track, settings.language) >= 4));
      const reserveAllowed = !hasVerifiedAudio || (!primary.length && upstreamCount === queues.length &&
        !rank(verified, settings.language, type).some(pair => [1080, 2160].includes(videoTier(pair.video))));
      const candidates = queues.flatMap(queue => queue.pending
        .filter(stream => !isQuarantined(stream.url) && (stream.audioReserve ? reserveAllowed : (!queue.probed || available.includes(queue) || stream.cachePriority || heavyVideo(stream) || heavyFullHD(stream))))
        .map(stream => ({ queue, stream })));
      const readyCandidates = candidates.filter(({ stream }) => budgetAvailable(stream, largeBatchLimit));
      const priority = readyCandidates.filter(({ stream }) => stream.cachePriority)
        .sort((a, b) => b.stream.cachePriority - a.stream.cachePriority ||
          b.stream.resolutionHint - a.stream.resolutionHint ||
          (a.stream.resolutionHint === 2160 ? colorPreference(b.stream.release) - colorPreference(a.stream.release) : 0) ||
          b.stream.size - a.stream.size);
      const library = priority.filter(({ stream }) => stream.libraryPriority);
      const heavyCandidates = readyCandidates.filter(({ stream }) => heavyVideo(stream));
      if (!candidates.length) {
        if (upstreamCount === settings.addons.length) finish();
        return;
      }
      const audio = readyCandidates.find(({ stream }) => stream.preferredAudio);
      const reserveAudios = hasVerifiedAudio ? [] : readyCandidates.filter(({ stream }) => stream.audioReserve).slice(0, 2);
      const video = heavyCandidates.find(({ stream }) => stream !== audio?.stream) ||
        readyCandidates.find(({ stream }) => stream.preferredVideo && stream !== audio?.stream);
      const awaitingAudio = !audio && direct.some(queue => !queue.loaded && ['fenix', 'froststream', 'torrentio'].includes(queue.role));
      const awaitingVideo = !video && direct.some(queue => !queue.loaded && ['comet', 'torrentio', 'meteor'].includes(queue.role));
      const direct4K = readyCandidates.find(({ stream }) => stream.directVideo && stream.resolutionHint === 2160);
      const fullHD = readyCandidates.find(({ stream }) => heavyFullHD(stream)) ||
        readyCandidates.find(({ stream }) => stream.resolutionHint === 1080);
      const fastFullHD = drainingHeavy ? undefined : readyCandidates.find(({ stream }) =>
        stream.resolutionHint === 1080 && !isLarge(stream));
      const cachedAudio = readyCandidates.filter(({ stream }) => stream.preferredAudio && !stream.audioReserve);
      const uncheckedSource = candidates.find(({ queue, stream }) => !queue.probed && stream.preferredAudio) ||
        candidates.find(({ queue }) => !queue.probed);
      const ordered = new Set([uncheckedSource, ...cachedAudio, ...library, ...reserveAudios, ...priority, audio, fastFullHD, direct4K, fullHD, video, ...heavyCandidates, ...readyCandidates]
        .filter(Boolean));
      const batch = [];
      const slots = awaitingAudio || awaitingVideo ? 1 : probeBatchSize;
      for (const candidate of ordered) {
        if (batch.length >= slots) break;
        if (!budgetAvailable(candidate.stream, largeBatchLimit) && candidate.queue.probed) continue;
        candidate.queue.probed = true;
        if (heavyFullHD(candidate.stream)) heavyFullHDStarted++;
        else if (!candidate.stream.audioReserve && isLarge(candidate.stream)) largeStarted++;
        batch.push(candidate);
      }
      const pendingLibrary = new Set(batch.map(({ stream }) => stream).filter(stream => stream.libraryPriority));
      const pendingHeavy = new Set(batch.map(({ stream }) => stream).filter(heavyFullHD));
      const pendingPreferred = new Set(batch.map(({ stream }) => stream).filter(stream =>
        stream.resolutionHint === 1080 || (stream.directVideo && stream.resolutionHint === 2160)));
      const pending4K = new Set(batch.map(({ stream }) => stream).filter(stream => stream.resolutionHint === 2160));
      for (const { queue, stream } of batch) {
        queue.pending.splice(queue.pending.indexOf(stream), 1);
        active++;
        probe(stream, controller.signal)
          .then(result => {
            if (settled) return;
            verified.push(result);
          }, error => {
            if (settled) return;
            const reason = error.message;
            failures.set(reason, (failures.get(reason) || 0) + 1);
            console.warn('[sonda] %s %s addon=%s mídia=%s ref=%s %s',
              type, id, queue.host, new URL(stream.url).hostname,
              createHash('sha256').update(stream.url).digest('hex').slice(0, 12), reason);
          })
          .finally(() => {
            active--;
            pending4K.delete(stream);
            pendingHeavy.delete(stream);
            pendingLibrary.delete(stream);
            pendingPreferred.delete(stream);
            if (settled) return;
            if (early) {
              const pairs = rank(verified, settings.language, type);
              const best = pairs[0];
              if (best) {
                const waitingForHeavy = upstreamCount < queues.length || pendingHeavy.size > 0 ||
                  queues.some(queue => queue.pending.some(heavyFullHD));
                const limits = qualityLimits(settings.profile);
                const targetCount = settings.profile?.mode === '4k' ? limits.ultra
                  : settings.profile?.mode === '1080p' ? limits.fullHD
                  : limits.ultra + limits.fullHD;
                const needFullHD = settings.profile?.mode !== '4k';
                const need4K = settings.profile?.mode !== '1080p';
                const options = streamOptions(visiblePairs(pairs, settings.profile), settings.profile);
                const fullHD = options.find(option => option.tier === 1080);
                const onlyProxy4K = need4K && options.some(option => option.tier === 2160 && !option.pair.video.source.directVideo);
                const preferredQueued = queues.some(queue => queue.pending.some(stream =>
                  (needFullHD && !fullHD && stream.resolutionHint === 1080) ||
                  (onlyProxy4K && stream.directVideo && stream.resolutionHint === 2160)));
                const waitingForPreferred = ((needFullHD && !fullHD) || onlyProxy4K) &&
                  (upstreamCount < queues.length || pendingPreferred.size > 0 || preferredQueued);
                onProgress?.(pairs);
                const waitingFor4K = need4K && videoTier(best.video) === 1080 && pending4K.size > 0;
                const waitingForLibrary = awaitingLibrary || pendingLibrary.size > 0 ||
                  queues.some(queue => queue.pending.some(stream => stream.libraryPriority &&
                    budgetAvailable(stream, largeLimit)));
                const waitingForAddonProbe = queues.some(queue => !queue.loaded || (!queue.probed && queue.pending.length));
                if (!waitingForAddonProbe && !waitingForLibrary && !waitingFor4K && !waitingForPreferred && !(waitingForHeavy && fullHD && lightFullHD(fullHD.pair)) &&
                    options.length >= targetCount && upstreamCount === queues.length && !active &&
                    !queues.some(queue => queue.pending.some(candidate => candidate.audioReserve || candidate.preferredAudio))) finish();
              }
            }
            pump();
          });
      }
    }

    for (const [index, configuredManifest] of settings.addons.entries()) {
      const queue = queues[index];
      const url = sourceURL(manifestURL(configuredManifest));
      url.pathname = url.pathname.replace(/manifest\.json$/, 'stream/' + type + '/' + encodeURIComponent(id) + '.json');
      const addonStarted = Date.now();
      upstream(url, deadline)
        .then(data => {
          const streams = Array.isArray(data.streams) ? data.streams : [];
          received += streams.length;
          const batch = [];
          for (const stream of streams) {
            if (!stream?.url || isQuarantined(stream.url)) continue;
            const label = [stream.name, stream.title, stream.description].join(' ');
            const filename = stream.behaviorHints?.filename || '';
            const release = label + ' ' + filename;
            const tier = resolutionHint(release);
            if (advertised4KAvc(release, tier) || advertised4KDolbyVisionOnly(release, tier)) continue;
            if (/\bvc[\s._-]*1\b/i.test(label + ' ' + filename)) continue;
            try {
              const parsedURL = sourceURL(stream.url);
              const url = parsedURL.href;
              const cached = announcedCached(stream, release);
              const reserve = !cached && audioReserve(stream, release, parsedURL);
              const otherDebridVideo = additionalCachedVideo(stream, release, parsedURL);
              if (!cached && !reserve && !otherDebridVideo) { rejectedCache++; continue; }
              const videoOnly = otherDebridVideo && !cached && !reserve;
              const cachedDebridVideo = otherDebridVideo || (cached && (
                /\[(?:TB|TorBox)\s*(?:\+|⚡|🌩️)?\]|\btorbox\b/iu.test(release) ||
                /(?:^|\.)torbox\.app$/i.test(parsedURL.hostname) ||
                /(?:^|\/)torbox(?:\/|$)/i.test(parsedURL.pathname)));

              if (isQuarantined(url)) continue;
              const headers = inputHeaders(stream);
              const identity = JSON.stringify([url, headers]);
              if (seen.has(identity)) continue;
              seen.add(identity);
              batch.push({ url, headers, label, release,
                seriesFilename: normalizedVideoFilename({ url, filename, title: stream.title, description: stream.description }),
                filename: typeof filename === 'string' ? filename : '', audioReserve: reserve, cachedDebridVideo, videoOnly,
                addonHost: queue.host, addonManifest: configuredManifest,
                size: advertisedSize(stream, label) || displaySizeFromAddon(label),
                resolutionHint: tier,
                libraryPriority: queue.role === 'proxy' && torBoxLibrary(release),
                cachePriority: torBoxLibrary(release) ? 2 : Number(immediateCacheLabel(release)),
                infoHash: typeof stream.infoHash === 'string' ? stream.infoHash.trim().toLowerCase() : '',
                preferredAudio: !videoOnly && (reserve || ['fenix', 'froststream'].includes(queue.role) || portugueseHint.test(release) || dubbedAudioHint.test(release)),
                directVideo: ['torrentio', 'comet', 'meteor'].includes(queue.role) && addonRole(new URL(url).hostname) !== 'proxy',
                preferredVideo: ['torrentio', 'comet', 'meteor'].includes(queue.role) &&
                  resolutionHint(label + ' ' + filename) >= 1080 });
            } catch { /* Invalid stream URL. */ }
          }
          const limits = qualityLimits(settings.profile);
          const total = settings.candidateQuota ?? Math.max(15, queues.length * Math.max(3, Math.max(limits.ultra, limits.fullHD) + 1));
          const quota = Math.floor(total / queues.length) + Number(index < total % queues.length);
          const audioHint = stream => {
            const text = stream.release.normalize('NFD').replace(/\p{Diacritic}/gu, '');
            if (settings.language === 'pt-BR' && /\b(?:pt[ ._-]?br|portugues|brazil|brasil|dublad[oa]|dual|nacional)\b/i.test(text)) return 2;
            return Number(stream.preferredAudio);
          };
          const audioFirst = (a, b) => audioHint(b) - audioHint(a);
          const reserves = batch.filter(stream => stream.audioReserve).sort(audioFirst).slice(0, Math.max(1, quota));
          const primary = batch.filter(stream => !stream.audioReserve);
          queue.pending = selectProbeCandidates(primary, quota);
          const preferredAudio = [...primary].sort(audioFirst);
          const limited = [...new Set([...queue.pending.filter(heavyVideo), ...preferredAudio.slice(0, quota),
            ...queue.pending].filter(Boolean))].slice(0, quota * 2);
          const extraFullHD = early ? primary.filter(heavyFullHD).sort((a, b) => b.size - a.size) : [];
          const immediate = primary.filter(stream => stream.cachePriority)
            .sort((a, b) => b.cachePriority - a.cachePriority ||
              b.resolutionHint - a.resolutionHint || b.size - a.size)
            .slice(0, quota * 2);
          const library = primary.filter(stream => stream.libraryPriority);
          const addonAudio = [...reserves, ...preferredAudio].sort(audioFirst)[0];
          queue.pending = [...new Set([addonAudio, preferredAudio[0], ...library, ...extraFullHD, ...immediate, ...limited, ...reserves].filter(Boolean))];
          console.log('[addon] %s HTTP 200: %d resultados, %d URLs novas, %d selecionadas, %d ms',
            url.hostname, streams.length, batch.length, queue.pending.length, Date.now() - addonStarted);
        })
        .catch(error => {
          logAddonError(url.hostname, 'consulta ou seleção', error);
          const code = String(error.cause?.code || error.cause?.errors?.[0]?.code || '');
          console.warn('[addon] %s: %s%s em %d ms', url.hostname, error.name,
            /^[A-Z][A-Z0-9_]*$/.test(code) ? ' ' + code : '', Date.now() - addonStarted);
        })
        .finally(() => { queue.loaded = true; upstreamCount++; pump(); });
    }
    if (!settings.addons.length) resolve();
  });
  controller.abort();
  let pairs = rank(verified, settings.language, type);
  if (settings.vodM3u && !deadline.aborted &&
      !pairs.some(pair => [1080, 2160].includes(videoTier(pair.video))) &&
      verified.some(source => source.cachedDebridVideo && source.tracks.some(track =>
        track.codec_type === 'video' && [1080, 2160].includes(resolution(track)) && supportedVideoCodec(track)))) {
    const audio = await vodAudio(type, id, settings, deadline);
    if (audio.length) {
      pairs = rank([...verified, ...audio], settings.language, type);
      onProgress?.(pairs);
    }
  }
  console.log('[busca] %s %s: %d resultados, %d sem cache confirmado, %d sondados, %d pendentes ao encerrar, %d pares, %d ms; falhas: %s',
    type, id, received, rejectedCache, verified.length, active, pairs.length, Date.now() - started,
    JSON.stringify(Object.fromEntries(failures)));
  return pairs;
}

const pause = ms => new Promise(resolve => setTimeout(resolve, ms));

function mediaInput(source, offset) {
  const remote = /^https?:\/\//i.test(source.url);
  const reconnect = remote ? [
    '-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_at_eof', '0', '-reconnect_delay_max', '5'
  ] : [];
  return [...inputOptions(1000000, 1000000, remote ? 15000000 : 10000000), ...reconnect,
    ...tlsInputOptions(source.url), ...ffHeaders(source.headers), '-fflags', '+genpts',
    '-ss', offset.toFixed(3), '-i', source.url];
}

const vodSegmentSeconds = 6;
const vodTargetDuration = 12;
const vodLookaheadSegments = 12;
const vodResumeThreshold = 8;
const vodRetainWindow = 40;

const syncSampleRate = 8000;
const syncEnvelopeBin = 80; // 100 Hz (10 ms)
let syncAnalysisTail = Promise.resolve();

function normalizedAudioLang(track) {
  const tag = String(track.tags?.language || '').toLowerCase().trim();
  const title = String(track.tags?.title || '').toLowerCase().normalize('NFD').replace(/\p{Diacritic}/gu, '');
  if (/^(?:por|pob|pb|pt|pt-br|pt-pt|portuguese)$/.test(tag) || /portugu|brazil|brasil/.test(title)) return 'pt';
  if (/^(?:eng|en|en-us|en-gb)$/.test(tag) || /\b(?:english|ingles|vo)\b/.test(title)) return 'en';
  if (/^(?:spa|es|es-419|es-es)$/.test(tag) || /\b(?:spanish|espanol|castellano)\b/.test(title)) return 'es';
  if (/^(?:fre|fra|fr)$/.test(tag) || /\b(?:french|francais|frances|vfi|vf2|vff)\b/.test(title)) return 'fr';
  if (/^(?:ger|deu|de)$/.test(tag) || /\b(?:german|deutsch|alemao)\b/.test(title)) return 'de';
  if (/^(?:ita|it)$/.test(tag) || /\b(?:italian|italiano)\b/.test(title)) return 'it';
  if (/^(?:jpn|ja)$/.test(tag) || /\b(?:japanese|japones)\b/.test(title)) return 'ja';
  if (/^(?:rus|ru)$/.test(tag) || /\b(?:russian|russo)\b/.test(title)) return 'ru';
  if (/^(?:kor|ko)$/.test(tag)) return 'ko';
  if (/^(?:chi|zho|zh)$/.test(tag)) return 'zh';
  return tag && tag !== 'und' ? tag.slice(0, 2) : '';
}

function isUsableReferenceTrack(track) {
  if (track.codec_type !== 'audio' || track.disposition?.comment) return false;
  const title = String(track.tags?.title || '').toLowerCase().normalize('NFD').replace(/\p{Diacritic}/gu, '');
  return !/commentary|comentario|audiodescri/.test(title) && normalizedAudioLang(track) !== 'pt';
}

function referenceTrackPair(videoSource, audioSource) {
  const vTracks = (videoSource.tracks || []).filter(isUsableReferenceTrack);
  const aTracks = (audioSource.tracks || []).filter(isUsableReferenceTrack);
  if (!vTracks.length || !aTracks.length) return null;
  const preferOrder = ['en', 'es', 'fr', 'ja', 'de', 'it', 'ko', 'zh', 'ru'];
  for (const lang of preferOrder) {
    const vt = vTracks.find(t => normalizedAudioLang(t) === lang);
    const at = aTracks.find(t => normalizedAudioLang(t) === lang);
    if (vt && at) return { videoTrack: vt.index, audioTrack: at.index, lang };
  }
  for (const vt of vTracks) {
    const lang = normalizedAudioLang(vt);
    if (!lang) continue;
    const at = aTracks.find(t => normalizedAudioLang(t) === lang);
    if (at) return { videoTrack: vt.index, audioTrack: at.index, lang };
  }
  const vtUnd = vTracks.find(t => !normalizedAudioLang(t)) || vTracks[0];
  const atUnd = aTracks.find(t => !normalizedAudioLang(t)) || aTracks[0];
  return !normalizedAudioLang(vtUnd) || !normalizedAudioLang(atUnd)
    ? { videoTrack: vtUnd.index, audioTrack: atUnd.index, lang: normalizedAudioLang(vtUnd) || normalizedAudioLang(atUnd) || 'und' }
    : null;
}

async function pcmEnvelope(source, trackIndex, ss, duration, signal) {
  const { stdout } = await exec(ffmpeg, [
    '-hide_banner', '-loglevel', 'error',
    ...inputOptions(1000000, 1000000, 8000000), ...tlsInputOptions(source.url), ...ffHeaders(source.headers),
    '-ss', ss.toFixed(3), '-t', duration.toFixed(3), '-i', source.url,
    '-vn', '-sn', '-dn', '-map', '0:' + trackIndex,
    '-af', 'highpass=f=300,lowpass=f=3000,aresample=' + syncSampleRate,
    '-ac', '1', '-ar', String(syncSampleRate), '-f', 'f32le', 'pipe:1'
  ], { signal, timeout: 8000, encoding: 'buffer', maxBuffer: 4 * 1024 * 1024, windowsHide: true });
  const pcm = new Float32Array(stdout.buffer, stdout.byteOffset, Math.floor(stdout.byteLength / 4));
  const env = new Float32Array(Math.floor(pcm.length / syncEnvelopeBin));
  for (let i = 0; i < env.length; i++) {
    let sum = 0;
    const base = i * syncEnvelopeBin;
    for (let j = 0; j < syncEnvelopeBin; j++) sum += Math.abs(pcm[base + j]);
    env[i] = sum / syncEnvelopeBin;
  }
  return env;
}

function correlateEnvelopes(vEnv, aEnv, aStart, probeTime) {
  if (!vEnv.length || aEnv.length <= vEnv.length) return null;
  let vMean = 0;
  for (let i = 0; i < vEnv.length; i++) vMean += vEnv[i];
  vMean /= vEnv.length;
  let vNorm = 0;
  const vZero = new Float32Array(vEnv.length);
  for (let i = 0; i < vEnv.length; i++) {
    const val = vEnv[i] - vMean;
    vZero[i] = val;
    vNorm += val * val;
  }
  vNorm = Math.sqrt(vNorm);
  if (vNorm < 1e-6) return null;

  const maxLag = aEnv.length - vEnv.length;
  const scores = new Float32Array(maxLag + 1);
  let bestLag = 0;
  let bestScore = -1;
  for (let lag = 0; lag <= maxLag; lag++) {
    let aMean = 0;
    for (let i = 0; i < vEnv.length; i++) aMean += aEnv[lag + i];
    aMean /= vEnv.length;
    let dot = 0;
    let aNorm = 0;
    for (let i = 0; i < vEnv.length; i++) {
      const ax = aEnv[lag + i] - aMean;
      dot += vZero[i] * ax;
      aNorm += ax * ax;
    }
    const score = aNorm > 1e-9 ? dot / (vNorm * Math.sqrt(aNorm)) : 0;
    scores[lag] = score;
    if (score > bestScore) { bestScore = score; bestLag = lag; }
  }
  let secondScore = -1;
  for (let lag = 0; lag <= maxLag; lag++) {
    if (Math.abs(lag - bestLag) >= 20 && scores[lag] > secondScore) secondScore = scores[lag];
  }
  const offsetSec = (aStart + (bestLag * syncEnvelopeBin) / syncSampleRate) - probeTime;
  return { offsetSec, score: bestScore, margin: bestScore - secondScore };
}

async function detectAutoSyncOffset(pair, signal) {
  if (!pair || pair.video.source === pair.audio.source) return 0;
  const cacheKey = syncCacheKey(pair);
  const cached = syncCache.get(cacheKey);
  if (cached && cached.expires > Date.now()) return cached.offset;

  const refTracks = referenceTrackPair(pair.video.source, pair.audio.source);
  if (!refTracks) return 0;

  const run = syncAnalysisTail.then(async () => {
    if (signal?.aborted) return 0;
    const cachedAgain = syncCache.get(cacheKey);
    if (cachedAgain && cachedAgain.expires > Date.now()) return cachedAgain.offset;
    const generation = syncCacheGeneration;
    const started = Date.now();
    try {
      const [remoteVideo, remoteAudio] = await Promise.all([
        resolveMedia(pair.video.source, signal),
        resolveMedia(pair.audio.source, signal)
      ]);
      const dur = pair.duration || 0;
      if (dur < 90) return 0;
      const radius = Math.min(20, Math.max(12, Math.ceil(pair.difference || 0) + 8));
      const probeTimes = [Math.min(240, Math.max(45, Math.round(dur * 0.15)))];
      if (dur >= 360) probeTimes.push(Math.round(dur * 0.5));

      for (const probeTime of probeTimes) {
        signal?.throwIfAborted();
        const aStart = Math.max(0, probeTime - radius);
        const aDur = (probeTime - aStart) + 25 + radius;
        const [vEnv, aEnv] = await Promise.all([
          pcmEnvelope(remoteVideo, refTracks.videoTrack, probeTime, 25, signal),
          pcmEnvelope(remoteAudio, refTracks.audioTrack, aStart, aDur, signal)
        ]);
        const match = correlateEnvelopes(vEnv, aEnv, aStart, probeTime);
        if (!match || match.score < 0.70 || match.margin < 0.025) continue;
        const rawOffset = -match.offsetSec;
        const autoOffset = Math.abs(rawOffset) < 0.08 ? 0 : Math.round(rawOffset * 1000) / 1000;
        if (generation === syncCacheGeneration) {
          syncCache.delete(cacheKey);
          syncCache.set(cacheKey, { offset: autoOffset, score: Number(match.score.toFixed(4)), expires: Date.now() + syncCacheTTL });
          if (syncCache.size > syncCacheLimit) syncCache.delete(syncCache.keys().next().value);
          scheduleSyncCacheWrite();
        }
        console.log('[sync] trilha "%s" alinhada: %s%s s (score %s, %d ms)',
          refTracks.lang, autoOffset > 0 ? '+' : '', autoOffset.toFixed(3), match.score.toFixed(3), Date.now() - started);
        return autoOffset;
      }
      if (generation === syncCacheGeneration) {
        syncCache.delete(cacheKey);
        syncCache.set(cacheKey, { offset: 0, score: 0, expires: Date.now() + 3600000 });
        if (syncCache.size > syncCacheLimit) syncCache.delete(syncCache.keys().next().value);
        scheduleSyncCacheWrite();
      }
      return 0;
    } catch (error) {
      if (!signal?.aborted) console.warn('[sync] falha ao alinhar (%s): %s', refTracks.lang, failureReason(error));
      return 0;
    }
  });
  syncAnalysisTail = run.catch(() => 0);
  return run;
}

async function probeSeekKeyframe(source, offset, signal) {
  try {
    const { stdout } = await exec(ffprobe, [
      '-v', 'error', ...inputOptions(1000000, 1000000, 6000000), ...tlsInputOptions(source.url), ...ffHeaders(source.headers),
      '-select_streams', 'v:0', '-read_intervals', offset.toFixed(3) + '%+#1',
      '-show_entries', 'packet=pts_time', '-of', 'csv=p=0', source.url
    ], { signal, timeout: 4500, windowsHide: true });
    const pts = Number(String(stdout).trim().split(/[,\s]+/)[0]);
    return Number.isFinite(pts) && pts >= 0 && Math.abs(pts - offset) <= 30 ? pts : offset;
  } catch {
    return offset;
  }
}

async function prepareAudio(job, audio, startOffset = 0, workerSignal, copyts = false) {
  const key = createHash('sha256').update(JSON.stringify([
    audio.source.url, audio.source.headers, audio.track.index, startOffset, copyts
  ])).digest('hex').slice(0, 24);
  const cached = job.localAudio.get(key);
  if (cached && !cached.error && !cached.aborted) {
    await cached.ready;
    return cached;
  }

  for (const [oldKey, oldCapture] of job.localAudio) {
    if (oldKey === key) continue;
    oldCapture.aborted = true;
    killChild(oldCapture.child);
    job.localAudio.delete(oldKey);
    rm(oldCapture.path, { force: true }).catch(() => {});
  }

  const path = join(job.directory, 'audio-' + key + '.mka');
  const signal = workerSignal ? AbortSignal.any([job.controller.signal, workerSignal]) : job.controller.signal;
  const source = await resolveMedia(audio.source, signal);
  const maxBytes = 512 * 1024 * 1024;
  const trimSeek = copyts && startOffset > 0 ? ['-ss', startOffset.toFixed(3)] : [];
  const child = spawn(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-xerror', '-nostdin', '-y',
    ...(copyts ? ['-copyts'] : []), ...mediaInput(source, startOffset), ...trimSeek,
    '-vn', '-sn', '-dn', '-map', '0:' + audio.track.index, '-c:a', 'copy',
    '-live', '1', '-cluster_time_limit', '0', '-flush_packets', '1',
    '-fs', String(maxBytes), '-progress', 'pipe:1', '-f', 'matroska', path],
  { signal, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] });
  let audioErrors = '';
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', chunk => { audioErrors = (audioErrors + chunk).slice(-2048); });
  createInterface({ input: child.stderr }).on('line', line => mediaLog('ffmpeg áudio', line));
  const capture = { path, child, startOffset, ended: false, aborted: false, error: null };
  console.log('[play] extração de áudio iniciada em %s s', startOffset.toFixed(1));
  job.localAudio.set(key, capture);
  capture.ready = new Promise((resolve, reject) => {
    const initialBufferTimeout = setTimeout(() => {
      capture.error = new Error('Sem buffer inicial de áudio em 45 s');
      killChild(child);
    }, 45000);
    const progress = createInterface({ input: child.stdout });
    progress.on('line', line => {
      const match = /^out_time_(?:us|ms)=(\d+)$/.exec(line);
      if (match && Number(match[1]) >= 5000000) {
        clearTimeout(initialBufferTimeout);
        resolve();
      }
    });
    capture.done = new Promise(done => {
      child.once('error', error => { capture.error = error; mediaLog('ffmpeg áudio', error.code || error.name); });
      child.once('close', async (code, sig) => {
        clearTimeout(initialBufferTimeout);
        try {
          const size = (await stat(path)).size;
          if (signal.aborted || capture.aborted) {
            capture.error ||= new Error('Extração de áudio cancelada');
            reject(capture.error);
            job.localAudio.delete(key);
            return;
          }
          if (code !== 0 || size === 0 || size >= maxBytes) throw new Error('Extração de áudio incompleta');
          resolve(); // Clips shorter than the initial buffer can play once complete.
        } catch (error) {
          capture.error ||= Object.assign(error, { stderr: audioErrors });
          if (!signal.aborted && !capture.aborted) {
            console.warn('[play] áudio %s/%s incompleto (saída %s, sinal %s)', job.type, job.id, code, sig);
            if (!expireAudioLink(job, audio, capture.error) && startOffset === 0) {
              quarantine(audio.source.url, 'extração de áudio');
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

function muxAudioOptions(track, localAudio, relativeOffset, adjustment, outIdx = 0) {
  const filters = [];
  const trim = localAudio ? Math.max(0, relativeOffset - adjustment) : Math.max(0, -adjustment);
  const delay = localAudio ? Math.max(0, adjustment - relativeOffset) : Math.max(0, adjustment);
  if (trim > 0) filters.push('atrim=start=' + trim.toFixed(3), 'asetpts=PTS-STARTPTS');
  if (delay > 0) {
    const milliseconds = Math.round(delay * 1000);
    filters.push('adelay=' + milliseconds + ':all=1');
  }
  const compatible = track.codec_name === 'aac' && track.profile === 'LC' &&
    track.channels === 2 && [44100, 48000].includes(Number(track.sample_rate));
  if (!filters.length && compatible) return ['-c:a:' + outIdx, 'copy'];
  return [...(filters.length ? ['-filter:a:' + outIdx, filters.join(',')] : []),
    '-c:a:' + outIdx, 'aac', '-b:a:' + outIdx, '192k', '-ac:a:' + outIdx, '2', '-ar:a:' + outIdx, '48000'];
}

function secondaryAudioCompatible(track) {
  const codec = String(track.codec_name || '').toLowerCase();
  const rate = Number(track.sample_rate);
  if (![44100, 48000].includes(rate)) return false;
  return (codec === 'aac' && track.profile === 'LC') || ['ac3', 'eac3'].includes(codec);
}

function secondaryAudioOptions(track, outIdx) {
  if (secondaryAudioCompatible(track)) return ['-c:a:' + outIdx, 'copy'];
  const ch = track.channels >= 6 ? 6 : 2;
  return ['-c:a:' + outIdx, 'aac', '-b:a:' + outIdx, ch > 2 ? '384k' : '192k',
    '-ac:a:' + outIdx, String(ch), '-ar:a:' + outIdx, '48000'];
}

function secondaryVideoAudioTracks(pair) {
  const sameInput = pair.video.source === pair.audio.source;
  const preferOrder = ['en', 'es', 'fr', 'ja', 'de', 'it', 'ko', 'zh', 'ru'];
  const rankLang = track => {
    const idx = preferOrder.indexOf(normalizedAudioLang(track));
    return idx === -1 ? preferOrder.length : idx;
  };
  return (pair.video.source.tracks || [])
    .filter(track => isUsableReferenceTrack(track) && !(sameInput && track.index === pair.audio.track.index))
    .sort((a, b) => rankLang(a) - rankLang(b) || (b.channels || 0) - (a.channels || 0) || a.index - b.index)
    .slice(0, 6);
}

const langDisplayNames = {
  pt: 'Português', en: 'Inglês', es: 'Espanhol', fr: 'Francês', de: 'Alemão',
  it: 'Italiano', ja: 'Japonês', ru: 'Russo', ko: 'Coreano', zh: 'Chinês'
};

function audioTrackCatalog(pair) {
  const seen = new Map();
  const makeEntry = (track, index, channels, isDefault) => {
    const code = audioLanguage(track);
    const lang = normalizedAudioLang(track) || (isDefault ? 'pt' : 'und');
    const cleanTitle = track.tags?.title ? track.tags.title.replace(/["\r\n]/g, ' ').trim().slice(0, 32) : '';
    const base = isDefault ? (langDisplayNames[lang] || audioLanguageName(code)) : (langDisplayNames[lang] || cleanTitle || (lang !== 'und' ? lang.toUpperCase() : 'Original'));
    const chLabel = channels >= 6 ? ' (5.1)' : channels === 2 ? ' (2.0)' : channels === 1 ? ' (1.0)' : '';
    let label = base + chLabel;
    if (seen.has(label)) {
      const n = seen.get(label) + 1;
      seen.set(label, n);
      label += ' #' + n;
    } else {
      seen.set(label, 1);
    }
    return { streamKey: 'a' + index, label, lang, channels, isDefault, sourceTrack: track };
  };
  const ptTrack = pair.audio.track;
  const ptCompatible = ptTrack.codec_name === 'aac' && ptTrack.profile === 'LC' &&
    ptTrack.channels === 2 && [44100, 48000].includes(Number(ptTrack.sample_rate));
  const primary = makeEntry(ptTrack, 0, ptCompatible ? (ptTrack.channels || 2) : 2, true);
  const extras = secondaryVideoAudioTracks(pair).map((track, idx) => {
    const ch = secondaryAudioCompatible(track) ? (track.channels || 2) : (track.channels >= 6 ? 6 : 2);
    return makeEntry(track, idx + 1, ch, false);
  });
  return [primary, ...extras];
}

function isTextSubtitle(track) {
  if (track.codec_type !== 'subtitle' || track.disposition?.comment) return false;
  const title = String(track.tags?.title || '').toLowerCase().normalize('NFD').replace(/\p{Diacritic}/gu, '');
  if (/commentary|comentario|audiodescri/.test(title)) return false;
  return ['subrip', 'srt', 'ass', 'ssa', 'mov_text', 'webvtt', 'text', 'vtt'].includes(String(track.codec_name || '').toLowerCase());
}

function subtitleTracks(pair) {
  const preferOrder = ['pt', 'en', 'es', 'fr', 'ja', 'de', 'it', 'ko', 'zh', 'ru'];
  const rankLang = track => {
    const idx = preferOrder.indexOf(normalizedAudioLang(track));
    return idx === -1 ? preferOrder.length : idx;
  };
  return (pair.video.source.tracks || [])
    .filter(isTextSubtitle)
    .sort((a, b) => rankLang(a) - rankLang(b) ||
      Number(!!a.disposition?.forced) - Number(!!b.disposition?.forced) ||
      a.index - b.index)
    .slice(0, 8);
}

function subtitleCatalog(pair) {
  const seen = new Map();
  return subtitleTracks(pair).map((track, idx) => {
    const lang = normalizedAudioLang(track) || 'und';
    const cleanTitle = track.tags?.title ? track.tags.title.replace(/["\r\n]/g, ' ').trim().slice(0, 32) : '';
    const forced = !!track.disposition?.forced;
    const base = langDisplayNames[lang] || cleanTitle || (lang !== 'und' ? lang.toUpperCase() : 'Legenda');
    let label = base + (forced ? ' (Forçada)' : '');
    if (seen.has(label)) {
      const n = seen.get(label) + 1;
      seen.set(label, n);
      label += ' #' + n;
    } else {
      seen.set(label, 1);
    }
    return { streamKey: 's' + idx, label, lang, forced, sourceTrack: track };
  });
}

function parseVttTime(value) {
  const match = /^(?:(\d+):)?(\d{1,2}):(\d{2}[.,]\d{3})$/.exec(String(value || '').trim());
  if (!match) return NaN;
  const hours = Number(match[1] || 0);
  const mins = Number(match[2]);
  const secs = Number(match[3].replace(',', '.'));
  return hours * 3600 + mins * 60 + secs;
}

function formatVttTime(seconds) {
  const ms = Math.max(0, Math.round(seconds * 1000));
  const h = Math.floor(ms / 3600000);
  const m = Math.floor((ms % 3600000) / 60000);
  const s = ((ms % 60000) / 1000).toFixed(3).padStart(6, '0');
  return String(h).padStart(2, '0') + ':' + String(m).padStart(2, '0') + ':' + s;
}

function parseWebVttCues(vttText) {
  const cues = [];
  const blocks = String(vttText || '').replace(/\r\n?/g, '\n').split(/\n{2,}/);
  for (const block of blocks) {
    const lines = block.split('\n').filter(line => line.length > 0);
    if (!lines.length || /^(?:WEBVTT|NOTE|STYLE)\b/.test(lines[0])) continue;
    const timingIdx = lines.findIndex(line => line.includes('-->'));
    if (timingIdx === -1) continue;
    const match = /^(\S+)\s+-->\s+(\S+)(?:\s+(.*))?$/.exec(lines[timingIdx].trim());
    if (!match) continue;
    const start = parseVttTime(match[1]);
    const end = parseVttTime(match[2]);
    if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) continue;
    const body = lines.slice(timingIdx + 1).join('\n').trim();
    if (!body) continue;
    cues.push({ start, end, settings: match[3] || '', body });
  }
  return cues;
}

function sliceVttSegment(vttText, segIdx) {
  const segStart = segIdx * vodSegmentSeconds;
  const segEnd = (segIdx + 1) * vodSegmentSeconds;
  const winStart = Math.max(0, segStart - 0.25);
  const winEnd = segEnd + 0.25;
  const lines = ['WEBVTT', 'X-TIMESTAMP-MAP=MPEGTS:126000,LOCAL:00:00:00.000', ''];
  for (const cue of parseWebVttCues(vttText)) {
    if (cue.end <= winStart || cue.start >= winEnd) continue;
    lines.push(formatVttTime(cue.start) + ' --> ' + formatVttTime(cue.end) + (cue.settings ? ' ' + cue.settings : ''));
    lines.push(cue.body, '');
  }
  return lines.join('\n');
}

async function splitSegment(rawPath, outDir, segIdx, totalAudio, signal) {
  const suffix = String(segIdx).padStart(6, '0') + '.ts';
  const vPath = join(outDir, 'v-' + suffix);
  const args = ['-hide_banner', '-loglevel', 'error', '-y', '-copyts', '-i', rawPath,
    '-map', '0:0', '-c:v', 'copy', '-f', 'mpegts', '-mpegts_copyts', '1', vPath];
  const outputs = [['v', vPath]];
  for (let i = 0; i < totalAudio; i++) {
    const aKey = 'a' + i;
    const aPath = join(outDir, aKey + '-' + suffix);
    args.push('-map', '0:' + (i + 1), '-c:a', 'copy', '-f', 'mpegts', '-mpegts_copyts', '1', aPath);
    outputs.push([aKey, aPath]);
  }
  await exec(ffmpeg, args, { signal, timeout: 15000, windowsHide: true });
  const paths = {};
  for (const [k, p] of outputs) {
    paths[k] = { path: p, size: (await stat(p)).size };
  }
  await rm(rawPath, { force: true }).catch(() => {});
  return { paths, runDir: outDir };
}

function readyStreamFile(job, segIdx, streamKey) {
  const entry = job.readyFiles.get(segIdx);
  if (!entry) return null;
  if (/^s\d+$/.test(streamKey)) return entry.runDir ? { runDir: entry.runDir } : null;
  if (entry.paths) return entry.paths[streamKey] || null;
  return streamKey === 'seg' ? entry : null;
}

function wakeJobWaiters(job) {
  for (const wake of job.waiters) wake();
}

function hasWaiterBeyond(job, seg) {
  for (const wake of job.waiters) {
    if ((wake.seg ?? 0) >= seg) return true;
  }
  return false;
}

function pauseWorker(worker) {
  if (!worker || worker.paused || worker.ended) return;
  worker.paused = true;
  try { worker.child?.kill('SIGSTOP'); } catch {}
  try { worker.audioCapture?.child?.kill('SIGSTOP'); } catch {}
}

function resumeWorker(worker) {
  if (!worker || !worker.paused || worker.ended) return;
  worker.paused = false;
  worker.lastResumedAt = Date.now();
  try { worker.audioCapture?.child?.kill('SIGCONT'); } catch {}
  try { worker.child?.kill('SIGCONT'); } catch {}
}

function pruneReadyFiles(job) {
  if (job.readyFiles.size <= vodRetainWindow) return;
  const center = job.lastRequestedSeg || 0;
  const minKeep = center - 20;
  const maxKeep = center + 20;
  const victims = [...job.readyFiles.entries()]
    .filter(([idx]) => idx < minKeep || idx > maxKeep)
    .sort((a, b) => Math.abs(b[0] - center) - Math.abs(a[0] - center));
  for (const [idx, info] of victims) {
    if (job.readyFiles.size <= vodRetainWindow) break;
    job.readyFiles.delete(idx);
    if (info.paths) {
      for (const item of Object.values(info.paths)) rm(item.path, { force: true }).catch(() => {});
    } else if (info.path) {
      rm(info.path, { force: true }).catch(() => {});
    }
  }
}

async function muxChunked(job, worker, combination, startSeg, attemptId) {
  const { video, audio } = combination;
  const offset = Math.min(startSeg * vodSegmentSeconds, Math.max(0, combination.duration - 1.5));
  const sameInput = video.source === audio.source;
  const autoOffset = job.pairOffsets?.get(combination) || 0;
  const manualSourceOffset = job.sourceOffsets?.get(audio.source.addonManifest) || 0;
  const adjustment = autoOffset + (job.audioOffsetSeconds || 0) + manualSourceOffset;
  const useCopyTsSeek = !sameInput && offset > 0;
  let inputs;
  let localAudio;
  let audioItsOffset = 0;
  try {
    const remoteVideo = await resolveMedia(video.source, worker.controller.signal);
    if (!sameInput) {
      let audioSeek = offset;
      if (useCopyTsSeek) {
        const kf = await probeSeekKeyframe(remoteVideo, offset, worker.controller.signal);
        audioSeek = Math.max(0, kf - adjustment);
        audioItsOffset = audioSeek + adjustment;
      }
      try {
        localAudio = await prepareAudio(job, audio, audioSeek, worker.controller.signal, useCopyTsSeek);
        worker.audioCapture = localAudio;
      } catch (error) {
        if (!worker.controller.signal.aborted && !job.controller.signal.aborted &&
            !expireAudioLink(job, audio, error) && offset === 0 && !isQuarantined(audio.source.url)) {
          quarantine(audio.source.url, 'extração de áudio');
        }
        throw error;
      }
    }
    inputs = useCopyTsSeek ? ['-copyts', ...mediaInput(remoteVideo, offset)] : mediaInput(remoteVideo, offset);
    if (localAudio) {
      if (useCopyTsSeek && audioItsOffset !== 0) inputs.push('-itsoffset', audioItsOffset.toFixed(3));
      inputs.push('-protocol_whitelist', 'pipe', '-f', 'matroska', '-i', 'pipe:0');
    }
  } catch (error) {
    console.warn('[play] fonte %d indisponível: %s', attemptId + 1, failureReason(error));
    return { ok: false, produced: 0 };
  }
  if (job.cancelled || worker.controller.signal.aborted) return { ok: false, produced: 0 };
  const runDir = join(job.directory, 'run-' + worker.id + '-' + attemptId);
  await mkdir(runDir, { recursive: true });
  worker.runDirs.add(runDir);
  const list = join(runDir, 'run.m3u8');
  const relativeAudioOffset = !useCopyTsSeek && localAudio ? Math.max(0, offset - localAudio.startOffset) : 0;
  const audioArgs = useCopyTsSeek
    ? muxAudioOptions(audio.track, true, 0, 0, 0)
    : muxAudioOptions(audio.track, !!localAudio, relativeAudioOffset, adjustment, 0);
  const ptMap = sameInput ? '0:' + audio.track.index : '1:a:0';
  const multiAudio = !!job.multiAudio;
  const secondaryMaps = [];
  const secondaryOpts = [];
  if (multiAudio) {
    const pairExtras = secondaryVideoAudioTracks(combination);
    job.audioCatalog.slice(1).forEach((entry, idx) => {
      const matched = combination === job.pairs[0]
        ? entry.sourceTrack
        : pairExtras.find(t => normalizedAudioLang(t) === entry.lang) || pairExtras[idx];
      if (matched) {
        secondaryMaps.push('-map', '0:' + matched.index);
        secondaryOpts.push(...secondaryAudioOptions(matched, idx + 1));
      } else {
        secondaryMaps.push('-map', ptMap);
        secondaryOpts.push(...(useCopyTsSeek
          ? muxAudioOptions(audio.track, true, 0, 0, idx + 1)
          : muxAudioOptions(audio.track, !!localAudio, relativeAudioOffset, adjustment, idx + 1)));
      }
    });
  }
  const tsArgs = useCopyTsSeek
    ? []
    : offset > 0
      ? ['-output_ts_offset', offset.toFixed(3)]
      : ['-avoid_negative_ts', 'make_zero'];
  const subArgs = [];
  let subCount = 0;
  if (job.subtitleCatalog.length && !job.subtitlesDisabled) {
    const subTsArgs = !useCopyTsSeek && offset > 0 ? ['-output_ts_offset', offset.toFixed(3)] : [];
    const pairSubs = subtitleTracks(combination);
    job.subtitleCatalog.forEach((entry, idx) => {
      const matched = combination === job.pairs[0]
        ? entry.sourceTrack
        : pairSubs.find(t => normalizedAudioLang(t) === entry.lang && !!t.disposition?.forced === entry.forced) ||
          pairSubs.find(t => normalizedAudioLang(t) === entry.lang);
      if (!matched) return;
      subCount++;
      subArgs.push('-map', '0:' + matched.index, '-c:s', 'webvtt', ...subTsArgs,
        '-flush_packets', '1', '-f', 'webvtt', join(runDir, 'sub-' + idx + '.vtt'));
    });
  }
  console.log('[play] mux %s/%s worker=%d tentativa=%d: %s, início em %s s (seg %d, ajuste %s%s s%s%s)',
    job.type, job.id, worker.id, attemptId + 1,
    sameInput ? 'arquivo único' : 'áudio por pipe', offset.toFixed(2), startSeg,
    adjustment > 0 ? '+' : '', adjustment.toFixed(3),
    multiAudio ? ', ' + job.audioCatalog.length + ' faixas' : '',
    subCount ? ', ' + subCount + ' legendas' : '');
  const child = spawn(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-xerror', '-nostdin',
    ...inputs,
    '-map', '0:' + video.track.index, '-map', ptMap, ...secondaryMaps,
    '-c:v', 'copy', ...audioArgs, '-disposition:a:0', 'default',
    '-metadata:s:a:0', 'language=' + muxTrackLanguage(audio.track), ...secondaryOpts,
    ...tsArgs, '-max_muxing_queue_size', '1024', '-shortest', '-f', 'hls',
    '-hls_time', String(vodSegmentSeconds), '-start_number', String(startSeg),
    '-hls_list_size', '0', '-hls_segment_type', 'mpegts', '-hls_flags', 'temp_file',
    '-hls_segment_filename', join(runDir, multiAudio ? 'raw-%06d.ts' : 'seg-%06d.ts'), list,
    ...subArgs],
  { windowsHide: true, stdio: [localAudio ? 'pipe' : 'ignore', 'ignore', 'pipe'] });
  const audioPipe = new AbortController();
  const feedingAudio = localAudio ? pipeline(Readable.from(readGrowingAudio(localAudio, audioPipe.signal)),
    child.stdin, { signal: audioPipe.signal }).catch(() => {
      if (!audioPipe.signal.aborted && localAudio.error) killChild(child);
    }) : Promise.resolve();
  let failureStatus;
  let stderrTail = '';
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', chunk => {
    stderrTail = (stderrTail + chunk).slice(-2048);
    const status = mediaHttpStatus({ stderr: stderrTail });
    if ([403, 404, 410, 502].includes(status)) failureStatus ||= status;
  });
  createInterface({ input: child.stderr }).on('line', line => mediaLog('ffmpeg HLS', line));
  worker.child = child;
  worker.paused = false;
  let exitCode;
  const finished = new Promise(resolve => {
    child.once('error', error => { mediaLog('ffmpeg HLS', error.code || error.name); exitCode = -1; resolve(); });
    child.once('close', (code, sig) => {
      console.log('[ffmpeg HLS] worker=%d tentativa=%d terminou (código %s, sinal %s)',
        worker.id, attemptId + 1, code, sig || '-');
      exitCode = code;
      resolve();
    });
  });
  let imported = 0;
  let produced = 0;
  let lastProgress = Date.now();
  let pausedSince = 0;
  const startedAt = lastProgress;
  const is4K = videoTier(video) === 2160;
  const startupLimit = is4K ? 14000 : 22000;
  let startupTimedOut = false;
  let stalled = false;
  let playlistStamp;

  async function importSegments() {
    const info = await stat(list).catch(() => null);
    if (!info) return;
    const stamp = info.mtimeMs + ':' + info.size;
    if (stamp === playlistStamp) return;
    const playlist = await readFile(list, 'utf8').catch(() => '');
    if (!playlist) return;
    const segPattern = multiAudio
      ? /#EXTINF:([\d.]+),[^\r\n]*\r?\n(raw-(\d+)\.ts)/g
      : /#EXTINF:([\d.]+),[^\r\n]*\r?\n(seg-(\d+)\.ts)/g;
    const entries = [...playlist.matchAll(segPattern)];
    for (const [, seconds, file, numStr] of entries.slice(imported)) {
      const duration = Number(seconds);
      if (duration <= 0) { imported++; continue; }
      const segPath = join(runDir, file);
      const details = await stat(segPath).catch(() => null);
      if (!details?.isFile() || details.size === 0) break;
      const segIdx = Number(numStr);
      const stored = multiAudio
        ? await splitSegment(segPath, runDir, segIdx, job.audioCatalog.length, worker.controller.signal).catch(() => null)
        : { path: segPath, size: details.size, runDir };
      if (!stored) break;
      if (worker.controller.signal.aborted || job.cancelled) return;
      imported++;
      produced++;
      lastProgress = Date.now();
      job.readyFiles.set(segIdx, stored);
      worker.endSeg = Math.max(worker.endSeg, segIdx);
      worker.nextExpectedSeg = worker.endSeg + 1;
      pruneReadyFiles(job);
      wakeJobWaiters(job);
    }
    if (imported >= entries.length) playlistStamp = stamp;
  }

  try {
    while (exitCode === undefined && !worker.controller.signal.aborted &&
        !job.cancelled && Date.now() - job.touched < sessionIdle) {
      await importSegments();
      if (worker.paused) {
        if (!pausedSince) pausedSince = Date.now();
        const playerNearFrontier = job.lastRequestedSeg + vodResumeThreshold >= worker.endSeg;
        const waiterNeedsMore = hasWaiterBeyond(job, worker.endSeg + 1);
        if (playerNearFrontier || waiterNeedsMore) {
          resumeWorker(worker);
          lastProgress = Date.now();
          pausedSince = 0;
        }
      } else {
        pausedSince = 0;
        if (produced > 0 && worker.endSeg >= job.lastRequestedSeg + vodLookaheadSegments &&
            !hasWaiterBeyond(job, worker.endSeg + 1)) {
          pauseWorker(worker);
          pausedSince = Date.now();
        } else {
          const remaining = startupLimit - (Date.now() - startedAt);
          if (produced === 0 && remaining <= 0) { startupTimedOut = true; break; }
          if (failureStatus) break;
          stalled = Date.now() - Math.max(lastProgress, worker.lastResumedAt || 0) > (produced ? 45000 : 18000);
          if (stalled) break;
        }
      }
      await Promise.race([finished, pause(worker.paused ? 250 : 150)]);
    }
    if (exitCode === undefined) killChild(child);
    await finished;
    if (startupTimedOut) {
      console.warn('[hls] worker=%d tentativa=%d sem primeiro segmento em %d ms', worker.id, attemptId + 1, startupLimit);
      if (!worker.controller.signal.aborted && !job.controller.signal.aborted &&
          offset === 0 && startupLimit === 14000) {
        quarantine(video.source.url, '4K sem segmento inicial em 14 s');
      }
      return { ok: false, produced };
    }
    if (!failureStatus || produced > 0) await importSegments();
    if (failureStatus && produced === 0) {
      if (sameInput) expireAudioLink(job, audio, new Error('HTTP ' + failureStatus));
      console.warn('[play] FFmpeg HTTP %s na tentativa %d, tentando próxima', failureStatus, attemptId + 1);
      return { ok: false, produced };
    }
    const eofReached = exitCode === 0 && !worker.controller.signal.aborted;
    if (!eofReached && !worker.controller.signal.aborted && !job.cancelled && produced === 0) {
      if (subCount > 0 && !job.subtitlesDisabled &&
          /Error decoding subtitles|sub_charenc|Invalid UTF-8 in decoded subtitles|webvtt/i.test(stderrTail)) {
        job.subtitlesDisabled = true;
        console.warn('[play] legenda incompatível em %s/%s, tentando sem legendas', job.type, job.id);
      } else {
        const reason = /connection reset|timed out|end of file|I\/O error|broken pipe|invalid data/i.exec(stderrTail)?.[0];
        console.warn('[play] mux %s/%s worker=%d: 0 segs; saída %s; %s',
          job.type, job.id, worker.id, exitCode, stalled ? 'sem progresso' : reason || 'falha no stream');
      }
    }
    return { ok: eofReached, produced, eofReached };
  } finally {
    if (exitCode === undefined) killChild(child);
    audioPipe.abort();
    await feedingAudio;
    worker.child = null;
    worker.paused = false;
  }
}

function selectFallback(pairs) {
  const perVideo = new Map();
  return pairs.filter(pair => {
    const count = perVideo.get(pair.video) || 0;
    perVideo.set(pair.video, count + 1);
    return count < 3;
  }).slice(0, 16);
}

function playbackToken(type, id, option) {
  const selector = option ? '/' + option.tier + '/' + option.videoKey : '';
  const payload = Buffer.from(type + '/' + id + selector).toString('base64url');
  const signature = createHmac('sha256', config.token).update(payload).digest('hex');
  return payload + '.' + signature;
}

function playbackIdentity(token) {
  const match = /^([\w-]{1,330})\.([a-f0-9]{64})$/.exec(token);
  if (!match) return null;
  const expected = createHmac('sha256', config.token).update(match[1]).digest();
  if (!timingSafeEqual(expected, Buffer.from(match[2], 'hex'))) return null;
  const identity = /^(movie|series)\/([\w:.-]{1,200})(?:\/(\d{1,5})\/([a-f0-9]{16}))?$/.exec(Buffer.from(match[1], 'base64url').toString());
  return identity && { type: identity[1], id: identity[2],
    tier: identity[3] === undefined ? undefined : Number(identity[3]), videoKey: identity[4] };
}

function newJob(identity, pairs = []) {
  const sourceOffsets = new Map((config.sources || []).filter(row => row.enabled && row.url &&
    Number.isFinite(row.audioOffsetSec) && Math.abs(row.audioOffsetSec) <= 2).map(row => [row.url, row.audioOffsetSec]));
  return {
    ...identity,
    audioMode: selectedAudioMode(config),
    audioOffsetSeconds: config.audioOffsetSeconds || 0,
    sourceOffsets,
    pairs: selectFallback(pairs),
    pairOffsets: new WeakMap(),
    audioCatalog: [],
    subtitleCatalog: [],
    multiAudio: false,
    hasMaster: false,
    subtitlesDisabled: false,
    videoTrack: null,
    videoSource: null,
    activePairIndex: 0,
    duration: 0,
    totalSegments: 0,
    directory: null,
    readyFiles: new Map(),
    localAudio: new Map(),
    waiters: new Set(),
    controller: new AbortController(),
    touched: Date.now(),
    lastRequestedSeg: 0,
    seekSeq: 0,
    activeWorker: null,
    initPromise: null,
    hasActiveSlot: false,
    ready: false,
    ended: false,
    cancelled: false
  };
}

async function initJob(job) {
  try {
    const cached = searches.get(job.type + '/' + job.id);
    if (cached && cached.expiry >= Date.now()) {
      job.pairs = playbackPairs(await cached.result, job);
    }
    if (!job.pairs.length && !job.cancelled) {
      const refreshed = await findSources(job.type, job.id, { ...config, language: job.audioMode }, 9000, false);
      job.pairs = playbackPairs(refreshed, job);
    }
    const pair = job.pairs[0];
    if (!pair || !Number.isFinite(pair.duration) || pair.duration <= 0) {
      job.ended = true;
      return false;
    }
    job.duration = pair.duration;
    job.videoTrack = pair.video.track;
    job.videoSource = pair.video.source;
    const includeAllTracks = job.audioMode === 'all';
    job.audioCatalog = includeAllTracks ? audioTrackCatalog(pair) : [];
    job.subtitleCatalog = includeAllTracks ? subtitleCatalog(pair) : [];
    job.multiAudio = job.audioCatalog.length > 1;
    job.hasMaster = job.multiAudio || job.subtitleCatalog.length > 0;
    const whole = Math.floor(job.duration / vodSegmentSeconds);
    const tail = job.duration - whole * vodSegmentSeconds;
    job.totalSegments = Math.max(1, whole + (tail >= 1 ? 1 : 0));
    job.directory ||= await mkdtemp(join(tmpdir(), 'meustreammux-' + process.pid + '-'));
    job.ready = true;
    return true;
  } catch (error) {
    mediaLog('hls', 'Falha ao inicializar VOD: ' + (error.code || error.name) + ' ' + error.message);
    job.ended = true;
    return false;
  }
}

function buildMasterPlaylist(job) {
  const lines = [
    '#EXTM3U',
    '#EXT-X-VERSION:3',
    '#EXT-X-INDEPENDENT-SEGMENTS'
  ];
  if (job.multiAudio) {
    for (const track of job.audioCatalog) {
      const def = track.isDefault ? 'YES' : 'NO';
      lines.push(
        '#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="aud",NAME="' + track.label +
        '",LANGUAGE="' + track.lang + '",DEFAULT=' + def + ',AUTOSELECT=' + def +
        ',CHANNELS="' + track.channels + '",URI="' + track.streamKey + '.m3u8"'
      );
    }
  }
  for (const sub of job.subtitleCatalog) {
    lines.push(
      '#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",NAME="' + sub.label +
      '",LANGUAGE="' + sub.lang + '",DEFAULT=NO,AUTOSELECT=NO,FORCED=' + (sub.forced ? 'YES' : 'NO') +
      ',URI="' + sub.streamKey + '.m3u8"'
    );
  }
  const bytes = job.videoSource?.size || job.videoSource?.displaySize || 0;
  const fallbackBw = videoTier(job.pairs[0].video) === 2160 ? 15000000 : 6000000;
  const bw = bytes > 0 && job.duration > 0 ? Math.max(1000000, Math.round((bytes * 8) / job.duration)) : fallbackBw;
  const resAttr = job.videoTrack?.width && job.videoTrack?.height
    ? ',RESOLUTION=' + job.videoTrack.width + 'x' + job.videoTrack.height : '';
  const audAttr = job.multiAudio ? ',AUDIO="aud"' : '';
  const subAttr = job.subtitleCatalog.length ? ',SUBTITLES="subs"' : '';
  lines.push('#EXT-X-STREAM-INF:BANDWIDTH=' + bw + resAttr + audAttr + subAttr, job.multiAudio ? 'v.m3u8' : 'seg.m3u8', '');
  return lines.join('\n');
}

function buildVodPlaylist(job, prefix = 'seg') {
  const lines = [
    '#EXTM3U',
    '#EXT-X-VERSION:3',
    '#EXT-X-TARGETDURATION:' + vodTargetDuration,
    '#EXT-X-MEDIA-SEQUENCE:0',
    '#EXT-X-PLAYLIST-TYPE:VOD'
  ];
  const ext = /^s\d+$/.test(prefix) ? '.vtt' : '.ts';
  for (let i = 0; i < job.totalSegments; i++) {
    const remaining = job.duration - i * vodSegmentSeconds;
    const segDur = i === job.totalSegments - 1
      ? Math.max(0.5, remaining)
      : vodSegmentSeconds;
    lines.push('#EXTINF:' + segDur.toFixed(3) + ',', prefix + '-' + String(i).padStart(6, '0') + ext);
  }
  lines.push('#EXT-X-ENDLIST', '');
  return lines.join('\n');
}

function stopWorker(job, worker) {
  if (!worker) return;
  worker.ended = true;
  worker.controller.abort();
  killChild(worker.child);
  if (worker.audioCapture) {
    worker.audioCapture.aborted = true;
    killChild(worker.audioCapture.child);
  }
  for (const dir of worker.runDirs) {
    // Keep directories whose segments are still referenced in job.readyFiles; sweep handles stale ones on cleanup.
    let referenced = false;
    for (const info of job.readyFiles.values()) {
      const firstPath = info.path || (info.paths && Object.values(info.paths)[0]?.path);
      if (firstPath && firstPath.startsWith(dir + '/')) { referenced = true; break; }
    }
    if (!referenced) rm(dir, { recursive: true, force: true }).catch(() => {});
  }
}

function launchWorker(job, startSeg) {
  const previous = job.activeWorker;
  if (previous) stopWorker(job, previous);
  const worker = {
    id: ++job.seekSeq,
    startSeg,
    nextExpectedSeg: startSeg,
    endSeg: startSeg - 1,
    paused: false,
    lastResumedAt: Date.now(),
    controller: new AbortController(),
    child: null,
    audioCapture: null,
    runDirs: new Set(),
    ended: false,
    eofReached: false,
    failed: false
  };
  job.activeWorker = worker;
  if (!job.hasActiveSlot) {
    job.hasActiveSlot = true;
    activeJobs++;
  }
  worker.done = (async () => {
    try {
      let attemptId = 0;
      async function tryPairs(pairs, preferActiveIndex = true) {
        const orderedIndexes = [...pairs.keys()].sort((a, b) =>
          preferActiveIndex ? (a === job.activePairIndex ? -1 : b === job.activePairIndex ? 1 : a - b) : a - b);
        for (const pairIdx of orderedIndexes) {
          const pair = pairs[pairIdx];
          const audioKey = pair && probeCacheKey(pair.audio.source);
          if (!pair || !pairAvailable(pair) || job.failedAudio?.has(audioKey)) continue;
          if (pair.video.source !== pair.audio.source && !job.pairOffsets.has(pair)) {
            const syncSignal = AbortSignal.any([worker.controller.signal, AbortSignal.timeout(8000)]);
            const detected = await detectAutoSyncOffset(pair, syncSignal);
            if (worker.controller.signal.aborted || job.cancelled) return true;
            job.pairOffsets.set(pair, detected);
          }
          let cursorSeg = Math.max(startSeg, worker.endSeg + 1);
          let emptyAttempts = 0;
          while (cursorSeg < job.totalSegments && !worker.controller.signal.aborted &&
              !job.cancelled && !job.failedAudio?.has(audioKey) && Date.now() - job.touched < sessionIdle) {
            const result = await muxChunked(job, worker, pair, cursorSeg, attemptId++);
            if (worker.controller.signal.aborted || job.cancelled) return true;
            if (result.produced > 0) {
              job.activePairIndex = pairs === job.pairs ? pairIdx : 0;
              emptyAttempts = 0;
            } else {
              emptyAttempts++;
            }
            if (result.eofReached || worker.endSeg >= job.totalSegments - 1) {
              worker.eofReached = true;
              return true;
            }
            if (job.failedAudio?.has(audioKey)) break;
            if (emptyAttempts >= 2) break;
            cursorSeg = Math.max(cursorSeg + 1, worker.endSeg + 1);
            await pause(800);
          }
        }
        return false;
      }
      if (await tryPairs(job.pairs)) return;
      if (job.failedAudio?.size && worker.endSeg < startSeg && !worker.controller.signal.aborted && !job.cancelled) {
        const refreshed = await findSources(job.type, job.id, { ...config, language: job.audioMode }, 9000, false);
        const freshPairs = playbackPairs(refreshed, job);
        if (freshPairs.length) {
          job.pairs = freshPairs;
          job.activePairIndex = 0;
          if (await tryPairs(freshPairs, false)) return;
        }
      }
      if (!worker.controller.signal.aborted) worker.failed = true;
    } finally {
      worker.ended = true;
      wakeJobWaiters(job);
      if (job.activeWorker === worker && job.hasActiveSlot) {
        job.hasActiveSlot = false;
        activeJobs--;
      }
    }
  })();
  return worker;
}

async function ensureSegment(job, targetSeg, req, res, streamKey = 'seg') {
  const existing = readyStreamFile(job, targetSeg, streamKey);
  if (existing) {
    const worker = job.activeWorker;
    if (worker?.paused && targetSeg >= worker.endSeg - vodResumeThreshold) resumeWorker(worker);
    return existing;
  }
  let worker = job.activeWorker;
  const workerCovers = worker && !worker.ended &&
    targetSeg >= worker.nextExpectedSeg &&
    targetSeg <= worker.endSeg + (/^s\d+$/.test(streamKey) ? 12 : 6);
  if (workerCovers) {
    if (worker.paused) resumeWorker(worker);
  } else {
    if (!job.hasActiveSlot && activeJobs >= maxStreams()) return null;
    worker = launchWorker(job, targetSeg);
  }

  const deadline = Date.now() + 35000;
  while (!readyStreamFile(job, targetSeg, streamKey) && !job.cancelled &&
      !req.destroyed && !res.destroyed && Date.now() < deadline) {
    if (worker.eofReached && targetSeg === job.totalSegments - 1) {
      return readyStreamFile(job, targetSeg - 1, streamKey);
    }
    if (worker.ended && job.activeWorker === worker) {
      if (worker.failed) return null;
      break;
    }
    if (job.activeWorker !== worker) {
      worker = job.activeWorker;
      if (!worker) break;
    }
    await new Promise(resolve => {
      let timer;
      const wake = () => {
        clearTimeout(timer);
        job.waiters.delete(wake);
        req.off('close', wake);
        res.off('close', wake);
        resolve();
      };
      wake.seg = targetSeg;
      job.waiters.add(wake);
      req.once('close', wake);
      res.once('close', wake);
      timer = setTimeout(wake, 300);
    });
  }
  return readyStreamFile(job, targetSeg, streamKey);
}

function json(res, status, value) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(value));
}

function isPrivateAddress(address) {
  const ip = String(address || '').replace(/^::ffff:/i, '');
  if (!ip) return false;
  if (ip === '::1' || ip.startsWith('fe80:') || ip.startsWith('fc') || ip.startsWith('fd')) return true;
  const match = /^(\d{1,3})\.(\d{1,3})\.\d{1,3}\.\d{1,3}$/.exec(ip);
  if (!match) return false;
  const [a, b] = [Number(match[1]), Number(match[2])];
  return a === 127 || a === 10 || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168);
}

function isLocal(req) {
  return ['127.0.0.1', '::1', '::ffff:127.0.0.1'].includes(req.socket.remoteAddress) &&
    ['localhost:' + port, '127.0.0.1:' + port, '[::1]:' + port].includes(req.headers.host);
}

function isLocalPanel(req) {
  const plainIP = address => address?.replace(/^::ffff:/, '');
  if (isLocal(req)) return true;
  if (allowLanPanel && isPrivateAddress(req.socket.remoteAddress)) return true;
  return req.headers.host === new URL(lanOrigin).host &&
    plainIP(req.socket.remoteAddress) === lan && plainIP(req.socket.localAddress) === lan;
}

function allowedPanelOrigin(req) {
  const origin = req.headers.origin;
  if (!origin) return false;
  const host = req.headers.host;
  if (origin === 'http://' + host) return true;
  return allowLanPanel && (origin === 'https://' + host || origin === publicOrigin);
}

function manifestURL(value) {
  const url = sourceURL(value);
  const path = url.pathname.replace(/\/+$/, '');
  url.pathname = path.endsWith('/manifest.json') ? path : path + '/manifest.json';
  return url.href;
}

function readConfiguration(input) {
  if (input.language !== undefined && !['pt-BR', 'pt-PT'].includes(input.language)) {
    throw new Error('Selecione um idioma válido.');
  }
  const next = { ...config, language: input.language ?? config.language };
  if (input.ptBrOnlyMode !== undefined) {
    if (typeof input.ptBrOnlyMode !== 'boolean') throw new Error('Modo PT-BR inválido.');
    next.ptBrOnlyMode = input.ptBrOnlyMode;
    next.audioMode = input.ptBrOnlyMode ? 'pt-BR' : 'all';
  }
  if (input.audioMode !== undefined) {
    if (![...exclusiveAudioModes, 'all'].includes(input.audioMode)) throw new Error('Idioma de áudio inválido.');
    next.audioMode = input.audioMode;
    next.ptBrOnlyMode = input.audioMode === 'pt-BR';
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
      if (!Number.isFinite(offset) || Math.abs(offset) > 2) {
        throw new Error('O ajuste de áudio da fonte deve estar entre -2 e +2 segundos.');
      }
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
    const { displaySize, label } = pair.video.source;
    const bytes = displaySize || displaySizeFromAddon(label);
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
  const format = tier === 2160 ? (hdr10 ? ' HDR10' : sdr ? ' SDR' : '') : '';
  const size = sizeLabel(source.displaySize || displaySizeFromAddon(source.label || ''));
  const warning = pair.difference > 2.5 ? ' [~' + Number(pair.difference.toFixed(1)) + 's diff]' : '';
  const langLabel = audioLanguageName(audioLanguage(pair.audio.track));
  const title = langLabel + ' · ' + quality + ' · ' + (size || 'Tamanho indisponível') + warning;
  const codec = { hevc: 'HEVC', h265: 'HEVC', h264: 'H.264', av1: 'AV1', mpeg2video: 'MPEG-2' };
  const addonNames = { torrentio: 'Torrentio', comet: 'Comet', meteor: 'Meteor', proxy: 'AIOStreams/Meteor', fenix: 'FenixFlix', froststream: 'FrostStream' };
  const addonName = media => {
    const host = media.addonHost || new URL(media.url).hostname;
    if (/^brasil-?rd(?:[.-]|$)/i.test(host)) return 'Brasil RD';
    if (/^meteor(?:[.-]|$)/i.test(host)) return 'AIOStreams/Meteor';
    return addonNames[addonRole(host)] || host;
  };
  const { track: audioTrack, source: audioSource } = pair.audio;
  const layout = /^(\d+\.\d+)(?:\(|$)/.exec(audioTrack.channel_layout || '')?.[1];
  const channels = layout || ({ mono: '1.0', stereo: '2.0' })[audioTrack.channel_layout] ||
    (audioTrack.channels ? audioTrack.channels + ' canais' : 'canais indisponíveis');
  const nativeAudio = source === audioSource;
  const hasOriginalEnglish = nativeAudio && selectedAudioMode(config) === 'all' && source.tracks.some(item =>
    item.codec_type === 'audio' && item.index !== audioTrack.index && audioLanguage(item) === 'en');
  const manual = config.audioOffsetSeconds || config.sources?.some(row =>
    row.enabled && row.url === audioSource.addonManifest && row.audioOffsetSec);
  // score > 0 = detectAutoSyncOffset casou a voz; só existe depois da 1ª reprodução do par
  const synced = syncCache.get(syncCacheKey(pair));
  const vocalConfirmed = !nativeAudio && !manual && synced?.expires > Date.now() && synced.score > 0;
  let audioBadge = '';
  if (audioLanguage(audioTrack) === 'pt-BR') {
    audioBadge = nativeAudio ? '🟢 Áudio PT-BR Nativo' + (hasOriginalEnglish ? ' + Original' : '')
      : vocalConfirmed ? '🔵 Sincronia Externa PT-BR • Vocal Confirmada' : '🟡 Sincronia Externa PT-BR • Verificar Áudio';
  } else if (!nativeAudio) {
    audioBadge = vocalConfirmed ? '[Sincronia Vocal Confirmada]' : '[⚠ Risco de Delay / Não Verificado]';
  }
  const release = source.filename || source.label || 'Release indisponível';
  const releaseLine = release.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();
  return {
    name: 'MeuStreamMux ⚡\n' + quality + format, title,
    description: [title, ...(audioBadge ? [audioBadge] : []), '🎬 ' + (releaseLine || 'Release indisponível'),
      '🔊 Áudio: ' + langLabel + ' (' + channels + ') · Fonte Áudio: ' + addonName(audioSource),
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
        if (entry.isFile()) {
          const info = await stat(join(directory, entry.name)).catch(() => null);
          bytes += info?.size || 0;
        } else if (entry.isDirectory()) {
          const subFiles = await readdir(join(directory, entry.name), { withFileTypes: true }).catch(() => []);
          for (const sub of subFiles) {
            if (!sub.isFile()) continue;
            const info = await stat(join(directory, entry.name, sub.name)).catch(() => null);
            bytes += info?.size || 0;
          }
        }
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
      const ready = await toolsReady;
      return json(res, ready ? 200 : 503, { ok: ready, activeJobs, sessions: playback.size });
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
      res.writeHead(302, { Location: '/hls/' + latest + '/index.m3u8' });
      return res.end();
    }
    if (path === '/api/status') {
      if (!isLocal(req) && !(allowLanPanel && isLocalPanel(req))) return json(res, 403, {});
      res.setHeader('Cache-Control', 'no-store');
      const light = requestURL.searchParams.get('light') === '1';
      const hlsTempBytes = light ? undefined : await measureHlsBytes();
      const now = Date.now();
      const activeStreams = [...playback.values()].filter(job => !job.cancelled && job.ready &&
        (now - (job.lastPlaybackGetAt || 0) < 20000 || (job.activeWorker && !job.activeWorker.ended))).length;
      const { rss, heapUsed } = process.memoryUsage();
      return json(res, 200, { activeJobs, activeStreams, hlsTempBytes, maxConcurrentStreams: maxStreams(),
        maxActiveJobs: maxStreams(), activeProbes, queuedProbes: probeWaiters.size,
        sessions: playback.size, searches: searches.size, pendingCleanup: pendingCleanup.size,
        lastBackgroundPairAt, rss, heapUsed });
    }
    if (path === '/api/test-sources' || path === '/api/test-m3u' || path === '/api/clear-cache') {
      if (!isLocalPanel(req) || !allowedPanelOrigin(req)) {
        return json(res, 403, { error: 'Abra a configuração no próprio PC do servidor.' });
      }
      if (req.method !== 'POST') return json(res, 405, { error: 'Use POST.' });
      if (!/^application\/json(?:;|$)/i.test(req.headers['content-type'] || '')) {
        return json(res, 415, { error: 'Use application/json.' });
      }
      if (path === '/api/test-m3u') {
        const input = await collect(req, 12 * 1024);
        if (typeof input?.url !== 'string' || input.url.length > 8192) {
          return json(res, 400, { error: 'Informe uma URL M3U válida.' });
        }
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
        quarantined.clear();
        probeCacheGeneration++;
        probeCache.clear();
        syncCacheGeneration++;
        syncCache.clear();
        vodPlaylistCache = undefined;
        await Promise.all([flushProbeCache(), flushSyncCache()]);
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
            const response = await fetchAddon(manifestURL(url), AbortSignal.timeout(4500));
            if (!response.ok || !response.body) {
              await response.body?.cancel();
              return false;
            }
            const data = await collect(Readable.fromWeb(response.body), 256 * 1024);
            return typeof data?.id === 'string' && !!data.id && Array.isArray(data.resources);
          } catch {
            return false;
          }
        })());
      }
      const results = await Promise.all(input.urls.map(async url => ({ online: await tests.get(url) })));
      return json(res, 200, { results });
    }
    const canonical = '/a/' + config.token;
    const alias = '/' + config.token;
    const configurePage = ['/configure', canonical + '/configure', alias + '/configure'].includes(path.replace(/\/$/, ''));
    if (configurePage || path === '/api/config') {
      if (!isLocalPanel(req)) return json(res, 403, { error: 'Abra a configuração no próprio PC do servidor.' });
      if (configurePage && req.method === 'GET') {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
        return res.end(await readFile(join(root, 'configure.html')));
      }
      if (path === '/api/config' && req.method === 'POST') {
        if (!allowedPanelOrigin(req) ||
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
          const changed = selectedAudioMode(config) !== selectedAudioMode(next) ||
            config.language !== next.language || config.vodM3u !== next.vodM3u ||
            (config.profile?.maxPerQuality ?? null) !== (next.profile?.maxPerQuality ?? null) ||
            JSON.stringify(config.addons) !== JSON.stringify(next.addons);
          config = next;
          if (changed) searches.clear();
        } finally { saving = false; }
      } else if (path !== '/api/config' || req.method !== 'GET') {
        return json(res, 405, { error: 'Método indisponível.' });
      }
      return json(res, 200, {
        addons: config.addons, language: config.language, ready: await toolsReady,
        sources: config.sources || null, profile: config.profile || { mode: 'default', maxGB: null },
        version: manifest.version, vodM3u: config.vodM3u || '', audioOffsetSeconds: config.audioOffsetSeconds || 0,
        maxConcurrentStreams: maxStreams(), audioMode: selectedAudioMode(config),
        ptBrOnlyMode: selectedAudioMode(config) === 'pt-BR',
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
      const toolsAvailable = config.addons.length > 0 && await toolsReady;
      if (!toolsAvailable) {
        console.warn('[stream] %s: %s', type, config.addons.length ? 'FFmpeg ou FFprobe indisponível' : 'nenhum addon ativo');
        return json(res, 200, { streams: [] });
      }
      const id = decodeURIComponent(encodedID);
      if (!/^[\w:.-]{1,200}$/.test(id)) return json(res, 200, { streams: [] });
      const identifier = type + '/' + id;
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
      let search = searches.get(identifier);
      if (search && Number.isFinite(search.expiry) && search.expiry >= Date.now()) {
        const cached = await search.result;
        if (cached.length && !cached.some(pairAvailable)) search.expiry = 0;
      }
      if (!search || search.expiry < Date.now()) {
        for (const [key, entry] of searches) if (entry.expiry < Date.now()) searches.delete(key);
        if (searches.size >= 12) return json(res, 503, { streams: [] });
        const settings = { ...config, language: selectedAudioMode(config) };
        let preview = [];
        let passedDeadline = false;
        const discovery = findSources(type, id, settings, 60000, true, pairs => {
          preview = pairs;
          if (passedDeadline && searches.get(identifier) === entry) entry.result = Promise.resolve(pairs);
        });
        let responseTimer;
        const responseTimeout = new Promise(resolve => {
          responseTimer = setTimeout(() => {
            passedDeadline = true;
            console.log('[stream] %s: prazo de %d ms atingido com %d pares parciais', identifier, streamTimeoutMs, preview.length);
            resolve(preview);
          }, Math.max(0, streamTimeoutMs - (Date.now() - requestedAt)));
        });
        const result = Promise.race([discovery, responseTimeout]).finally(() => clearTimeout(responseTimer));
        const entry = { expiry: Infinity, result };
        search = entry;
        searches.set(identifier, entry);
        discovery.then(pairs => {
          if (searches.get(identifier) !== entry) return;
          entry.result = Promise.resolve(pairs);
          entry.expiry = Date.now() + (pairs.length ? 60000 : 3000);
          if (passedDeadline && pairs.length) lastBackgroundPairAt = Date.now();
        }).catch(() => { entry.expiry = Date.now() + 3000; });
      }
      const pairs = await search.result;
      if (!pairs.length) {
        console.log('[stream] %s JSON: %s', identifier, JSON.stringify({ streams: [] }));
        return json(res, 200, { streams: [] });
      }
      const origin = isLocal(req) ? 'http://127.0.0.1:' + port : req.headers.host === new URL(lanOrigin).host ? lanOrigin : publicOrigin;
      const mode = selectedAudioMode(config);
      const response = { streams: streamOptions(visiblePairs(
        pairs.filter(pair => audioPriority(pair.audio.track, mode) > 0), config.profile), config.profile)
        .map(option => televisionStream(option, origin, type, id)) };
      if (!response.streams.length) {
        console.log('[stream] %s: %d pares verificados, nenhum elegível para as vagas do perfil', identifier, pairs.length);
      }
      console.log('[stream] %s JSON: %s', identifier, JSON.stringify({ streams: response.streams.map(stream => ({
        ...stream, url: origin + '/hls/[token]/index.m3u8'
      })) }));
      return json(res, 200, response);
    }

    const hls = /^\/hls\/([\w.-]{1,395})\/(index\.m3u8|(seg|v|a\d{1,2}|s\d{1,2})\.m3u8|(seg|v|a\d{1,2})-(\d{1,6})\.ts|(s\d{1,2})-(\d{1,6})\.vtt)$/.exec(path);
    const identity = hls && playbackIdentity(hls[1]);
    if (!identity) return json(res, 404, {});
    let job = playback.get(hls[1]);
    const file = hls[2];
    const subPlaylist = hls[3];
    if (file === 'index.m3u8') {
      if (!job && req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end();
      }
      if (!job || (req.method === 'GET' && job.ended && (job.cancelled || !job.ready))) {
        if (!job && playback.size >= maxPlaybackSessions()) return json(res, 503, {});
        const previous = job;
        job = newJob(identity);
        playback.delete(hls[1]);
        playback.set(hls[1], job);
        if (previous?.directory) pendingCleanup.add(previous.directory);
      }
      job.touched = Date.now();
      if (req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end();
      }
      if (!job.initPromise) {
        console.log('[hls] GET playlist VOD %s/%s', job.type, job.id);
        job.initPromise = initJob(job);
      }
      const ready = await job.initPromise;
      if (res.destroyed) return;
      if (!ready || !job.totalSegments) {
        playback.delete(hls[1]);
        if (job.directory) pendingCleanup.add(job.directory);
        return json(res, 502, { error: 'Nenhuma combinação iniciou a reprodução.' });
      }
      if (!job.activeWorker && !job.readyFiles.size && activeJobs < maxStreams()) {
        launchWorker(job, 0);
      }
      res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
      return res.end(job.hasMaster ? buildMasterPlaylist(job) : buildVodPlaylist(job, 'seg'));
    }
    if (!job) {
      if (playback.size >= maxPlaybackSessions()) return json(res, 503, {});
      job = newJob(identity);
      playback.set(hls[1], job);
      job.initPromise = initJob(job);
    }
    job.touched = Date.now();
    if (!(await (job.initPromise ||= initJob(job)))) return json(res, 404, {});
    if (subPlaylist) {
      const validSub = (subPlaylist === 'seg' && !job.multiAudio && job.subtitleCatalog.length > 0) ||
        (job.multiAudio && (subPlaylist === 'v' || job.audioCatalog.some(track => track.streamKey === subPlaylist))) ||
        job.subtitleCatalog.some(track => track.streamKey === subPlaylist);
      if (!validSub) return json(res, 404, {});
      if (req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end();
      }
      if (!job.activeWorker && !job.readyFiles.size && activeJobs < maxStreams()) {
        launchWorker(job, 0);
      }
      res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
      return res.end(buildVodPlaylist(job, subPlaylist));
    }
    const isVtt = !!hls[6];
    const streamKey = isVtt ? hls[6] : hls[4];
    const segIdx = Number(isVtt ? hls[7] : hls[5]);
    const validStream = isVtt
      ? job.subtitleCatalog.some(track => track.streamKey === streamKey)
      : (job.multiAudio
        ? (streamKey === 'v' || job.audioCatalog.some(track => track.streamKey === streamKey))
        : streamKey === 'seg');
    if (!validStream || segIdx < 0 || segIdx >= job.totalSegments) {
      return json(res, 404, {});
    }
    if (isVtt) {
      if (!job.activeWorker || segIdx < job.activeWorker.startSeg || segIdx > job.activeWorker.endSeg + 12) {
        job.lastRequestedSeg = segIdx;
      }
    } else if (streamKey === 'seg' || streamKey === 'v' || !job.activeWorker ||
        segIdx < job.activeWorker.startSeg || segIdx > job.activeWorker.endSeg + 1) {
      job.lastRequestedSeg = segIdx;
    }
    if (req.method === 'HEAD') {
      res.writeHead(200, { 'Content-Type': isVtt ? 'text/vtt; charset=utf-8' : 'video/mp2t', 'Cache-Control': 'no-store' });
      return res.end();
    }
    const readySeg = await ensureSegment(job, segIdx, req, res, streamKey);
    if (res.destroyed || req.destroyed) return;
    if (!readySeg) {
      return json(res, !job.hasActiveSlot && activeJobs >= maxStreams() ? 503 : 502,
        { error: 'Falha ao gerar o segmento solicitado.' });
    }
    if (req.method === 'GET') job.lastPlaybackGetAt = job.touched;
    if (isVtt) {
      const subIdx = Number(streamKey.slice(1));
      const rawVtt = await readFile(join(readySeg.runDir, 'sub-' + subIdx + '.vtt'), 'utf8').catch(() => '');
      const vttBody = sliceVttSegment(rawVtt, segIdx);
      res.writeHead(200, { 'Content-Type': 'text/vtt; charset=utf-8', 'Content-Length': Buffer.byteLength(vttBody), 'Cache-Control': 'no-store' });
      return res.end(vttBody);
    }
    const details = await stat(readySeg.path).catch(() => null);
    if (!details?.isFile()) return json(res, 404, {});
    const readerDir = job.directory;
    if (readerDir) {
      hlsReaders.set(readerDir, (hlsReaders.get(readerDir) || 0) + 1);
      res.once('close', () => {
        const remaining = (hlsReaders.get(readerDir) || 0) - 1;
        if (remaining > 0) hlsReaders.set(readerDir, remaining);
        else hlsReaders.delete(readerDir);
      });
    }
    res.writeHead(200, { 'Content-Type': 'video/mp2t', 'Content-Length': details.size, 'Cache-Control': 'no-store' });
    const body = createReadStream(readySeg.path);
    res.on('close', () => body.destroy());
    body.on('error', () => res.destroy());
    body.pipe(res);
  } catch (error) {
    if (!res.headersSent) json(res, 400, { error: isLocal(req) ? error.message : 'Solicitação inválida.' });
    else res.destroy();
  }
});

let sweeping;
function sweep(manual = false) {
  if (sweeping) return manual ? sweeping.then(() => sweep(manual)) : sweeping;
  sweeping = sweepInactive(manual).finally(() => { sweeping = undefined; });
  return sweeping;
}
async function sweepInactive(manual) {
  const now = Date.now();
  if (pruneProbeCache()) scheduleProbeCacheWrite();
  if (pruneSyncCache()) scheduleSyncCacheWrite();
  for (const [url, expires] of quarantined) if (expires <= now) quarantined.delete(url);
  for (const [id, entry] of searches) if (entry.expiry < now) searches.delete(id);
  for (const [id, job] of playback) {
    if (now - job.touched < sessionIdle || hlsReaders.has(job.directory)) continue;
    if (manual && job.activeWorker && !job.activeWorker.ended) continue;
    job.cancelled = true;
    job.ended = true;
    job.controller.abort();
    if (job.activeWorker && !job.activeWorker.ended) {
      stopWorker(job, job.activeWorker);
      continue;
    }
    for (const capture of job.localAudio.values()) {
      capture.aborted = true;
      killChild(capture.child);
    }
    wakeJobWaiters(job);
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
}

async function recoverOrphans() {
  for (const entry of await readdir(tmpdir(), { withFileTypes: true })) {
    const name = /^meustreammux-(\d+)-[a-zA-Z0-9]{6}$/.exec(entry.name);
    if (!entry.isDirectory() || !name) continue;
    if (Number(name[1]) === process.pid) {
      pendingCleanup.add(join(tmpdir(), entry.name));
      continue;
    }
    try { process.kill(Number(name[1]), 0); }
    catch (error) {
      if (error.code === 'ESRCH') pendingCleanup.add(join(tmpdir(), entry.name));
    }
  }
  await sweep();
}
setInterval(() => { sweep().catch(error => console.warn('[hls] %s', error.code || error.name)); }, sweepInterval).unref();
recoverOrphans().catch(error => console.warn('[hls] %s', error.code || error.name));
server.listen(port, () => console.log('Configuração: ' + localOrigin + '/configure\nRede: ' + lanOrigin));
