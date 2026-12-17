'use strict';
require('dotenv/config');

/**
 * Upload batch job + Registry service (single file, CommonJS)
 * ===========================================================
 * Exports: handleBatch  (BullMQ job "upload-batch", used by src/index.js)
 *          + registry & folder-resume helpers
 *
 * NOTE: must stay CommonJS. Do NOT mix `import` and `require`, and do NOT use
 * `export default`.
 *
 * ── REGISTRY NAMING RULE (the fix for duplicates) ────────────────────────
 * The registry identity of a file is its NAME WITHOUT THE MEDIA EXTENSION,
 * compared case-insensitively:   "20250603_160914.mp4" -> "20250603_160914".
 *   - registryName(x)  = stem, original case (what gets STORED)
 *   - registryKey(x)   = stem, lower-case     (what gets COMPARED / cached)
 * Every write (persistUpload, pgUpsertBatch, cacheFilenames) and every read
 * (findKnownFilenames, Redis, orphan queue) goes through these two helpers,
 * so an extension can never leak into the registry or break a lookup again.
 * The Postgres lookup additionally strips extensions from stored filename AND
 * title, so legacy rows written the wrong way still match.
 *
 * Duplicate defence, in layers:
 *   1. Redis set of known keys
 *   2. Postgres match on filename OR title (extension-insensitive)
 *   3. Orphan queue (on YouTube, Postgres write pending)
 *   4. Per-name lock (in-process + Redis) held across check -> upload -> persist
 *   5. Unique index in Postgres (see registry_migration.sql)
 */

const fs          = require('fs');
const { randomUUID } = require('crypto');
const path        = require('path');
const { google }  = require('googleapis');
const { getRedis } = require('../lib/redis');
const { db }       = require('../lib/db');
const { ytAuth }   = require('../lib/ytAuth');
const { Logger }   = require('../lib/logger');
const { uploadVideo } = require('./uploadSingle');
const {
  incrementQuota, getQuotaUsed, isQuotaExhausted, QUOTA_DAILY_LIMIT, quotaResetsAt,
} = require('../lib/quota');

// ── Config ────────────────────────────────────────────────────────────────
function parsePositiveInt(raw, fallback, { min = 1, max = Number.MAX_SAFE_INTEGER } = {}) {
  if (raw === undefined || raw === null || String(raw).trim() === '') return fallback;
  const n = Number(raw);
  if (!Number.isFinite(n) || !Number.isInteger(n) || n < min || n > max) {
    return fallback;
  }
  return n;
}

function parseExtensions(raw) {
  const defaults = ['.mp4', '.mkv', '.mov', '.avi', '.flv', '.wmv'];
  if (!raw || typeof raw !== 'string') return new Set(defaults);
  const parsed = raw
    .split(',')
    .map((ext) => ext.trim().toLowerCase())
    .filter(Boolean)
    .map((ext) => (ext.startsWith('.') ? ext : `.${ext}`));
  return parsed.length > 0 ? new Set(parsed) : new Set(defaults);
}

const REGISTRY_CACHE_TTL_SECS    = parsePositiveInt(process.env.REGISTRY_CACHE_TTL_SECS, 3600, { min: 1 });
const REGISTRY_PG_SYNC_MAX_AGE_H = parsePositiveInt(process.env.REGISTRY_PG_SYNC_MAX_AGE_H, 24, { min: 1 });
const PLAYLIST_ID_ENV            = process.env.YT_UPLOADS_PLAYLIST_ID ?? null;
const ORPHAN_KEY                 = 'yt:orphaned_uploads';

const UPLOAD_ROOT_DIR            = path.resolve(process.env.UPLOAD_DIR || '/media');
const UPLOAD_SCAN_MAX_DEPTH      = parsePositiveInt(process.env.UPLOAD_SCAN_MAX_DEPTH, 10, { min: 0, max: 100 });
const UPLOAD_BATCH_SIZE          = parsePositiveInt(process.env.UPLOAD_BATCH_SIZE, 5, { min: 1, max: 500 });
const UPLOAD_LAST_FOLDER_TTL_SECS = parsePositiveInt(process.env.UPLOAD_LAST_FOLDER_TTL_SECS, 2592000, { min: 1 });
const UPLOAD_LOCK_TTL_SECS       = parsePositiveInt(process.env.UPLOAD_LOCK_TTL_SECS, 300, { min: 30 });
const NAME_LOCK_TTL_SECS         = parsePositiveInt(process.env.UPLOAD_NAME_LOCK_TTL_SECS, 3600, { min: 60 });
const VIDEO_EXT                  = parseExtensions(process.env.UPLOAD_MEDIA_EXTENSIONS);
const SKIP_DIR_NAMES             = new Set(['skipped', 'uploaded']);

// Name of the unique index created by registry_migration.sql.
const FILENAME_UNIQUE_INDEX      = 'yt_registry_playlist_filename_key';

// Postgres regex that matches any media extension at the end of a string.
const EXT_REGEX = `\\.(${[...VIDEO_EXT]
  .map((e) => e.slice(1).replace(/[^a-z0-9]/g, ''))
  .filter(Boolean)
  .join('|')})$`;

const redisKeyFor       = (playlistId) => `yt:registry:${playlistId}`;
const filenamesKeyFor   = (playlistId) => `yt:registry_filenames:${playlistId}`;
const lastFolderKeyFor  = (playlistId) => `yt:last_opened_folder:${playlistId}`;
const lockKeyFor        = (playlistId) => `yt:batch_lock:${playlistId}`;
const nameLockKeyFor    = (playlistId, key) => `yt:upload_name_lock:${playlistId}:${key}`;
// Extensions are part of the key: changing them invalidates old "done" flags.
const folderIndexKeyFor = (playlistId) => `yt:folder_index:${playlistId}:${[...VIDEO_EXT].sort().join('')}`;

// ── Registry naming (single source of truth) ─────────────────────────────

/** Remove a trailing media extension from any string (no path handling). */
function stripExt(value) {
  const s = String(value ?? '').trim();
  const ext = path.extname(s);
  return ext && VIDEO_EXT.has(ext.toLowerCase()) ? s.slice(0, -ext.length) : s;
}

/** Registry name of a file or path: basename WITHOUT media extension. */
function registryName(value) {
  return stripExt(path.basename(String(value ?? '').trim()));
}

/** Comparison key: registryName, lower-cased. */
const registryKey = (value) => registryName(value).toLowerCase();

function comparePaths(a, b) {
  if (a === b) return 0;
  return a < b ? -1 : 1;
}

function isPathInsideRoot(targetPath, rootPath) {
  const resolvedRoot = path.resolve(rootPath);
  const resolvedTarget = path.resolve(targetPath);
  const relative = path.relative(resolvedRoot, resolvedTarget);
  return relative !== '' && !relative.startsWith('..') && !path.isAbsolute(relative);
}

function isSameOrInsideRoot(targetPath, rootPath) {
  const resolvedRoot = path.resolve(rootPath);
  const resolvedTarget = path.resolve(targetPath);
  if (resolvedTarget === resolvedRoot) return true;
  return isPathInsideRoot(resolvedTarget, resolvedRoot);
}

// ── Tier 1: Redis ────────────────────────────────────────────────────────

async function redisLoad(playlistId) {
  const raw = await getRedis().get(redisKeyFor(playlistId));
  if (!raw) return null;
  try {
    return JSON.parse(raw);
  } catch {
    // Corrupt cache entry — treat as a miss rather than throwing.
    return null;
  }
}

async function redisWarm(playlistId, videoIds) {
  await getRedis().setex(
    redisKeyFor(playlistId),
    REGISTRY_CACHE_TTL_SECS,
    JSON.stringify(videoIds),
  );
}

/** Add a single video ID to the warm cache without a full reload/rewrite. */
async function redisAppend(playlistId, videoId) {
  try {
    const redis = getRedis();
    const key   = redisKeyFor(playlistId);
    const raw   = await redis.get(key);

    if (!raw) return; // nothing cached — next syncRegistry() rebuilds from PG/YouTube

    const ids = JSON.parse(raw);
    if (!ids.includes(videoId)) {
      ids.push(videoId);
      await redis.setex(key, REGISTRY_CACHE_TTL_SECS, JSON.stringify(ids));
    }
  } catch (err) {
    // Cache-write failures must never fail an upload job.
    console.warn(`[registry] Redis append failed for ${videoId}: ${err.message}`);
  }
}

// ── Folder cursor (last opened folder) ───────────────────────────────────

/** Returns { folderPath, finished } or null. Also reads the old plain-path value. */
async function getLastOpenedFolder(playlistId) {
  try {
    const raw = (await getRedis().get(lastFolderKeyFor(playlistId)))?.trim();
    if (!raw) return null;
    const value = raw.startsWith('{') ? JSON.parse(raw) : { folderPath: raw };
    const { folderPath, finished = false } = value;
    // The folder may since have been deleted; its sort position is still valid.
    if (typeof folderPath !== 'string' || !path.isAbsolute(folderPath)) return null;
    if (!isSameOrInsideRoot(folderPath, UPLOAD_ROOT_DIR)) return null;
    return { folderPath: path.resolve(folderPath), finished: Boolean(finished) };
  } catch (err) {
    console.warn(`[resume] Could not read last opened folder: ${err.message}`);
    return null;
  }
}

/** finished=true means the next job starts AFTER this folder. Never throws. */
async function saveLastOpenedFolder(playlistId, folderPath, finished = false) {
  if (!isSameOrInsideRoot(folderPath, UPLOAD_ROOT_DIR)) return false;
  try {
    await getRedis().setex(
      lastFolderKeyFor(playlistId),
      UPLOAD_LAST_FOLDER_TTL_SECS,
      JSON.stringify({ folderPath: path.resolve(folderPath), finished }),
    );
    return true;
  } catch (err) {
    console.warn(`[resume] Could not save last opened folder: ${err.message}`);
    return false;
  }
}

// ── Lazy folder discovery ────────────────────────────────────────────────

/**
 * Read ONE folder. A folder marked done whose mtime has not changed is served
 * from Redis without listing it. Returns null if it cannot be read.
 */
async function readFolder(playlistId, dir) {
  try {
    const { mtimeMs } = await fs.promises.stat(dir);

    try {
      const raw = await getRedis().hget(folderIndexKeyFor(playlistId), dir);
      const cached = raw ? JSON.parse(raw) : null;
      if (cached?.done && cached.mtimeMs === mtimeMs) {
        return { dir, mtimeMs, dirs: cached.dirs, files: [], done: true };
      }
    } catch (err) {
      console.warn(`[scanner] Folder index unavailable for ${dir}: ${err.message}`);
    }

    const entries = await fs.promises.readdir(dir, { withFileTypes: true });
    const dirs = [];
    const files = [];
    for (const entry of entries) {
      // Hidden entries are skipped; symlinks are neither isDirectory() nor isFile().
      if (entry.name.startsWith('.')) continue;
      if (entry.isDirectory()) {
        if (!SKIP_DIR_NAMES.has(entry.name)) dirs.push(entry.name);
      } else if (entry.isFile() && VIDEO_EXT.has(path.extname(entry.name).toLowerCase())) {
        files.push(path.join(dir, entry.name));
      }
    }
    return { dir, mtimeMs, dirs: dirs.sort(comparePaths), files: files.sort(comparePaths), done: false };
  } catch (err) {
    console.warn(`[scanner] Unreadable folder skipped (${dir}): ${err.message}`);
    return null;
  }
}

/** mtime is taken BEFORE listing, so files added mid-job force a rescan. */
async function saveFolderState(playlistId, folder, done) {
  try {
    const key = folderIndexKeyFor(playlistId);
    await getRedis().hset(key, folder.dir, JSON.stringify({
      mtimeMs: folder.mtimeMs, dirs: folder.dirs, done,
    }));
    await getRedis().expire(key, UPLOAD_LAST_FOLDER_TTL_SECS);
  } catch (err) {
    console.warn(`[scanner] Could not save folder state for ${folder.dir}: ${err.message}`);
  }
}

const segments = (dir) => path.relative(UPLOAD_ROOT_DIR, dir).split(path.sep).filter(Boolean);

/** Same order as the walk: parent first, then children sorted by name. */
function compareFolders(a, b) {
  const x = segments(a);
  const y = segments(b);
  for (let i = 0; i < Math.min(x.length, y.length); i += 1) {
    const result = comparePaths(x[i], y[i]);
    if (result !== 0) return result;
  }
  return x.length - y.length;
}

async function* walkFolders(playlistId, dir, depth, accept, prune) {
  const folder = await readFolder(playlistId, dir);
  if (!folder) return;
  if (accept(dir)) yield folder;
  if (depth >= UPLOAD_SCAN_MAX_DEPTH) return;

  for (const name of folder.dirs) {
    const child = path.join(dir, name);
    if (!prune(child)) yield* walkFolders(playlistId, child, depth + 1, accept, prune);
  }
}

/** Every folder once, starting at the cursor and wrapping around. */
async function* foldersFromCursor(playlistId, cursor) {
  const walk = (accept, prune) => walkFolders(playlistId, UPLOAD_ROOT_DIR, 0, accept, prune);
  if (!cursor) {
    yield* walk(() => true, () => false);
    return;
  }

  const { folderPath, finished } = cursor;
  const isAfter = (dir) => {
    const c = compareFolders(dir, folderPath);
    return c > 0 || (c === 0 && !finished);
  };

  // Cursor onwards: skip subtrees that sit entirely before it.
  yield* walk(isAfter, (child) =>
    compareFolders(child, folderPath) < 0 && !isSameOrInsideRoot(folderPath, child));
  // Wrap around: everything not covered above.
  yield* walk((dir) => !isAfter(dir), (child) => compareFolders(child, folderPath) > 0);
}

// ── Batch lock ───────────────────────────────────────────────────────────

/** Returns a release() function, or null if another batch holds the lock. */
async function acquireBatchLock(playlistId) {
  const redis = getRedis();
  const key = lockKeyFor(playlistId);
  const token = randomUUID();
  if (!(await redis.set(key, token, 'EX', UPLOAD_LOCK_TTL_SECS, 'NX'))) return null;

  // Renew/release only while we still own the lock.
  const ifOwner = (command, ...args) => redis.eval(
    `if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('${command}', KEYS[1], unpack(ARGV, 2)) end return 0`,
    1, key, token, ...args,
  );
  const heartbeat = setInterval(() => {
    ifOwner('expire', UPLOAD_LOCK_TTL_SECS)
      .catch((err) => console.warn(`[lock] Renew failed: ${err.message}`));
  }, (UPLOAD_LOCK_TTL_SECS * 1000) / 3);

  return async () => {
    clearInterval(heartbeat);
    try {
      await ifOwner('del');
    } catch (err) {
      console.warn(`[lock] Release failed (expires on its own): ${err.message}`);
    }
  };
}

// ── Per-name upload lock (check -> upload -> persist is one critical section)

const inFlight = new Set();

/**
 * Lock on one registry name, in-process AND in Redis (so it also holds across
 * worker processes). Returns release() or null if somebody else is already
 * uploading this name. If Redis is down the in-process lock still applies.
 */
async function acquireNameLock(playlistId, key) {
  const memKey = `${playlistId}::${key}`;
  if (inFlight.has(memKey)) return null;
  inFlight.add(memKey);

  const redisKey = nameLockKeyFor(playlistId, key);
  const token = randomUUID();
  let holdsRedis = false;

  try {
    const ok = await getRedis().set(redisKey, token, 'EX', NAME_LOCK_TTL_SECS, 'NX');
    if (!ok) {
      inFlight.delete(memKey);
      return null;
    }
    holdsRedis = true;
  } catch (err) {
    console.warn(`[lock] Redis name lock unavailable (${err.message}) — using in-process lock only`);
  }

  return async () => {
    inFlight.delete(memKey);
    if (!holdsRedis) return;
    try {
      await getRedis().eval(
        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) end return 0",
        1, redisKey, token,
      );
    } catch (err) {
      console.warn(`[lock] Name lock release failed (expires on its own): ${err.message}`);
    }
  };
}

// ── Tier 2: Postgres ─────────────────────────────────────────────────────

async function pgLoad(playlistId) {
  const { rows } = await db.query(
    'SELECT video_id FROM yt_registry WHERE playlist_id = $1',
    [playlistId],
  );
  return rows.map((r) => r.video_id);
}

async function pgUpsertBatch(playlistId, items) {
  // items: array of { videoId, title?, filename? }  OR plain string IDs
  const normalised = items.map((i) =>
    (typeof i === 'string' ? { videoId: i, title: null, filename: null } : i));
  if (!normalised.length) return;

  // De-dupe by videoId: a repeated ID inside one statement makes Postgres
  // throw "ON CONFLICT DO UPDATE command cannot affect row a second time".
  const unique = [...new Map(normalised.map((i) => [i.videoId, i])).values()];

  const ids       = unique.map((i) => i.videoId);
  // Never store a media extension, whatever the caller passed.
  const titles    = unique.map((i) => (i.title ? stripExt(i.title) : null));
  const filenames = unique.map((i) => (i.filename ? registryName(i.filename) : null));

  await db.query(
    `INSERT INTO yt_registry (video_id, playlist_id, title, filename, synced_at)
     SELECT unnest($1::text[]), $2::text, unnest($3::text[]), unnest($4::text[]), NOW()
     ON CONFLICT (video_id) DO UPDATE
       SET synced_at = NOW(),
           title     = COALESCE(EXCLUDED.title, yt_registry.title),
           filename  = COALESCE(EXCLUDED.filename, yt_registry.filename)`,
    [ids, playlistId, titles, filenames],
  );
}

/**
 * Durable record of a completed upload: `videos` + `yt_registry` in ONE
 * transaction. Idempotent (ON CONFLICT), so it is safe to replay.
 * The filename and title are ALWAYS stored without extension.
 *
 * Returns { duplicate: false } normally. If the unique index rejects the row
 * (the same name is already registered under a different video), returns
 * { duplicate: true } instead of throwing, so orphan replay cannot loop.
 */
async function persistUpload({ videoId, url, title, filename, groupedName = null, playlistId }) {
  const name       = registryName(filename);
  const cleanTitle = stripExt(title || '') || name;

  const client = await db.connect();
  try {
    await client.query('BEGIN');

    await client.query(
      `INSERT INTO videos (yt_url, yt_video_id, title, grouped_name)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (yt_video_id) DO NOTHING`,
      [url, videoId, cleanTitle, groupedName],
    );

    await client.query(
      `INSERT INTO yt_registry (video_id, playlist_id, title, filename, synced_at)
       VALUES ($1, $2, $3, $4, NOW())
       ON CONFLICT (video_id) DO UPDATE
         SET synced_at = NOW(),
             title     = EXCLUDED.title,
             filename  = EXCLUDED.filename`,
      [videoId, playlistId, cleanTitle, name],
    );

    await client.query('COMMIT');
    await cacheFilenames(playlistId, [name]);
    return { duplicate: false };
  } catch (e) {
    try { await client.query('ROLLBACK'); } catch { /* connection may be gone */ }
    if (e?.code === '23505' && e?.constraint === FILENAME_UNIQUE_INDEX) {
      console.error(
        `[registry] DUPLICATE: "${name}" is already registered for ${playlistId}; `
        + `YouTube video ${videoId} is an extra copy and should be deleted.`,
      );
      return { duplicate: true };
    }
    throw e;
  } finally {
    client.release();
  }
}

async function pgGetMeta(playlistId) {
  const { rows } = await db.query(
    'SELECT last_full_sync, total_videos FROM yt_registry_meta WHERE playlist_id = $1',
    [playlistId],
  );
  return rows[0] ?? null;
}

async function pgSetMeta(playlistId, total) {
  await db.query(
    `INSERT INTO yt_registry_meta (playlist_id, last_full_sync, total_videos, updated_at)
     VALUES ($1, NOW(), $2, NOW())
     ON CONFLICT (playlist_id) DO UPDATE
       SET last_full_sync = NOW(), total_videos = $2, updated_at = NOW()`,
    [playlistId, total],
  );
}

async function pgNeedsRefresh(playlistId) {
  const meta = await pgGetMeta(playlistId);
  if (!meta || meta.total_videos === 0) return true;
  const ageHours = (Date.now() - new Date(meta.last_full_sync).getTime()) / 3_600_000;
  return ageHours > REGISTRY_PG_SYNC_MAX_AGE_H;
}

// ── Self-healing: strip extensions that older code stored ────────────────

let namesRepaired = false;

/**
 * Once per process: rewrite yt_registry.filename values that still carry a
 * media extension. Never throws (e.g. if rewriting would collide with the
 * unique index, the duplicates need cleaning first — see registry_migration.sql;
 * lookups still work meanwhile because they are extension-insensitive).
 */
async function repairRegistryNames(log) {
  if (namesRepaired) return 0;
  namesRepaired = true;
  try {
    const { rowCount } = await db.query(
      `UPDATE yt_registry
          SET filename = regexp_replace(filename, $1::text, '', 'i')
        WHERE filename ~* $1::text`,
      [EXT_REGEX],
    );
    if (rowCount) await log.warn(`[registry] Stripped media extension from ${rowCount} stored filename(s)`);
    return rowCount;
  } catch (err) {
    await log.warn(`[registry] Could not repair stored filenames: ${err.message}`);
    return 0;
  }
}

// ── Orphaned uploads (uploaded to YouTube, Postgres write failed) ─────────

/** Park an upload record in Redis. Returns true if it was stored. */
async function queueOrphan(record) {
  try {
    await getRedis().hset(ORPHAN_KEY, record.videoId, JSON.stringify(record));
    return true;
  } catch (err) {
    // Last resort: both PG and Redis are down. Make it impossible to miss.
    console.error(
      `[registry] CRITICAL: could not queue orphan upload — recover manually: ${JSON.stringify(record)} (${err.message})`,
    );
    return false;
  }
}

async function listOrphans() {
  const all = await getRedis().hgetall(ORPHAN_KEY);
  const out = [];
  for (const [videoId, raw] of Object.entries(all)) {
    try {
      out.push(JSON.parse(raw));
    } catch {
      console.warn(`[registry] Corrupt orphan entry for ${videoId} — leaving in ${ORPHAN_KEY}`);
    }
  }
  return out;
}

/**
 * Replay parked uploads into Postgres. Call at worker startup and at the
 * start of every upload job, BEFORE any dedup check or upload.
 * Never throws: failures leave the entry queued for the next attempt.
 */
async function recoverOrphans(log) {
  let orphans;
  try {
    orphans = await listOrphans();
  } catch (err) {
    console.warn(`[registry] Could not read orphan queue: ${err.message}`);
    return 0;
  }
  if (!orphans.length) return 0;

  await log.warn(`[registry] ${orphans.length} orphaned upload(s) found — syncing to Postgres first`);

  let recovered = 0;
  for (const o of orphans) {
    try {
      await persistUpload(o);
      await getRedis().hdel(ORPHAN_KEY, o.videoId);
      await redisAppend(o.playlistId, o.videoId);
      recovered += 1;
      await log.info(`[registry] Recovered orphan ${o.videoId} (${registryName(o.filename)})`);
    } catch (err) {
      await log.warn(`[registry] Orphan ${o.videoId} still not recoverable: ${err.message}`);
    }
  }
  return recovered;
}

// ── Filename duplicate check ─────────────────────────────────────────────

/** Stores registry KEYS (stem, lower-case). Never throws. */
async function cacheFilenames(playlistId, filenames) {
  const names = [...new Set(filenames.filter(Boolean).map(registryKey).filter(Boolean))];
  if (!names.length) return;
  try {
    const key = filenamesKeyFor(playlistId);
    await getRedis().sadd(key, ...names);
    await getRedis().expire(key, REGISTRY_CACHE_TTL_SECS);
  } catch (err) {
    console.warn(`[registry] Could not cache filenames: ${err.message}`);
  }
}

/**
 * Which of these names are already uploaded? Accepts file names, paths or
 * titles, with or without extension. Returns a Set of registry KEYS
 * (stem, lower-case) — test membership with registryKey(x).
 *   1. Redis set
 *   2. ONE Postgres query for the misses, matching stored filename OR title
 *      with any media extension stripped (so legacy rows still match)
 *   3. Orphan queue (on YouTube, Postgres write still pending)
 * A Redis miss is never trusted on its own. Throws if Postgres fails, so
 * nothing is uploaded unchecked.
 */
async function findKnownFilenames(playlistId, filenames) {
  const names = [...new Set(filenames.map(registryKey).filter(Boolean))];
  const known = new Set();
  if (!names.length) return known;

  try {
    const pipeline = getRedis().pipeline();
    names.forEach((n) => pipeline.sismember(filenamesKeyFor(playlistId), n));
    (await pipeline.exec()).forEach(([err, hit], i) => {
      if (!err && hit) known.add(names[i]);
    });
  } catch (err) {
    console.warn(`[registry] Redis filename check failed: ${err.message}`);
  }

  const misses = names.filter((n) => !known.has(n));
  if (!misses.length) return known;

  const { rows } = await db.query(
    `SELECT LOWER(regexp_replace(COALESCE(filename, ''), $3::text, '', 'i')) AS f,
            LOWER(regexp_replace(COALESCE(title, ''),    $3::text, '', 'i')) AS t
       FROM yt_registry
      WHERE playlist_id = $1
        AND (LOWER(regexp_replace(COALESCE(filename, ''), $3::text, '', 'i')) = ANY($2::text[])
          OR LOWER(regexp_replace(COALESCE(title, ''),    $3::text, '', 'i')) = ANY($2::text[]))`,
    [playlistId, misses, EXT_REGEX],
  );
  const inPg = new Set(rows.flatMap((r) => [r.f, r.t]).filter(Boolean));
  const found = misses.filter((n) => inPg.has(n));

  try {
    for (const o of await listOrphans()) {
      if (o.playlistId !== playlistId) continue;
      for (const candidate of [o.filename, o.title]) {
        const k = registryKey(candidate ?? '');
        if (k && misses.includes(k)) found.push(k);
      }
    }
  } catch { /* orphan queue unreadable — PG result is still valid */ }

  found.forEach((n) => known.add(n));
  await cacheFilenames(playlistId, found);
  return known;
}

async function check_if_filename_exists_in_registry(playlistId, filename) {
  const known = await findKnownFilenames(playlistId, [filename]);
  return known.has(registryKey(filename));
}

// ── Tier 3: YouTube API ──────────────────────────────────────────────────

async function resolvePlaylistId(log) {
  if (PLAYLIST_ID_ENV) return PLAYLIST_ID_ENV;

  try {
    const cached = await getRedis().get('yt:uploads_playlist_id');
    if (cached) return cached;
  } catch (err) {
    console.warn(`[registry] Could not read cached playlist ID from Redis: ${err.message}`);
  }

  const yt  = google.youtube({ version: 'v3', auth: ytAuth() });
  const res = await yt.channels.list({ part: ['contentDetails'], mine: true });
  await incrementQuota(1);

  const id = res.data.items?.[0]?.contentDetails?.relatedPlaylists?.uploads;
  if (!id) throw new Error('Could not resolve uploads playlist ID from YouTube API');

  try {
    await getRedis().setex('yt:uploads_playlist_id', 86400, id);
  } catch (err) {
    console.warn(`[registry] Could not cache playlist ID in Redis: ${err.message}`);
  }
  if (log) await log.info(`[registry] Resolved uploads playlist: ${id}`);
  return id;
}

async function syncFromYouTube(playlistId, jobId, log) {
  await log.info(`[registry] job=${jobId} tier=YouTube — starting paginated sync`);
  const yt     = google.youtube({ version: 'v3', auth: ytAuth() });
  const allIds = [];
  let pageToken;
  let pageNum  = 0;
  let complete = true;

  do {
    if (await isQuotaExhausted()) {
      complete = false;
      await log.warn(`[registry] job=${jobId} quota hit mid-sync after page ${pageNum}`);
      break;
    }

    const res = await yt.playlistItems.list({
      part: ['contentDetails', 'snippet'], playlistId, maxResults: 50, pageToken,
    });
    await incrementQuota(1);
    pageNum += 1;

    const items = (res.data.items ?? [])
      .map((i) => ({
        videoId:  i.contentDetails?.videoId,
        title:    i.snippet?.title ?? null,
        filename: null,
      }))
      .filter((i) => i.videoId);

    allIds.push(...items.map((i) => i.videoId));
    await pgUpsertBatch(playlistId, items);

    pageToken = res.data.nextPageToken ?? undefined;
    console.log(`[registry] job=${jobId} page ${pageNum} synced — ${items.length} items, total: ${allIds.length}`);
  } while (pageToken);

  if (complete) {
    await pgSetMeta(playlistId, allIds.length);
    await log.info(`[registry] job=${jobId} YouTube sync complete — ${allIds.length} videos`);
  } else {
    // Do NOT stamp last_full_sync on a partial sync — that would make PG look
    // fresh for 24h while videos are missing.
    await log.warn(`[registry] job=${jobId} partial sync (${allIds.length} videos) — NOT marking PG as fresh`);
  }
  return allIds;
}

/**
 * Resolve the full set of known video IDs for the uploads playlist, using
 * the cheapest tier that has fresh-enough data: Redis → Postgres → YouTube.
 * Returns a Set<string> of video IDs.
 */
async function syncRegistry(jobId, log, { forceSync = false } = {}) {
  const quotaUsed = await getQuotaUsed();
  const quotaLeft = Math.max(0, QUOTA_DAILY_LIMIT - quotaUsed);
  await log.info(`[registry] job=${jobId} quota=${quotaUsed}/${QUOTA_DAILY_LIMIT} left=${quotaLeft}`);

  const playlistId = await resolvePlaylistId(log);

  // Tier 1: Redis
  if (!forceSync) {
    try {
      const redisIds = await redisLoad(playlistId);
      if (redisIds) {
        await log.info(`[registry] job=${jobId} tier=Redis hit — ${redisIds.length} videos`);
        return new Set(redisIds);
      }
      await log.info(`[registry] job=${jobId} tier=Redis miss — checking PG`);
    } catch (err) {
      await log.warn(`[registry] job=${jobId} tier=Redis error (${err.message}) — checking PG`);
    }
  }

  // Tier 2: Postgres
  const pgIds       = await pgLoad(playlistId);
  const needRefresh = forceSync || await pgNeedsRefresh(playlistId);

  if (pgIds.length > 0 && !needRefresh) {
    await log.info(`[registry] job=${jobId} tier=PG hit — ${pgIds.length} videos`);
    try {
      await redisWarm(playlistId, pgIds);
    } catch (err) {
      console.warn(`[registry] Could not warm Redis cache: ${err.message}`);
    }
    return new Set(pgIds);
  }

  await log.info(pgIds.length > 0
    ? `[registry] job=${jobId} tier=PG stale — refreshing from YouTube`
    : `[registry] job=${jobId} tier=PG miss — syncing from YouTube`);

  // Tier 3: YouTube API
  if (quotaUsed >= QUOTA_DAILY_LIMIT) {
    if (pgIds.length > 0) {
      await log.warn(`[registry] job=${jobId} quota exhausted — falling back to stale PG`);
      try {
        await redisWarm(playlistId, pgIds);
      } catch (err) {
        console.warn(`[registry] Could not warm Redis cache: ${err.message}`);
      }
      return new Set(pgIds);
    }
    const resetsAt = quotaResetsAt();
    await log.error(`[registry] job=${jobId} quota exhausted and PG empty — resets ${resetsAt.toISOString()}`);
    throw new Error('QUOTA_EXHAUSTED');
  }

  const ytIds  = await syncFromYouTube(playlistId, jobId, log);
  const merged = [...new Set([...pgIds, ...ytIds])];
  try {
    await redisWarm(playlistId, merged);
  } catch (err) {
    console.warn(`[registry] Could not warm Redis cache: ${err.message}`);
  }
  await log.info(`[registry] job=${jobId} registry ready — ${merged.length} total videos`);
  return new Set(merged);
}

// ── Filesystem guard & recursive discovery ───────────────────────────────

/**
 * Confirms the media directory the workers read from is actually mounted
 * and readable.
 */
async function check_if_dir_is_accessible(dir) {
  try {
    console.log(`[registry] Checking if directory is accessible: ${dir}`);
    await fs.promises.access(dir, fs.constants.R_OK);
    console.log(`[registry] Directory is accessible: ${dir}`);
    return true;
  } catch {
    console.log(`[registry] Directory is not accessible: ${dir}`);
    return false;
  }
}

// ── Batch job ─────────────────────────────────────────────────────────────

const isQuotaError = (message) => [
  'exceeded the number of videos',
  'The request cannot be completed because you have exceeded',
  'Quota exceeded',
  'QUOTA_EXHAUSTED',
].some((text) => message.includes(text));

const emptyResult = (stopReason, extra = {}) => ({
  results: [], uploaded: 0, skipped: 0, errors: 0, stopReason, ...extra,
});

async function handleBatch(job) {
  const log = new Logger('worker3:batch', job);
  const jobData = job?.data ?? {};
  const batchSize = parsePositiveInt(jobData.batchSize, UPLOAD_BATCH_SIZE, { min: 1, max: 500 });

  await log.info(`━━ Batch upload start ━━ root=${UPLOAD_ROOT_DIR} batchSize=${batchSize}`);

  if (!process.env.YT_CLIENT_ID || !process.env.YT_REFRESH_TOKEN) {
    await log.error('Missing YT credentials in environment');
    throw new Error('Missing YT credentials');
  }

  if (!(await check_if_dir_is_accessible(UPLOAD_ROOT_DIR))) {
    await log.error(`Upload root dir not accessible: ${UPLOAD_ROOT_DIR}`);
    return emptyResult('upload_dir_inaccessible', { abortReason: 'upload_dir_inaccessible' });
  }

  // No 'unknown' fallback: the lock, folder cursor, dedup lookups and saved
  // records must all use the SAME real playlist ID or duplicates slip through.
  let playlistId;
  try {
    playlistId = await resolvePlaylistId(log);
  } catch (err) {
    await log.error(`Cannot resolve uploads playlist ID: ${err.message}`);
    return emptyResult('playlist_unresolved', { abortReason: 'playlist_unresolved' });
  }

  const release = await acquireBatchLock(playlistId);
  if (!release) {
    await log.warn('Another batch is already running — nothing to do');
    return emptyResult('batch_already_running');
  }

  try {
    return await runBatch(job, log, playlistId, batchSize);
  } finally {
    await release();
  }
}

async function runBatch(job, log, playlistId, batchSize) {
  // Fix legacy rows, then replay uploads that reached YouTube but not
  // Postgres — both BEFORE any dedup check.
  await repairRegistryNames(log);
  await recoverOrphans(log);

  // job.data.forceRescan: forget folder progress and filename cache.
  if (job?.data?.forceRescan) {
    await getRedis().del(
      lastFolderKeyFor(playlistId), folderIndexKeyFor(playlistId), filenamesKeyFor(playlistId),
    );
  }

  const results = [];
  let uploaded = 0;
  let skipped = 0;
  let errors = 0;
  let attempts = 0;
  let stopReason = 'completed';
  let registry = null;

  const cursor = await getLastOpenedFolder(playlistId);

  for await (const folder of foldersFromCursor(playlistId, cursor)) {
    if (folder.done) continue;
    if (!folder.files.length) {
      await saveFolderState(playlistId, folder, true);
      continue;
    }

    // Sync once, and only when there is a folder to check. It runs first so
    // titles pulled from YouTube are included in the duplicate check.
    if (!registry) {
      try {
        registry = await syncRegistry(job.id, log, { forceSync: Boolean(job?.data?.forceRegistrySync) });
      } catch (err) {
        if (err.message !== 'QUOTA_EXHAUSTED') throw err;
        return emptyResult('quota_exhausted', { abortReason: 'quota_exhausted' });
      }
    }

    // Keys are extension-less and lower-case on BOTH sides of this comparison.
    const known = await findKnownFilenames(playlistId, folder.files);
    const pending = folder.files.filter((f) => !known.has(registryKey(f)));
    skipped += folder.files.length - pending.length;

    if (!pending.length) {
      await saveFolderState(playlistId, folder, true);
      continue;
    }

    await saveLastOpenedFolder(playlistId, folder.dir);
    await log.info(`Folder ${folder.dir}: ${pending.length} pending`);

    let clean = true;       // no errors or unreadable files
    let finished = true;    // every pending file was looked at

    for (const file of pending) {
      if (attempts >= batchSize) {
        finished = false;
        break;
      }
      if (await isQuotaExhausted()) {
        await log.error(`Quota exhausted (${await getQuotaUsed()}/${QUOTA_DAILY_LIMIT}) — stopping`);
        stopReason = 'quota_exhausted';
        finished = false;
        break;
      }

      const filename = path.basename(file);
      try {
        try {
          await fs.promises.access(file, fs.constants.R_OK);
        } catch {
          clean = false;
          skipped++;
          results.push({ file, status: 'skipped', reason: 'unreadable' });
          continue;
        }

        // Re-check right before upload (same stem with another extension or
        // case, other jobs, files uploaded earlier in this very batch).
        if (await check_if_filename_exists_in_registry(playlistId, filename)) {
          skipped++;
          results.push({ file, status: 'skipped', reason: 'filename_exists' });
          continue;
        }

        attempts++;
        // uploadVideo re-checks under a per-name lock and may still skip.
        const r = await uploadVideo(file, registryName(file), log);

        if (r.status === 'skipped') {
          attempts--;
          skipped++;
          results.push({ file, ...r });
          continue;
        }

        if (r.videoId) registry.add(r.videoId);
        uploaded++;
        results.push({ file, ...r, status: 'ok' });
        await cacheFilenames(playlistId, [file]);

        if (r.orphaned) {
          await log.warn(`${filename} (${r.videoId}) is on YouTube but parked in the orphan queue`);
        } else if (r.duplicateOnYouTube) {
          await log.error(`${filename} (${r.videoId}) duplicated an existing registry entry — delete this extra video on YouTube`);
        } else if (r.videoId) {
          // persistUpload (inside uploadVideo) already wrote yt_registry.
          await redisAppend(playlistId, r.videoId);
        }
      } catch (err) {
        const message = err?.message ?? String(err);
        errors++;
        clean = false;
        results.push({ file, status: 'error', error: message });

        if (isQuotaError(message)) {
          await log.error('Quota exhausted during upload — stopping batch cleanly');
          stopReason = 'quota_exhausted';
          finished = false;
          break;
        }
        await log.error(`Error uploading ${file}: ${message}`);
      }
    }

    // A folder with failures is moved past too, so it cannot block the queue;
    // it is not marked done, so it is retried when the walk wraps around.
    if (finished) await saveLastOpenedFolder(playlistId, folder.dir, true);
    await saveFolderState(playlistId, folder, finished && clean);

    if (stopReason === 'quota_exhausted' || attempts >= batchSize) break;
  }

  if (!results.length && stopReason === 'completed') stopReason = 'no_pending_media';

  await log.info(`Batch complete: ${uploaded} uploaded, ${skipped} skipped, ${errors} errors (stopReason=${stopReason})`);
  return { results, uploaded, skipped, errors, stopReason };
}

module.exports = {
  handleBatch,
  syncRegistry,
  pgUpsertBatch,
  pgSetMeta,
  pgGetMeta,
  persistUpload,
  queueOrphan,
  recoverOrphans,
  repairRegistryNames,
  resolvePlaylistId,
  findKnownFilenames,
  check_if_filename_exists_in_registry,
  check_if_dir_is_accessible,
  cacheFilenames,
  acquireNameLock,
  registryName,
  registryKey,
  stripExt,
  redisAppend,
  getLastOpenedFolder,
  saveLastOpenedFolder,
};