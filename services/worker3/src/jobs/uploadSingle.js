'use strict';
require('dotenv/config');
const fs         = require('fs');
const path       = require('path');
const { google } = require('googleapis');
const { ytAuth } = require('../lib/ytAuth');
const { incrementQuota } = require('../lib/quota');

// Required lazily: uploadBatch.js requires this file, so a top-level require
// would be circular and leave these functions undefined.
const registry = () => require('./uploadBatch');

const DB_WRITE_ATTEMPTS = Math.max(1, Number(process.env.DB_WRITE_ATTEMPTS) || 3);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * Upload one file to YouTube and record it.
 *
 * NAMING: the registry name, the YouTube title and the stored title are all the
 * file name WITHOUT its media extension. The extension never reaches YouTube,
 * Postgres or Redis.
 *
 * DEDUP (before ANY YouTube call), all under one per-name lock that is held
 * until the upload has been recorded:
 *   - lock on the registry name (in-process + Redis, so it spans workers)
 *   - registry check on the file name AND the title (Redis -> Postgres -> orphans)
 * Skips return { status: 'skipped', reason } and make no YouTube call.
 *
 * Once YouTube has accepted the video this function NEVER throws because of a
 * bookkeeping failure — throwing would make the caller/queue retry and create
 * a duplicate video. The DB write is retried; if it still fails the record is
 * parked in Redis (yt:orphaned_uploads) and replayed on the next job / startup.
 * The return value carries `orphaned: true` in that case.
 */
async function uploadVideo(filePath, title, log) {
  const { registryName, registryKey, stripExt } = registry();

  const realName    = path.basename(filePath);          // for logs only
  const name        = registryName(filePath);           // stored + compared
  const cleanTitle  = stripExt(title || '') || name;    // YouTube + stored title
  const groupedName = path.basename(path.dirname(filePath));

  // Resolved BEFORE uploading, so a failure here cannot leave an unrecorded
  // video on YouTube. Same ID the duplicate check and the record use.
  const playlistId = await registry().resolvePlaylistId(log);

  // ── 0. Lock + dedup guard ────────────────────────────────────────────────
  const release = await registry().acquireNameLock(playlistId, registryKey(name));
  if (!release) {
    await log.warn(`"${name}" is already being uploaded by another job — skipping (no YouTube call made)`);
    return { status: 'skipped', reason: 'upload_in_progress', filename: name };
  }

  try {
    // Check both the file name and the title: a hit on either means "exists".
    const candidates = [...new Set([name, cleanTitle].filter(Boolean))];
    const known = await registry().findKnownFilenames(playlistId, candidates);
    if (candidates.some((c) => known.has(registryKey(c)))) {
      await log.warn(`"${name}" already exists in registry — skipping upload (no YouTube call made)`);
      return { status: 'skipped', reason: 'filename_exists', filename: name };
    }

    const yt  = google.youtube({ version: 'v3', auth: ytAuth() });
    const prv = process.env.PRIVACY_STATUS ?? 'unlisted';

    // ── 1. Upload (stream is ALWAYS destroyed, success or failure) ─────────
    const stream = fs.createReadStream(filePath);
    let res;
    try {
      res = await yt.videos.insert({
        part: ['snippet', 'status'],
        requestBody: {
          snippet: { title: cleanTitle, description: '' },
          status:  { privacyStatus: prv, selfDeclaredMadeForKids: false },
        },
        media: { body: stream },
      });
    } finally {
      if (!stream.destroyed) stream.destroy();
    }

    const videoId = res.data.id;
    const url     = `https://youtu.be/${videoId}`;
    await log.info(`Uploaded ${realName} → ${url}`);

    // Make the name visible to every dedup check immediately, even if the
    // Postgres write below fails (cacheFilenames never throws).
    await registry().cacheFilenames(playlistId, [name]);

    // Quota bookkeeping must not be able to lose an already-uploaded video.
    try {
      await incrementQuota(1600);
    } catch (err) {
      await log.warn(`Quota counter update failed after upload of ${videoId}: ${err.message}`);
    }

    // ── 2. Persist (retry, then park in Redis if PG is unavailable) ────────
    const record = {
      videoId, url, filename: name, groupedName, playlistId,
      title: cleanTitle,
      uploadedAt: new Date().toISOString(),
    };

    let lastErr;
    for (let attempt = 1; attempt <= DB_WRITE_ATTEMPTS; attempt++) {
      try {
        const saved = await registry().persistUpload(record);
        if (saved?.duplicate) {
          await log.error(`Video ${videoId} (${name}) duplicates an existing registry entry — delete the extra copy on YouTube`);
        }
        return {
          status: 'uploaded', url, videoId, filename: name, title: cleanTitle,
          orphaned: false, duplicateOnYouTube: Boolean(saved?.duplicate),
        };
      } catch (err) {
        lastErr = err;
        await log.warn(`DB write for ${videoId} failed (attempt ${attempt}/${DB_WRITE_ATTEMPTS}): ${err.message}`);
        if (attempt < DB_WRITE_ATTEMPTS) await sleep(500 * attempt);
      }
    }

    const queued = await registry().queueOrphan(record);
    await log.error(
      queued
        ? `Video ${videoId} (${name}) is on YouTube but NOT in Postgres — queued in Redis, will be synced before the next upload/startup. Cause: ${lastErr.message}`
        : `Video ${videoId} (${name}) is on YouTube but NOT in Postgres AND Redis queue failed — manual recovery needed: ${JSON.stringify(record)}`,
    );
    return {
      status: 'uploaded', url, videoId, filename: name, title: cleanTitle,
      orphaned: true, orphanQueued: queued,
    };
  } finally {
    await release();
  }
}

async function handleSingle(job) {
  const { Logger } = require('../lib/logger');
  const log = new Logger('worker3:single', job);
  const { filePath, title } = job.data;
  await log.info(`Single upload: ${filePath}`);

  // Fix legacy rows, then replay parked uploads, so the dedup check inside
  // uploadVideo sees everything.
  await registry().repairRegistryNames(log);
  await registry().recoverOrphans(log);

  return uploadVideo(filePath, title, log);
}

module.exports = { uploadVideo, handleSingle };