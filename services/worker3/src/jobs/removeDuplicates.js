'use strict';
require('dotenv/config');

/**
 * Delete duplicate videos from YouTube, keeping the FIRST uploaded copy.
 *
 * Source: yt_registry_duplicates (filled by migrate.js). For every group the
 * real upload time (snippet.publishedAt) is read from YouTube, the earliest
 * video is kept and every later one is deleted. If YouTube disagrees with the
 * database's idea of "oldest", YouTube wins and the registry name is moved to
 * the true first upload.
 *
 * Use it as a module (maintenance.js does):
 *   const { removeDuplicates, listPending } = require('./removeDuplicates');
 *   await removeDuplicates({ execute: false });            // dry run
 *   await removeDuplicates({ execute: true, limit: 20 });  // really delete
 *
 * Or from the command line:
 *   node removeDuplicates.js [--execute] [--limit=N]
 *
 * Quota: videos.delete costs 50 units. It stops when the daily quota can't
 * cover another delete; run again after the quota resets.
 * Auth: deleting needs the full "youtube" OAuth scope; a token created with
 * only youtube.upload gets 403 insufficientPermissions.
 */

const { db }     = require('../lib/db');
const { getRedis } = require('../lib/redis');
const { ytAuth } = require('../lib/ytAuth');
const { incrementQuota, getQuotaUsed, QUOTA_DAILY_LIMIT } = require('../lib/quota');

const DELETE_COST = 50;

const chunk = (arr, n) => Array.from({ length: Math.ceil(arr.length / n) }, (_, i) => arr.slice(i * n, i * n + n));

/** Duplicates not yet deleted from YouTube. */
async function listPending() {
  const { rows } = await db.query(
    `SELECT video_id, playlist_id, filename, kept_video_id, detected_at
       FROM yt_registry_duplicates
      WHERE NOT deleted_from_youtube
      ORDER BY filename, detected_at`,
  );
  return rows;
}

async function loadGroups() {
  const groups = new Map();
  for (const r of await listPending()) {
    const key = `${r.playlist_id}::${r.kept_video_id}`;
    if (!groups.has(key)) {
      groups.set(key, {
        playlistId: r.playlist_id,
        filename: r.filename,
        ids: new Set([r.kept_video_id]),
      });
    }
    groups.get(key).ids.add(r.video_id);
  }
  return [...groups.values()];
}

/** id -> publishedAt for every video that still exists on YouTube. */
async function fetchPublishedAt(yt, ids) {
  const found = new Map();
  for (const part of chunk(ids, 50)) {
    const res = await yt.videos.list({ part: ['snippet'], id: part, maxResults: 50 });
    await incrementQuota(1);
    for (const v of res.data.items ?? []) found.set(v.id, v.snippet?.publishedAt ?? '');
  }
  return found;
}

/** Forget a deleted video in Postgres; make sure the keeper owns the name. */
async function finalize({ playlistId, filename }, deletedId, keeperId) {
  const client = await db.connect();
  try {
    await client.query('BEGIN');
    await client.query('DELETE FROM public.videos WHERE yt_video_id = $1', [deletedId]);
    await client.query('DELETE FROM yt_registry WHERE video_id = $1', [deletedId]);
    await client.query(
      'UPDATE yt_registry_duplicates SET deleted_from_youtube = TRUE WHERE video_id = $1',
      [deletedId],
    );
    // The keeper is not a duplicate (it may have been listed as one if
    // YouTube's upload order differs from the database's).
    await client.query('DELETE FROM yt_registry_duplicates WHERE video_id = $1', [keeperId]);
    // Give the keeper the registry name if it doesn't have it yet.
    await client.query(
      `UPDATE yt_registry
          SET filename = $2
        WHERE video_id = $1 AND filename IS NULL AND $2::text IS NOT NULL
          AND NOT EXISTS (
            SELECT 1 FROM yt_registry
             WHERE playlist_id = $3 AND LOWER(filename) = LOWER($2::text))`,
      [keeperId, filename, playlistId],
    );
    await client.query('COMMIT');
  } catch (err) {
    try { await client.query('ROLLBACK'); } catch { /* connection may be gone */ }
    throw err;
  } finally {
    client.release();
  }
}

/**
 * @param {{execute?: boolean, limit?: number, log?: (line: string) => void}} opts
 * @returns {Promise<{execute:boolean, count:number, failed:number, stoppedEarly:boolean,
 *                    stopReason:string|null, groups:object[]}>}
 *   count = videos deleted (execute) or that would be deleted (dry run)
 */
async function removeDuplicates({ execute = false, limit = Infinity, log = () => {} } = {}) {
  const max = Number.isFinite(Number(limit)) && Number(limit) > 0 ? Number(limit) : Infinity;
  const summary = { execute, count: 0, failed: 0, stoppedEarly: false, stopReason: null, groups: [] };

  log(execute ? 'EXECUTE: videos will be deleted' : 'DRY RUN: nothing will be deleted');

  const groups = await loadGroups();
  if (!groups.length) {
    log('No pending duplicates in yt_registry_duplicates.');
    return summary;
  }

  const { google } = require('googleapis');
  const yt = google.youtube({ version: 'v3', auth: ytAuth() });
  const published = await fetchPublishedAt(yt, groups.flatMap((g) => [...g.ids]));

  const touchedPlaylists = new Set();
  const stop = (reason) => {
    summary.stoppedEarly = true;
    summary.stopReason = reason;
    log(`Stopping: ${reason}`);
  };

  for (const g of groups) {
    if (summary.stoppedEarly) break;

    const present = [...g.ids]
      .filter((id) => published.has(id))
      .sort((a, b) => (published.get(a) || '').localeCompare(published.get(b) || '') || a.localeCompare(b));
    const gone = [...g.ids].filter((id) => !published.has(id));

    const entry = { filename: g.filename, playlistId: g.playlistId, keep: null, keepPublishedAt: null, delete: [] };
    summary.groups.push(entry);

    if (!present.length) {
      entry.note = 'none of its videos exist on YouTube any more — check manually';
      log(`SKIP "${g.filename}": ${entry.note}`);
      continue;
    }

    const keeper = present[0];
    entry.keep = keeper;
    entry.keepPublishedAt = published.get(keeper);
    log(`"${g.filename}": keep ${keeper} (${entry.keepPublishedAt})`);

    // Videos already gone from YouTube only need the database tidied.
    for (const id of gone) {
      entry.delete.push({ id, status: 'already_gone' });
      log(`  already deleted on YouTube: ${id}`);
      if (execute) await finalize(g, id, keeper);
    }

    for (const id of present.slice(1)) {
      if (summary.count >= max) { stop(`limit of ${max} reached`); break; }
      const item = { id, publishedAt: published.get(id), status: 'planned' };
      entry.delete.push(item);

      if (!execute) {
        summary.count++;
        log(`  would delete ${id} (${item.publishedAt})`);
        continue;
      }

      if (QUOTA_DAILY_LIMIT - (await getQuotaUsed()) < DELETE_COST) {
        item.status = 'not_attempted';
        stop('not enough quota left for another delete — run again after it resets');
        break;
      }

      try {
        await yt.videos.delete({ id });
        await incrementQuota(DELETE_COST);
        item.status = 'deleted';
      } catch (err) {
        const status = err?.code ?? err?.response?.status;
        if (status === 404) {
          item.status = 'already_gone';
        } else if (status === 403) {
          item.status = 'failed';
          item.error = err.message;
          summary.failed++;
          stop(`403 from YouTube (${err.message}) — token lacks the "youtube" scope or quota is exhausted`);
          break;
        } else {
          item.status = 'failed';
          item.error = err.message;
          summary.failed++;
          log(`  FAILED ${id}: ${err.message}`);
          continue;
        }
      }

      await finalize(g, id, keeper);
      touchedPlaylists.add(g.playlistId);
      if (item.status === 'deleted') summary.count++;
      log(`  ${item.status} ${id}`);
    }
  }

  // Cached video-ID / filename sets may list deleted videos; they rebuild themselves.
  if (execute) {
    for (const p of touchedPlaylists) {
      try {
        await getRedis().del(`yt:registry:${p}`, `yt:registry_filenames:${p}`);
      } catch (err) {
        log(`Could not clear Redis cache for ${p}: ${err.message}`);
      }
    }
  }

  log(`${execute ? 'Deleted' : 'Would delete'} ${summary.count} video(s).`);
  return summary;
}

module.exports = { removeDuplicates, listPending };

// ── CLI ───────────────────────────────────────────────────────────────────
if (require.main === module) {
  const execute = process.argv.includes('--execute');
  const limit = Number((process.argv.find((a) => a.startsWith('--limit=')) || '').split('=')[1]) || Infinity;
  removeDuplicates({ execute, limit, log: (l) => console.log(l) })
    .then(() => process.exit(0))
    .catch((err) => {
      console.error('removeDuplicates failed:', err);
      process.exit(1);
    });
}