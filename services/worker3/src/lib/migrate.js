'use strict';
const { db } = require('./db');

// Must match UPLOAD_MEDIA_EXTENSIONS in uploadBatch.js (same defaults).
const MEDIA_EXTENSIONS = (() => {
  const defaults = ['mp4', 'mkv', 'mov', 'avi', 'flv', 'wmv'];
  const raw = process.env.UPLOAD_MEDIA_EXTENSIONS;
  if (!raw || typeof raw !== 'string') return defaults;
  const parsed = raw
    .split(',')
    .map((e) => e.trim().toLowerCase().replace(/^\./, '').replace(/[^a-z0-9]/g, ''))
    .filter(Boolean);
  return parsed.length ? parsed : defaults;
})();

// Postgres regex: a media extension at the end of a string.
const EXT_REGEX = `\\.(${MEDIA_EXTENSIONS.join('|')})$`;

// Must match FILENAME_UNIQUE_INDEX in uploadBatch.js.
const UNIQUE_INDEX = 'yt_registry_playlist_filename_key';

const MIGRATION = `
BEGIN;
  -- Core registry
  CREATE TABLE IF NOT EXISTS yt_registry (
    video_id     TEXT        PRIMARY KEY,
    playlist_id  TEXT        NOT NULL,
    title        TEXT,
    filename     TEXT,
    added_at     TIMESTAMPTZ DEFAULT NOW(),
    synced_at    TIMESTAMPTZ DEFAULT NOW()
  );

  -- Patch FIRST: add filename if the table existed before this column was
  -- introduced. Must run before any index that references the column.
  ALTER TABLE yt_registry
    ADD COLUMN IF NOT EXISTS filename TEXT;

  CREATE INDEX IF NOT EXISTS idx_yt_registry_playlist
    ON yt_registry (playlist_id);
  CREATE INDEX IF NOT EXISTS idx_yt_registry_filename
    ON yt_registry (filename);
  -- Dedup lookups use LOWER(filename); a plain index can't serve them.
  CREATE INDEX IF NOT EXISTS idx_yt_registry_playlist_lower_filename
    ON yt_registry (playlist_id, LOWER(filename));

  CREATE TABLE IF NOT EXISTS yt_registry_meta (
    playlist_id    TEXT        PRIMARY KEY,
    last_full_sync TIMESTAMPTZ,
    total_videos   INTEGER     DEFAULT 0,
    updated_at     TIMESTAMPTZ DEFAULT NOW()
  );

  -- Extra YouTube copies found by the duplicate cleanup below. Nothing is
  -- deleted automatically: delete these videos on YouTube, then set
  -- deleted_from_youtube = TRUE.
  CREATE TABLE IF NOT EXISTS yt_registry_duplicates (
    video_id             TEXT        PRIMARY KEY,
    playlist_id          TEXT        NOT NULL,
    filename             TEXT,
    kept_video_id        TEXT        NOT NULL,
    detected_at          TIMESTAMPTZ DEFAULT NOW(),
    deleted_from_youtube BOOLEAN     NOT NULL DEFAULT FALSE
  );

  -- Watch-Later
  CREATE TABLE IF NOT EXISTS yt_watch_later (
    id           SERIAL      PRIMARY KEY,
    video_id     TEXT        NOT NULL UNIQUE,
    title        TEXT,
    filename     TEXT,
    playlist_id  TEXT,
    reason       TEXT        NOT NULL DEFAULT 'quota_exhausted'
                 CHECK (reason IN ('quota_exhausted', 'unavailable', 'private', 'other')),
    queued_at    TIMESTAMPTZ DEFAULT NOW(),
    retry_count  INT         DEFAULT 0,
    last_retry   TIMESTAMPTZ,
    resolved     BOOLEAN     DEFAULT FALSE,
    resolved_at  TIMESTAMPTZ,
    CONSTRAINT chk_resolved_at CHECK (
      (resolved = FALSE AND resolved_at IS NULL) OR
      (resolved = TRUE  AND resolved_at IS NOT NULL)
    )
  );

  -- Patch: add filename if table existed before this column was introduced
  ALTER TABLE yt_watch_later
    ADD COLUMN IF NOT EXISTS filename TEXT;

  CREATE INDEX IF NOT EXISTS idx_yt_watch_later_resolved
    ON yt_watch_later (resolved);
  CREATE INDEX IF NOT EXISTS idx_yt_watch_later_video_id
    ON yt_watch_later (video_id);

  -- Videos
  CREATE TABLE IF NOT EXISTS public.videos (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    yt_url       TEXT NOT NULL,
    yt_video_id  TEXT NOT NULL,
    title        TEXT,
    grouped_name TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );

  -- Patch FIRST: CREATE TABLE IF NOT EXISTS never adds columns to a table that
  -- already exists, so bring an older public.videos up to the current shape
  -- BEFORE any index below references these columns. (Missing created_at here
  -- crash-looped worker3 on databases created by an earlier version.)
  ALTER TABLE public.videos ADD COLUMN IF NOT EXISTS yt_url       TEXT;
  ALTER TABLE public.videos ADD COLUMN IF NOT EXISTS yt_video_id  TEXT;
  ALTER TABLE public.videos ADD COLUMN IF NOT EXISTS title        TEXT;
  ALTER TABLE public.videos ADD COLUMN IF NOT EXISTS grouped_name TEXT;
  ALTER TABLE public.videos ADD COLUMN IF NOT EXISTS created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW();

  -- Required for ON CONFLICT (yt_video_id) DO NOTHING.
  -- If an older table already holds duplicate yt_video_id values the unique
  -- index cannot be built; warn instead of failing the whole startup. No rows
  -- are deleted. Remove the duplicates, and the index is created next start.
  DO $$
  BEGIN
    IF EXISTS (
      SELECT 1 FROM pg_indexes
       WHERE schemaname = 'public' AND indexname = 'idx_videos_yt_video_id'
    ) THEN
      NULL;
    ELSIF EXISTS (
      SELECT 1 FROM public.videos
       WHERE yt_video_id IS NOT NULL
       GROUP BY yt_video_id HAVING COUNT(*) > 1
    ) THEN
      RAISE WARNING 'idx_videos_yt_video_id NOT created: public.videos has duplicate yt_video_id values. '
                    'Remove duplicates; the index is created on the next startup.';
    ELSE
      CREATE UNIQUE INDEX idx_videos_yt_video_id ON public.videos (yt_video_id);
    END IF;
  END
  $$;

  -- Useful for retrieving videos by group
  CREATE INDEX IF NOT EXISTS idx_videos_grouped_name
    ON public.videos (grouped_name);

  -- Useful for listing recently inserted videos
  CREATE INDEX IF NOT EXISTS idx_videos_created_at
    ON public.videos (created_at DESC);

COMMIT;
`;

/**
 * Registry data cleanup. Runs only when needed (a stored name still has an
 * extension, or the unique index is missing), in ONE transaction under an
 * advisory lock so concurrent workers don't collide:
 *   1. drop the unique index (so rewriting names can't trip it)
 *   2. strip media extensions from stored filenames/titles
 *   3. record every duplicate (same playlist + same name) except the oldest
 *      in yt_registry_duplicates, then free their filename. The rows stay, so
 *      the title match keeps blocking re-uploads and no data is lost.
 *   4. recreate the unique index: from now on Postgres rejects duplicates.
 * Failure here never blocks startup; it is retried on the next one.
 */
async function cleanRegistry() {
  const { rows: [state] } = await db.query(
    `SELECT
       EXISTS (SELECT 1 FROM yt_registry WHERE filename ~* $1::text)             AS dirty,
       EXISTS (SELECT 1 FROM pg_indexes WHERE indexname = $2)                    AS has_index`,
    [EXT_REGEX, UNIQUE_INDEX],
  );
  if (!state.dirty && state.has_index) return;

  const client = await db.connect();
  try {
    await client.query('BEGIN');
    await client.query('SELECT pg_advisory_xact_lock(727401)');

    await client.query(`DROP INDEX IF EXISTS ${UNIQUE_INDEX}`);

    // 2. Strip extensions
    const names = await client.query(
      `UPDATE yt_registry
          SET filename = regexp_replace(filename, $1::text, '', 'i')
        WHERE filename ~* $1::text`,
      [EXT_REGEX],
    );
    await client.query(
      `UPDATE yt_registry SET title = regexp_replace(title, $1::text, '', 'i')
        WHERE title ~* $1::text`,
      [EXT_REGEX],
    );
    await client.query(
      `UPDATE public.videos SET title = regexp_replace(title, $1::text, '', 'i')
        WHERE title ~* $1::text`,
      [EXT_REGEX],
    );
    await client.query(
      `UPDATE yt_watch_later SET filename = regexp_replace(filename, $1::text, '', 'i')
        WHERE filename ~* $1::text`,
      [EXT_REGEX],
    );

    // 3. Record duplicates (keep the oldest), then free their filename
    const dupes = await client.query(
      `INSERT INTO yt_registry_duplicates (video_id, playlist_id, filename, kept_video_id)
       SELECT video_id, playlist_id, filename, kept_video_id
         FROM (
           SELECT video_id, playlist_id, filename,
                  FIRST_VALUE(video_id) OVER w AS kept_video_id,
                  ROW_NUMBER()          OVER w AS rn
             FROM yt_registry
            WHERE filename IS NOT NULL
           WINDOW w AS (PARTITION BY playlist_id, LOWER(filename)
                        ORDER BY added_at, video_id)
         ) d
        WHERE rn > 1
       ON CONFLICT (video_id) DO NOTHING`,
    );
    await client.query(
      `UPDATE yt_registry r
          SET filename = NULL
         FROM yt_registry_duplicates d
        WHERE r.video_id = d.video_id AND r.filename IS NOT NULL`,
    );

    // 4. Enforce uniqueness from now on
    await client.query(
      `CREATE UNIQUE INDEX IF NOT EXISTS ${UNIQUE_INDEX}
         ON yt_registry (playlist_id, LOWER(filename))
         WHERE filename IS NOT NULL`,
    );

    await client.query('COMMIT');

    console.log(`[migrate] registry cleaned: ${names.rowCount} filename(s) stripped of extension`);
    if (dupes.rowCount) {
      console.warn(
        `[migrate] ${dupes.rowCount} duplicate YouTube video(s) found — listed in yt_registry_duplicates. `
        + 'Delete them on YouTube, then set deleted_from_youtube = TRUE.',
      );
    }
  } catch (err) {
    try { await client.query('ROLLBACK'); } catch { /* connection may be gone */ }
    console.warn(`[migrate] Registry cleanup skipped (will retry next startup): ${err.message}`);
  } finally {
    client.release();
  }
}

async function runMigration() {
  // Schema: every statement uses IF NOT EXISTS / ADD COLUMN IF NOT EXISTS, so
  // it is safe to run on every startup.
  try {
    await db.query(MIGRATION);
  } catch (err) {
    // Surface WHICH statement failed (Postgres reports position/where), then rethrow:
    // a half-applied schema must not start serving.
    console.error(`[migrate] schema migration failed: ${err.message}`);
    throw err;
  }
  console.log('[migrate] yt_registry + yt_watch_later + videos tables ready');

  // Data cleanup + unique index (idempotent, no-op once clean).
  await cleanRegistry();
}

module.exports = { runMigration };