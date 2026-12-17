'use strict';
require('dotenv/config');

/**
 * Maintenance endpoints (framework-agnostic: Express middleware or plain http).
 *
 * Every route needs the ADMIN_TOKEN env var to be set, and the request to send
 * it as   x-admin-token: <token>   or   Authorization: Bearer <token>.
 * With ADMIN_TOKEN unset the endpoints answer 503 and do nothing.
 *
 *   GET  /admin/duplicates/pending            duplicates still on YouTube
 *   GET  /admin/duplicates/plan[?limit=N]     dry run: what would be deleted
 *   POST /admin/duplicates/remove?confirm=DELETE[&limit=N]
 *                                             delete newer copies, keep the first
 *                                             (runs in the background -> 202)
 *   GET  /admin/duplicates/status             progress + log of the last removal
 *   POST /admin/migrate                       run the DB migration (idempotent)
 *   POST /admin/cache/flush                   clear Redis registry caches
 *
 * Mount it (see bottom of this file for both variants):
 *   Express:    app.use('/admin', maintenance());
 *   plain http: const m = maintenance(); ... if (await m(req, res)) return;
 */

const crypto = require('crypto');
const { removeDuplicates, listPending } = require('./removeDuplicates');

const MAX_LOG_LINES = 500;

// ── Small helpers ─────────────────────────────────────────────────────────

function send(res, status, body) {
  res.statusCode = status;
  res.setHeader('Content-Type', 'application/json');
  res.setHeader('Cache-Control', 'no-store');
  res.end(JSON.stringify(body, null, 2));
}

const sha256 = (s) => crypto.createHash('sha256').update(String(s)).digest();

/** 'disabled' | true | false */
function authorise(req) {
  const expected = process.env.ADMIN_TOKEN;
  if (!expected) return 'disabled';
  const header = req.headers['x-admin-token']
    || String(req.headers.authorization || '').replace(/^Bearer\s+/i, '');
  return crypto.timingSafeEqual(sha256(header), sha256(expected));
}

// ── Background removal job (one at a time) ────────────────────────────────

const job = {
  running: false, startedAt: null, finishedAt: null, limit: null,
  lines: [], result: null, error: null,
};

let stopRequested = false;

/** True while a background removal is running. */
const isRemovalRunning = () => job.running;

/** Ask a running removal to stop after the video it is working on. */
const stopRemoval = () => { stopRequested = true; };

function startRemoval(limit) {
  if (job.running) return false;
  stopRequested = false;
  Object.assign(job, {
    running: true, startedAt: new Date().toISOString(), finishedAt: null,
    limit: limit ?? null, lines: [], result: null, error: null,
  });

  const log = (line) => {
    console.log(`[duplicates] ${line}`);
    job.lines.push(`${new Date().toISOString()} ${line}`);
    if (job.lines.length > MAX_LOG_LINES) job.lines.shift();
  };

  removeDuplicates({ execute: true, limit: limit ?? Infinity, log, shouldStop: () => stopRequested })
    .then((r) => { job.result = r; })
    .catch((e) => { job.error = e.message; log(`FAILED: ${e.message}`); })
    .finally(() => {
      job.running = false;
      job.finishedAt = new Date().toISOString();
    });
  return true;
}

// ── Other actions ─────────────────────────────────────────────────────────

async function flushCaches() {
  const { getRedis } = require('../lib/redis');
  const redis = getRedis();
  let removed = 0;
  for (const pattern of ['yt:registry:*', 'yt:registry_filenames:*']) {
    let cursor = '0';
    do {
      const [next, keys] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', 200);
      cursor = next;
      if (keys.length) removed += await redis.del(...keys);
    } while (cursor !== '0');
  }
  return removed;
}

// ── Handler ───────────────────────────────────────────────────────────────

/**
 * @param {{basePath?: string}} [options]
 *   basePath is stripped from the URL when present (plain http servers).
 *   Under Express, app.use('/admin', ...) already strips it.
 * @returns {(req, res, next?) => Promise<boolean>} resolves true when handled
 */
function maintenance({ basePath = '/admin' } = {}) {
  return async function maintenanceHandler(req, res, next) {
    const url = new URL(req.url, 'http://localhost');
    let route = url.pathname;
    if (route.startsWith(`${basePath}/`) || route === basePath) route = route.slice(basePath.length) || '/';
    route = route.replace(/\/+$/, '') || '/';

    const known = new Set([
      '/duplicates/pending', '/duplicates/plan', '/duplicates/remove',
      '/duplicates/status', '/migrate', '/cache/flush',
    ]);
    if (!known.has(route)) {
      if (typeof next === 'function') { next(); return false; }
      return false; // plain http: caller decides what to do with an unknown path
    }

    try {
      const auth = authorise(req);
      if (auth === 'disabled') {
        send(res, 503, { error: 'Maintenance endpoints are disabled: set ADMIN_TOKEN' });
        return true;
      }
      if (!auth) {
        send(res, 401, { error: 'Missing or invalid admin token' });
        return true;
      }

      const method = req.method.toUpperCase();
      const mustBe = (m) => {
        if (method === m) return true;
        res.setHeader('Allow', m);
        send(res, 405, { error: `Use ${m}` });
        return false;
      };
      const limitParam = Number(url.searchParams.get('limit'));
      const limit = Number.isInteger(limitParam) && limitParam > 0 ? limitParam : undefined;

      switch (route) {
        case '/duplicates/pending': {
          if (!mustBe('GET')) break;
          const rows = await listPending();
          send(res, 200, { count: rows.length, duplicates: rows });
          break;
        }

        case '/duplicates/plan': {
          if (!mustBe('GET')) break;
          if (job.running) { send(res, 409, { error: 'A removal is running; see /duplicates/status' }); break; }
          const lines = [];
          const result = await removeDuplicates({ execute: false, limit: limit ?? Infinity, log: (l) => lines.push(l) });
          send(res, 200, { ...result, log: lines });
          break;
        }

        case '/duplicates/remove': {
          if (!mustBe('POST')) break;
          if (url.searchParams.get('confirm') !== 'DELETE') {
            send(res, 400, {
              error: 'This permanently deletes videos on YouTube. Review /duplicates/plan, then repeat with ?confirm=DELETE',
            });
            break;
          }
          if (!startRemoval(limit)) {
            send(res, 409, { error: 'A removal is already running', startedAt: job.startedAt });
            break;
          }
          send(res, 202, { started: true, limit: limit ?? null, statusUrl: `${basePath}/duplicates/status` });
          break;
        }

        case '/duplicates/status': {
          if (!mustBe('GET')) break;
          send(res, 200, job);
          break;
        }

        case '/migrate': {
          if (!mustBe('POST')) break;
          const { runMigration } = require('../lib/migrate');
          await runMigration();
          send(res, 200, { ok: true });
          break;
        }

        case '/cache/flush': {
          if (!mustBe('POST')) break;
          send(res, 200, { ok: true, removedKeys: await flushCaches() });
          break;
        }

        default:
          break;
      }
    } catch (err) {
      console.error(`[maintenance] ${req.method} ${route} failed:`, err);
      if (!res.headersSent) send(res, 500, { error: err.message });
    }
    return true;
  };
}

module.exports = { maintenance, isRemovalRunning, stopRemoval };

/*
 * ── Wiring it into the index ─────────────────────────────────────────────
 *
 * Express (src/index.js):
 *   const { maintenance } = require('./jobs/maintenance');
 *   app.use('/admin', maintenance());
 *
 * Plain http server:
 *   const admin = maintenance();
 *   http.createServer(async (req, res) => {
 *     if (await admin(req, res)) return;     // handled
 *     // ...your existing routes...
 *   });
 *
 * .env:   ADMIN_TOKEN=<long random string>     (openssl rand -hex 32)
 */
