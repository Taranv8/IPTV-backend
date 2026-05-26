// routes/streamHealth.js
//
// Stream URL health tracking — stores health stats directly inside each
// streamUrls[] element of the channel document. No separate collection.
//
//   POST /api/channels/:channelId/stream-report
//     Called by the frontend after every stream attempt.
//     Increments counters on the matching streamUrls element and
//     recomputes isDead + score in place.
//
//   GET  /api/channels/:channelId/stream-health
//     Returns { [url]: { isDead, score, attempts, successes } } — the
//     exact same shape StreamHealthService.ts already expects.
//     No frontend changes required.
//
// ─── Scoring formula (0–100) ──────────────────────────────────────────────────
//   base  = (successes / attempts) × 80   → up to 80 pts for reliability
//   stall = (stalls    / attempts) × 20   → up to −20 pts for buffering
//   bonus = +15 if last success < 2 h ago
//           + 5 if last success < 24 h ago
//
// ─── Dead rule ────────────────────────────────────────────────────────────────
//   isDead = attempts ≥ MIN_ATTEMPTS && successes === 0
//   MIN_ATTEMPTS = 5  (need a credible sample before condemning a URL)
//
// ─── Health fields written to each streamUrls element ────────────────────────
//   attempts      number   total play attempts
//   successes     number   successful plays
//   errors        number   hard errors
//   stalls        number   buffering / stall events
//   totalStallMs  number   cumulative stall duration
//   lastAttemptAt Date
//   lastSuccessAt Date
//   isDead        boolean
//   score         number   0–100
// ─────────────────────────────────────────────────────────────────────────────

'use strict';

const { Router }   = require('express');
const { ObjectId } = require('mongodb');

const router = Router();

// ─── Config ───────────────────────────────────────────────────────────────────

const COLL         = 'channels';
const MIN_ATTEMPTS = 5;

// ─── Helpers ──────────────────────────────────────────────────────────────────

/**
 * Build a MongoDB _id query that works whether channelId is a hex ObjectId
 * string (e.g. "69f8c4996e77e415e2a34208") or a plain string.
 */
function buildIdQuery(channelId) {
  if (ObjectId.isValid(channelId) && String(new ObjectId(channelId)) === channelId) {
    return { _id: new ObjectId(channelId) };
  }
  return { _id: channelId };
}

/**
 * Compute a 0–100 health score from raw counters on a streamUrls element.
 * Returns 50 (neutral) for brand-new URLs with no recorded attempts.
 */
function calcScore({ attempts = 0, successes = 0, stalls = 0, lastSuccessAt } = {}) {
  if (attempts === 0) return 50;

  let score  = (successes / attempts) * 80;
  score     -= (stalls    / attempts) * 20;

  if (lastSuccessAt) {
    const ageMs = Date.now() - new Date(lastSuccessAt).getTime();
    if      (ageMs < 2  * 3_600_000) score += 15;   // < 2 h  → freshness bonus
    else if (ageMs < 24 * 3_600_000) score += 5;    // < 24 h → smaller bonus
  }

  return Math.max(0, Math.min(100, Math.round(score)));
}

// ─── POST /api/channels/:channelId/stream-report ──────────────────────────────
//
//  Body (JSON):
//    url             string   — exact URL that was attempted
//    outcome         string   — "success" | "error" | "stall"
//    stallDurationMs number   — cumulative stall ms (only for "stall")

router.post('/:channelId/stream-report', async (req, res) => {
  try {
    const db = req.app.locals.db;
    const { channelId }                         = req.params;
    const { url, outcome, stallDurationMs = 0 } = req.body ?? {};

    // ── Input validation ──────────────────────────────────────────────────────
    if (!channelId) {
      return res.status(400).json({ error: '`channelId` is required' });
    }
    if (!url || typeof url !== 'string') {
      return res.status(400).json({ error: '`url` (string) is required' });
    }
    if (!['success', 'error', 'stall'].includes(outcome)) {
      return res.status(400).json({ error: '`outcome` must be "success", "error", or "stall"' });
    }

    const now = new Date();

    // ── Build $inc ────────────────────────────────────────────────────────────
    const inc = { 'streamUrls.$[elem].attempts': 1 };

    if (outcome === 'success') {
      inc['streamUrls.$[elem].successes'] = 1;
    } else if (outcome === 'error') {
      inc['streamUrls.$[elem].errors'] = 1;
    } else {
      // stall
      inc['streamUrls.$[elem].stalls']       = 1;
      inc['streamUrls.$[elem].totalStallMs'] = Number(stallDurationMs) || 0;
    }

    // ── Build $set ────────────────────────────────────────────────────────────
    const set = { 'streamUrls.$[elem].lastAttemptAt': now };
    if (outcome === 'success') {
      set['streamUrls.$[elem].lastSuccessAt'] = now;
    }

    // ── Step 1 — atomically increment counters on the matching URL ────────────
    const updateResult = await db.collection(COLL).updateOne(
      { ...buildIdQuery(channelId), 'streamUrls.url': url },
      { $inc: inc, $set: set },
      { arrayFilters: [{ 'elem.url': url }] },
    );

    if (updateResult.matchedCount === 0) {
      return res.status(404).json({ error: 'Channel not found or URL not in streamUrls' });
    }

    // ── Step 2 — re-read the updated element to get fresh totals ─────────────
    const channel = await db.collection(COLL).findOne(
      { ...buildIdQuery(channelId), 'streamUrls.url': url },
      { projection: { 'streamUrls': { $elemMatch: { url } } } },
    );

    const urlStat = channel?.streamUrls?.[0] ?? {};

    // ── Step 3 — recompute isDead + score and write back ──────────────────────
    const isDead = (urlStat.attempts ?? 0) >= MIN_ATTEMPTS && (urlStat.successes ?? 0) === 0;
    const score  = calcScore(urlStat);

    await db.collection(COLL).updateOne(
      { ...buildIdQuery(channelId), 'streamUrls.url': url },
      { $set: {
          'streamUrls.$[elem].isDead': isDead,
          'streamUrls.$[elem].score':  score,
      }},
      { arrayFilters: [{ 'elem.url': url }] },
    );

    console.log(
      `[streamHealth] ch=${channelId} outcome=${outcome} isDead=${isDead} score=${score}` +
      ` attempts=${urlStat.attempts ?? 0} successes=${urlStat.successes ?? 0}` +
      ` url=${url.slice(0, 80)}`,
    );

    return res.json({ ok: true, isDead, score });

  } catch (err) {
    console.error('[streamHealth] POST /stream-report error:', err);
    return res.status(500).json({ error: 'Internal server error' });
  }
});

// ─── GET /api/channels/:channelId/stream-health ───────────────────────────────
//
//  Returns the exact shape StreamHealthService.ts already expects:
//    {
//      "https://...": { isDead: false, score: 87, attempts: 23, successes: 20 },
//      "https://...": { isDead: true,  score:  0, attempts:  7, successes:  0 },
//      ...
//    }
//
//  Unknown / never-attempted URLs get score: 50, isDead: false as defaults
//  (consistent with how StreamHealthService.sort() treats unseen URLs).

router.get('/:channelId/stream-health', async (req, res) => {
  try {
    const db = req.app.locals.db;
    const { channelId } = req.params;

    if (!channelId) {
      return res.status(400).json({ error: '`channelId` is required' });
    }

    const channel = await db.collection(COLL).findOne(
      buildIdQuery(channelId),
      { projection: { streamUrls: 1 } },
    );

    if (!channel) {
      return res.status(404).json({ error: 'Channel not found' });
    }

    const map = {};
    for (const su of channel.streamUrls ?? []) {
      if (!su?.url) continue;
      map[su.url] = {
        isDead:    su.isDead    ?? false,
        score:     su.score     ?? 50,
        attempts:  su.attempts  ?? 0,
        successes: su.successes ?? 0,
      };
    }

    return res.json(map);

  } catch (err) {
    console.error('[streamHealth] GET /stream-health error:', err);
    return res.status(500).json({ error: 'Internal server error' });
  }
});

module.exports = { router };