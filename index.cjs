// server.js ( backend )
const express = require('express');
const { MongoClient, ObjectId } = require('mongodb');
const { createServer } = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const url = require('url');
require('dotenv').config();
const { router: streamHealthRouter } = require('./routes/streamHealth');
const { CHANNEL_REFERENCE } = require('./channelData');

const app = express();
app.use(require('cors')());
// HTTP server wrapper (required for WebSocket upgrades)
const server = createServer(app);

// ─── WebSocket servers ────────────────────────────────────────────────────────
// Two independent WS servers sharing one HTTP server, routed by pathname:
//   /ws/pin-watch  → existing pin-pairing socket (unchanged behavior)
//   /ws/channels   → NEW: streams the channel list in small batches so
//                    low-end Google TV clients never have to buffer/parse one
//                    giant JSON payload in a single tick.
const wssPinWatch = new WebSocketServer({ noServer: true });
const wssChannels = new WebSocketServer({ noServer: true });

wssPinWatch.on('connection', (ws) => {
  console.log('WS connected (pin-watch)');
  ws.on('error', () => {});
  ws.on('close', () => console.log('WS disconnected (pin-watch)'));
});

wssChannels.on('connection', (ws, req) => {
  console.log('WS connected (channels)');
  handleChannelSync(ws, req).catch((err) => {
    console.error('❌ channel sync fatal error:', err);
    safeSend(ws, { type: 'error', message: 'Internal server error' });
    try { ws.close(); } catch {}
  });
});

// Upgrade handler — routes by pathname to the right WS server
server.on('upgrade', (req, socket, head) => {
  const { pathname } = url.parse(req.url);
  if (pathname === '/ws/pin-watch') {
    wssPinWatch.handleUpgrade(req, socket, head, (ws) => wssPinWatch.emit('connection', ws, req));
  } else if (pathname === '/ws/channels') {
    wssChannels.handleUpgrade(req, socket, head, (ws) => wssChannels.emit('connection', ws, req));
  } else {
    socket.destroy();
  }
});

const MONGO_URI = process.env.MONGO_URI ;
const DB_NAME   = 'IPTV';
const COLL_NAME = 'channelinfo';
const EPG_COLL  = 'epgdata';          // ← NEW: EPG collection

// ─── Channel WS streaming tuning ──────────────────────────────────────────────
// The first batch is sized to roughly one screenful so the UI paints the
// instant it's ready — everything after that is background prefetch and can
// use a larger batch size without hurting perceived load time.
const CHANNEL_FIRST_BATCH_SIZE = 20;  // ~ visible tiles + small overscan buffer
const CHANNEL_BATCH_SIZE       = 50;  // all batches after the first
const WS_BATCH_DELAY_MS        = 50;  // pause between batches (never before the first one)

let db;

 
// 2. Add JSON body-parser if not already present (add once, near app setup):
app.use(express.json());
 
// 3. Inside your MongoClient.connect() callback, after  db = client.db(DB_NAME):
MongoClient.connect(MONGO_URI)
  .then(client => {
    db = client.db(DB_NAME);
    app.locals.db = db;
    app.use('/api/channels', streamHealthRouter);
    console.log('✅ Connected to MongoDB');
    db.collection(COLL_NAME).countDocuments().then(n =>
      console.log(`📺 Total documents in ${COLL_NAME}:`, n));
    db.collection(COLL_NAME).countDocuments(WHITELIST_FILTER).then(n =>
      console.log(`✅ Whitelisted documents available:`, n));
    db.collection(EPG_COLL).countDocuments().then(n =>
      console.log(`📅 EPG records cached:`, n));
  })
  .catch(err => console.error('❌ MongoDB connection error:', err));
// ─── Explicit name overrides ──────────────────────────────────────────────────
const NAME_OVERRIDES = {
  // ── Hindi Entertainment ────────────────────────────────────────────────────
  'Sony Entertainment Television': [
    'Sony Entertainment Television',
    'Sony Entertainment TV',
    'Sony Ent TV',
    'SET India',
    'SET',
    'Sony TV',
  ],
  'Bindass':            ['Bindass', 'Bindaas', 'Bindass TV', 'Bindaas TV'],
  'Big Magic':          ['Big Magic', 'Big Magic TV', 'Rishtey'],
  'Anjan TV':           ['Anjan TV', 'Angan TV'],
  'Ishara':             ['Ishara', 'Ishara TV'],
  'Shemaroo UMANG':     ['Shemaroo UMANG', 'Shemaroo Umang', 'UMANG TV'],
  'NAZARA':             ['NAZARA', 'Nazara TV', 'Nazara'],
  'Sun Neo':            ['Sun Neo', 'SUN NEO'],
  'Manoranjan Grand':   ['Manoranjan Grand', 'MANORANJAN GRAND'],
  'Manoranjan Prime':   ['Manoranjan Prime', 'MANORANJAN PRIME', 'Manoranjan Movies'],

  // ── English Entertainment ──────────────────────────────────────────────────
  'Disney International': [
    'Disney International',
    'Disney International HD',
    'Star Disney International',
  ],

  // ── Hindi Movies ───────────────────────────────────────────────────────────
  'Zee Bollywood':             ['Zee Bollywood', 'ZEE BOLLWOOD', 'Zee Bollwood'],
  '&Xplor':                    ['&Xplor', '& Xplor', 'And Xplor', 'Xplor'],
  'Action Cinema':             ['Action Cinema', 'ACTION CINEMA'],
  'BFLIX':                     ['BFLIX', 'B Flix', 'BFlix', 'B4U Flix'],
  'Star Utsav Movies':         ['Star Utsav Movies', 'STAR UTSAV MOVIES'],
  'Colors Cineplex Superhits': ['Colors Cineplex Superhits', 'COLORS CINEPLEX SUPERHITS'],
  'All Time Movies':           ['All Time Movies', 'ALL TIME MOVIES', 'Alltime Movies'],
  'Zee Anmol Cinema 2':        ['Zee Anmol Cinema 2', 'ZEE ANMOL CINEMA 2'],
  'Chumbak TV':                ['Chumbak TV', 'CHUMBAK TV'],
  'Wow Cinema One':            ['Wow Cinema One', 'WOW CINEMA ONE', 'WOW CINEMA 1'],
  'Colors Cineplex Bollywood': ['Colors Cineplex Bollywood', 'COLORS CINEPLEX BOLLYWOOD'],
  'Zee Anmol Cinema':          ['Zee Anmol Cinema', 'ZEE ANMOL CINEMA'],

  // ── Sports ─────────────────────────────────────────────────────────────────
  'Sony Sports Ten 1': ['Sony Sports Ten 1', 'Sony Ten 1', 'Sony Sports 1', 'Ten Sports 1', 'Ten 1'],
  'Sony Sports Ten 2': ['Sony Sports Ten 2', 'Sony Ten 2', 'Sony Sports 2', 'Ten Sports 2', 'Ten 2'],
  'Sony Sports Ten 3': ['Sony Sports Ten 3', 'Sony Ten 3', 'Sony Sports 3', 'Ten Sports 3', 'Ten 3'],
  'Sony Sports Ten 4': ['Sony Sports Ten 4', 'Sony Ten 4', 'Sony Sports 4', 'Ten Sports 4', 'Ten 4'],
  'Sony Sports Ten 5': ['Sony Sports Ten 5', 'Sony Ten 5', 'Sony Sports 5', 'Ten Sports 5', 'Ten 5'],
  'Sports 18 1':       ['Sports 18 1', 'Sports18 1', 'Sports18-1', 'Sports 18-1', 'Sports18 HD'],
  'Sports 18 2':       ['Sports 18 2', 'Sports18 2', 'Sports18-2', 'Sports 18-2'],
  'Sports 18 3':       ['Sports 18 3', 'Sports18 3', 'Sports18-3', 'Sports 18-3'],
  'Star Sports First': ['Star Sports First', 'Star Sports First HD', 'SS First'],
  'Eurosport':         ['Eurosport', 'Euro Sport', 'Eurosport HD'],

  // ── Hindi News ─────────────────────────────────────────────────────────────
  'Zee Bharat':           ['Zee Bharat', 'ZEE BHARAT', 'Zee Bharat News'],
  'R Bharat':             ['R Bharat', 'R. Bharat', 'RBharat'],
  'India TV Speed News':  ['India TV Speed News', 'INDIA TV SPEED NEWS', 'India TV HD'],
  'India Daily 24x7':     ['India Daily 24x7', 'India Daily', 'INDIA DAILY 24X7'],
  'Live Times':           ['Live Times', 'LIVE TIMES', 'Live Times TV'],
  'TV 100':               ['TV 100', 'TV100', 'TV-100'],
  'Jantantra':            ['Jantantra', 'JANTANTRA', 'Jan Tantra'],
  'Swadesh News':         ['Swadesh News', 'SWADESH NEWS', 'Swadesh'],
  'Sansad TV 1':          ['Sansad TV 1', 'Sansad TV1', 'SANSAD TV 1', 'Sansad TV'],
  'Sansad TV 2':          ['Sansad TV 2', 'Sansad TV2', 'SANSAD TV 2'],
  'CNBC TV18 Prime':      ['CNBC TV18 Prime', 'CNBC TV18', 'CNBC-TV18 Prime', 'CNBCTV18 Prime'],
  'Bloomberg Television': ['Bloomberg Television', 'Bloomberg TV', 'Bloomberg'],
  'Good News Today':      ['Good News Today', 'GOOD NEWS TODAY', 'GNT'],

  // ── English News ───────────────────────────────────────────────────────────
  'TV5 Monde Asie':    ['TV5 Monde Asie', 'TV5 Monde', 'TV5Monde', 'TV5 MONDE ASIE'],
  'DW':                ['DW', 'DW News', 'Deutsche Welle', 'DW TV', 'DW English'],
  'ABC Australia':     ['ABC Australia', 'ABC News Australia', 'ABC AUSTRALIA', 'ABC AU'],
  'Russia Today':      ['Russia Today', 'RT', 'RT News', 'RUSSIA TODAY'],
  'NHK WORLD-JAPAN':   ['NHK WORLD-JAPAN', 'NHK World Japan', 'NHK World', 'NHK WORLD', 'NHK WORLD FHD'],
  'CNBC TV18':         ['CNBC TV18', 'CNBC-TV18', 'CNBCTV18'],

  // ── Kids ───────────────────────────────────────────────────────────────────
  'Hungama TV':    ['Hungama TV', 'HUNGAMA TV', 'Hungama'],
  'ETV Bal Bharat':['ETV Bal Bharat', 'ETV BAL BHARAT', 'Bal Bharat'],
  'Chintu TV':     ['Chintu TV', 'CHINTU TV'],
  'Unique TV':     ['Unique TV', 'UNIQUE TV'],
  'Nick Jr':       ['Nick Jr', 'Nick Jr.', 'NickJr', 'Nick Junior'],
  'CBeeBies':      ['CBeeBies', 'CBeebies', 'CBEEBIES', 'CBeebie'],

  // ── Knowledge & Lifestyle ──────────────────────────────────────────────────
  'National Geographic': [
    'National Geographic',
    'Nat Geo',
    'NatGeo',
    'National Geographic HD',
    'NGC',
  ],
  'DD Gyan Darshan': ['DD Gyan Darshan', 'DD GYAN DARSHAN', 'Gyan Darshan'],
  'Zee Zest':        ['Zee Zest', 'ZEE ZEST', 'Zee Living'],
  'Food Food':       ['Food Food', 'FOOD FOOD', 'Food Food TV'],
  'Fashion TV':      ['Fashion TV', 'FASHION TV', 'FTV'],
  'Epic':            ['Epic', 'Epic TV', 'Epic Channel', 'EPIC'],

  // ── Music ──────────────────────────────────────────────────────────────────
  'MTV Beats':  ['MTV Beats', 'MTV BEATS', 'MTV Beats HD'],
  'Mastiii':    ['Mastiii', 'Masti', 'Mastii', 'MASTIII'],
  'Raj Pariwar':['Raj Pariwar', 'RAJ PARIWAR', 'Raj Parivar'],
  'Zoom':       ['Zoom', 'Zoom TV', 'ZOOM'],
  'Zing':       ['Zing', 'Zing TV', 'ZING'],
  'Showbox':    ['Showbox', 'Show Box', 'SHOWBOX'],

  // ── Spiritual ──────────────────────────────────────────────────────────────
  'Sadhna TV':    ['Sadhna TV', 'SADHNA TV', 'Sadhana TV', 'Sadhana'],
  'Sharnam TV':   ['Sharnam TV', 'SHARNAM TV', 'Sharan TV'],
  'Jinvani Channel':['Jinvani Channel', 'Jinvani', 'JINVANI CHANNEL'],
  'Dharm Sandesh':['Dharm Sandesh', 'DHARMA SANDESH', 'Dharma Sandesh'],
  'Vedic':        ['Vedic', 'VEDIC', 'Vedic TV', 'VEDIC TV'],
  'Subharti TV':  ['Subharti TV', 'SUBHARTI TV'],
  'Divya':        ['Divya', 'DIVYA', 'Divya TV', 'DIVYA TV'],
  'Awakening':    ['Awakening', 'AWAKENING', 'Awakening TV'],
  'Santwani':     ['Santwani', 'SANTWANI', 'Santvani', 'Sant Vani TV'],
  'Studio One +': ['Studio One +', 'Studio One Plus', 'STUDIO ONEP', 'Studio 1+'],
  'Hare Krsna':   ['Hare Krsna', 'Hare Krishna', 'HARE KRSNA', 'HARE KRISHNA', 'Hare Krsna TV'],

  // ── Hindi Regional ─────────────────────────────────────────────────────────
  'MH One Dil Se':    ['MH One Dil Se', 'MH ONE DIL SE'],
  'Oscar Movies Bhojpuri': ['Oscar Movies Bhojpuri', 'OSCAR MOVIES BHOJPURI', 'Oscar Bhojpuri'],
  'Raapchik':         ['Raapchik', 'RAAPCHIK', 'Raapchik TV'],
  'HNN News':         ['HNN News', 'HNN', 'HNN24x7', 'HNN 24x7'],
  'Naxatra News':     ['Naxatra News', 'NAXATRA NEWS', 'Naxatra'],
  'DD Uttarakhand':   ['DD Uttarakhand', 'DD UTTARAKHAND'],
  'DD Jharkhand':     ['DD Jharkhand', 'DD JHARKHAND'],
  'DD Uttar Pradesh': ['DD Uttar Pradesh', 'DD UP', 'DD UTTAR PRADESH'],
  'Zee Madhya Pradesh Chattisgarh': [
    'Zee Madhya Pradesh Chattisgarh',
    'Zee MP Chattisgarh',
    'Zee Madhya Pradesh Chhattisgarh',
    'Zee MP CG',
    'N-NEWS | TS ZEE NEWS MP/CHATTISGARH',
  ],
  'Channel Win': ['Channel Win', 'CHANNEL WIN', 'Win TV'],
};

// ─── Helper functions ─────────────────────────────────────────────────────────
function escapeRegex(str) {
  return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function buildWhitelistFilter(referenceList, overrides) {
  const refNames       = [...new Set(referenceList.map(c => c.name))];
  const overrideDbNames = Object.values(overrides).flat();
  const allNames        = [...new Set([...refNames, ...overrideDbNames])];
  const pattern         = `^(${allNames.map(escapeRegex).join('|')})$`;
  return { name: { $regex: pattern, $options: 'i' } };
}

const WHITELIST_FILTER = buildWhitelistFilter(CHANNEL_REFERENCE, NAME_OVERRIDES);
const uniqueCount = [...new Set(CHANNEL_REFERENCE.map(c => c.name))].length;
console.log(`📋 Whitelist built: ${uniqueCount} ref names + ${Object.keys(NAME_OVERRIDES).length} override entries`);

function buildFilter(userFilter = {}) {
  return Object.keys(userFilter).length ? userFilter : {};
}



  // ─── Stream URL sorter + load balancer ───────────────────────────────────────
//
//  Rules applied before any channel is sent to a client:
//   1. Confirmed-dead URLs (status: 'dead', written by the health-checker once a
//      link has failed several checks in a row) are stripped — never sent.
//   2. URLs with health data are sorted by healthScore descending (the
//      EMA-smoothed 0-100 score the health-checker maintains).
//   3. URLs never yet checked (no lastCheckedAt) are placed after known-good
//      ones, sorted newest-addedAt first.
//   4. Among the top ROTATION_POOL healthy URLs, a time-based rotation cycles
//      which one sits at position 0, spreading load evenly across requests.
//
//  NOTE: field names below (status, healthScore, lastCheckedAt) must match
//  whatever your stream-health worker persists onto each streamUrls[] entry.

const ROTATION_WINDOW_MS = 60_000;   // rotate the front URL every 60 s
const ROTATION_POOL_SIZE = 3;        // how many top URLs participate in rotation

function sortAndBalanceUrls(rawUrls) {
  // ── 1. Drop confirmed-dead URLs entirely ────────────────────────────────────
  const alive = rawUrls.filter(u => u.status !== 'dead');

  // ── 2. Split into known-health vs never-attempted ───────────────────────────
  const known   = alive.filter(u => u.lastCheckedAt != null);
  const unknown = alive.filter(u => u.lastCheckedAt == null);

  // ── 3. Sort known by score desc ─────────────────────────────────────────────
  known.sort((a, b) => (b.healthScore ?? 50) - (a.healthScore ?? 50));

  // ── 4. Sort unknown by addedAt desc (newest first) ──────────────────────────
  unknown.sort((a, b) => {
    const toMs = v => {
      if (!v) return 0;
      if (v instanceof Date)     return v.getTime();
      if (typeof v === 'string') return new Date(v).getTime() || 0;
      if (v.$date)               return new Date(v.$date).getTime() || 0;
      return 0;
    };
    return toMs(b.addedAt) - toMs(a.addedAt);
  });

  // ── 5. Load balance: rotate among top N known URLs ──────────────────────────
  if (known.length > 1) {
    const poolSize = Math.min(ROTATION_POOL_SIZE, known.length);
    const pool     = known.splice(0, poolSize);                    // detach top N
    const slot     = Math.floor(Date.now() / ROTATION_WINDOW_MS) % poolSize;
    const rotated  = [...pool.slice(slot), ...pool.slice(0, slot)]; // rotate
    return [...rotated, ...known, ...unknown];
  }

  return [...known, ...unknown];
}
// ─────────────────────────────────────────────────────────────────────────────
// ─── Field mapping ────────────────────────────────────────────────────────────
function mapChannel(doc) {
  // Sort by health + balance load BEFORE mapping to the client shape.
  // sortAndBalanceUrls operates on the raw DB objects (which carry health fields).
  // The client-facing map below intentionally omits health fields — the frontend
  // fetches those separately via GET /api/channels/:id/stream-health.
  const sortedRaw = sortAndBalanceUrls(
    (doc.streamUrls ?? []).filter(s => s?.url)
  );

  const streamUrls = sortedRaw.map(s => ({
    url:         s.url,
    source:      s.source      ?? undefined,
    logo:        s.logo        ?? undefined,
    group:       s.group       ?? undefined,
    licenseType: s.licenseType ?? null,
    licenseKey:  s.licenseKey  ?? null,
    userAgent:   s.userAgent   ?? null,
    httpHeaders: s.httpHeaders ?? null,
    addedAt:     s.addedAt ? (s.addedAt.$date ?? s.addedAt) : undefined,
  }));

  if (streamUrls.length === 0 && doc.streamUrl) {
    streamUrls.push({ url: doc.streamUrl, source: 'legacy' });
  }

  const active = streamUrls[0] ?? null;

  return {
    id:          doc._id.toString(),
    name:        doc.name        ?? 'Unknown Channel',
    number:
      doc.channelNo
        ?? doc.epgNo
        ?? (doc.tvgId ? parseInt(doc.tvgId, 10) || 0 : 0),
    streamUrl:   active?.url    ?? '',
    streamUrls,
    logo:        doc.logo       ?? active?.logo  ?? '',
    group:       doc.group      ?? doc.genre     ?? active?.group ?? '',
    language:    doc.language   ?? '',
    excelGenre:  doc.excelGenre ?? '', 
    country:     doc.country    ?? '',
    licenseType: active?.licenseType ?? null,
    licenseKey:  active?.licenseKey  ?? null,
    userAgent:   active?.userAgent   ?? null,
    httpHeaders: active?.httpHeaders ?? null,
  };
}

// ─── NEW: EPG field mapping ───────────────────────────────────────────────────
function mapEPG(doc) {
  if (!doc) return null;
  return {
    channelId:    doc.channelId,
    channelName:  doc.channelName,
    epgChannelId: doc.epgChannelId,
    current:      doc.current  ?? null,
    upcoming:     doc.upcoming ?? [],
    updatedAt:    doc.updatedAt,
    isStale:      doc.updatedAt
      ? (Date.now() - new Date(doc.updatedAt).getTime()) > 2 * 60 * 60 * 1000   // warn if >2h old
      : true,
  };
}

// ════════════════════════════════════════════════════════════════════════════
//  WS /ws/channels — streaming channel sync (NEW)
// ════════════════════════════════════════════════════════════════════════════
//
//  Message protocol (server → client), all JSON-stringified:
//    { type: 'meta',  total, batchSize, totalBatches }        — sent once, first
//    { type: 'batch', batchIndex, count, sentCount, total, data: Channel[] }
//    { type: 'done',  totalSent }                              — sent once, last
//    { type: 'error', message }                                — on failure
//
//  Query params (all optional), same semantics as GET /channels:
//    ?group=...           filter by group/genre (regex, case-insensitive)
//    ?search=...           filter by name (regex, case-insensitive)
//    ?epg=true             embed EPG data per channel (adds one extra query per batch)
//    ?batchSize=NN          override the 50-channel default for batches after the first (clamped 10–200)
//    ?firstBatchSize=NN     override the 20-channel first-batch default (clamped 5–batchSize)
//
function clamp(n, min, max) {
  return Math.min(max, Math.max(min, n));
}

function safeSend(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) {
    try {
      ws.send(JSON.stringify(obj));
    } catch (err) {
      console.error('❌ WS send error:', err.message);
    }
  }
}

async function handleChannelSync(ws, req) {
  if (!db) {
    safeSend(ws, { type: 'error', message: 'Server not ready (DB not connected yet)' });
    return ws.close();
  }

  const { query } = url.parse(req.url, true);

  const userFilter = {};
  if (query.group) {
    userFilter.$or = [
      { group: { $regex: String(query.group), $options: 'i' } },
      { genre: { $regex: String(query.group), $options: 'i' } },
    ];
  }
  if (query.search) {
    userFilter.name = { $regex: String(query.search), $options: 'i' };
  }
  const includeEpg    = query.epg === 'true';
  const batchSize      = clamp(parseInt(query.batchSize, 10) || CHANNEL_BATCH_SIZE, 10, 200);
  const firstBatchSize = clamp(parseInt(query.firstBatchSize, 10) || CHANNEL_FIRST_BATCH_SIZE, 5, batchSize);
  const filter         = buildFilter(userFilter);

  const coll  = db.collection(COLL_NAME);
  const total = await coll.countDocuments(filter);
  const totalBatches = total <= firstBatchSize
    ? 1
    : 1 + Math.ceil((total - firstBatchSize) / batchSize);

  let closed = false;
  ws.on('close', () => { closed = true; });
  ws.on('error', () => { closed = true; });

  safeSend(ws, { type: 'meta', total, batchSize, firstBatchSize, totalBatches });

  if (total === 0) {
    safeSend(ws, { type: 'done', totalSent: 0 });
    return ws.close();
  }

  const cursor = coll.find(filter).batchSize(batchSize);
  let sentCount       = 0;
  let batchIndex      = 0;
  let pending         = [];
  let nextBatchTarget = firstBatchSize; // first flush fires at firstBatchSize, then switches to batchSize

  const flush = async () => {
    if (!pending.length) return;
    let channels = pending.map(mapChannel);

    if (includeEpg) {
      const ids     = channels.map(c => c.id);
      const epgDocs = await db.collection(EPG_COLL).find({ channelId: { $in: ids } }).toArray();
      const epgMap  = {};
      for (const e of epgDocs) epgMap[e.channelId] = mapEPG(e);
      channels = channels.map(c => ({ ...c, epg: epgMap[c.id] ?? null }));
    }

    sentCount += channels.length;
    safeSend(ws, { type: 'batch', batchIndex, count: channels.length, sentCount, total, data: channels });
    batchIndex += 1;
    pending = [];

    // small pause so a slow TV's JS thread has time to parse + render before
    // the next chunk lands — avoids a flood of setState calls back-to-back.
    // Never applied before the FIRST batch, so first paint is never delayed.
    if (WS_BATCH_DELAY_MS > 0) {
      await new Promise(r => setTimeout(r, WS_BATCH_DELAY_MS));
    }
  };

  try {
    while (await cursor.hasNext()) {
      if (closed) break;
      pending.push(await cursor.next());
      if (pending.length >= nextBatchTarget) {
        await flush();
        nextBatchTarget = batchSize;
      }
    }
    if (!closed) await flush();

    if (!closed) {
      safeSend(ws, { type: 'done', totalSent: sentCount });
      ws.close();
    } else {
      console.log(`[ws/channels] client disconnected early after ${sentCount}/${total}`);
    }
  } catch (err) {
    console.error('❌ channel sync stream error:', err);
    safeSend(ws, { type: 'error', message: 'Stream failed' });
    try { ws.close(); } catch {}
  } finally {
    await cursor.close().catch(() => {});
  }
}

// ─── GET /channels ────────────────────────────────────────────────────────────
app.get('/channels', async (req, res) => {
  try {
    const page  = Math.max(1, parseInt(req.query.page,  10) || 1);
    const limit = Math.min(200, Math.max(1, parseInt(req.query.limit, 10) || 50));
    const skip  = (page - 1) * limit;

    const userFilter = {};
    if (req.query.group) {
      userFilter.$or = [
        { group: { $regex: req.query.group, $options: 'i' } },
        { genre: { $regex: req.query.group, $options: 'i' } },
      ];
    }
    if (req.query.search) {
      userFilter.name = { $regex: req.query.search, $options: 'i' };
    }

    const filter = buildFilter(userFilter);
    const coll   = db.collection(COLL_NAME);
    const [total, docs] = await Promise.all([
      coll.countDocuments(filter),
      coll.find(filter).skip(skip).limit(limit).toArray(),
    ]);

    // ── Optionally embed EPG when ?epg=true ───────────────────────────────
    let epgMap = {};
    if (req.query.epg === 'true' && docs.length) {
      const ids     = docs.map(d => d._id.toString());
      const epgDocs = await db.collection(EPG_COLL)
        .find({ channelId: { $in: ids } })
        .toArray();
      for (const e of epgDocs) epgMap[e.channelId] = mapEPG(e);
    }

    const data = docs.map(doc => {
      const ch = mapChannel(doc);
      if (req.query.epg === 'true') {
        ch.epg = epgMap[ch.id] ?? null;
      }
      return ch;
    });

    console.log(`[/channels] page=${page} limit=${limit} returned=${data.length} total=${total}`);
    res.json({ total, page, limit, data });
  } catch (err) {
    console.error('❌ /channels error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ─── GET /channels/:id ────────────────────────────────────────────────────────
app.get('/channels/:id', async (req, res) => {
  try {
    const filter = buildFilter({ _id: new ObjectId(req.params.id) });
    const doc    = await db.collection(COLL_NAME).findOne(filter);
    if (!doc) return res.status(404).json({ error: 'Channel not found' });
    res.json(mapChannel(doc));
  } catch (err) {
    console.error('❌ /channels/:id error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ─── GET /groups ──────────────────────────────────────────────────────────────
app.get('/groups', async (req, res) => {
  try {
    const coll = db.collection(COLL_NAME);
const [byGenre, byGroup] = await Promise.all([
      coll.distinct('genre'),
      coll.distinct('group'),
    ]);
    const groups = [...new Set([...byGenre, ...byGroup])].filter(Boolean).sort();
    res.json(groups);
  } catch (err) {
    console.error('❌ /groups error:', err);
    res.status(500).json({ error: err.message });
  }
});

/**
 * GET /epg/status
 * Returns EPG sync health — how many channels have data, when last updated.
 */
app.get('/epg/status', async (req, res) => {
  try {
const [total, withEPG, latestDoc] = await Promise.all([
      db.collection(COLL_NAME).countDocuments(),
      db.collection(EPG_COLL).countDocuments(),
      db.collection(EPG_COLL).findOne({}, { sort: { updatedAt: -1 }, projection: { updatedAt: 1 } }),
    ]);

    const lastSync = latestDoc?.updatedAt ?? null;
    const ageMs    = lastSync ? Date.now() - new Date(lastSync).getTime() : null;

    res.json({
      whitelistedChannels: total,
      channelsWithEPG:     withEPG,
      coveragePercent:     total ? Math.round((withEPG / total) * 100) : 0,
      lastSync,
      ageMinutes:          ageMs !== null ? Math.round(ageMs / 60_000) : null,
      isStale:             ageMs !== null ? ageMs > 2 * 60 * 60 * 1000 : true,
    });
  } catch (err) {
    console.error('❌ /epg/status error:', err);
    res.status(500).json({ error: err.message });
  }
});

// ════════════════════════════════════════════════════════════════════════════
//  EPG ROUTES  (new)
// ════════════════════════════════════════════════════════════════════════════

/**
 * GET /epg/:channelId
 * Returns EPG (current + upcoming) for a single channel by its DB _id.
 *
 * Example:  GET /epg/69d955b233bbc2bff8ed6d59
 */
app.get('/epg/:channelId', async (req, res) => {
  try {
    const { channelId } = req.params;

    // Validate that the channel exists and is whitelisted
    let channelDoc;
    try {
      const filter = buildFilter({ _id: new ObjectId(channelId) });
      channelDoc   = await db.collection(COLL_NAME).findOne(filter, { projection: { name: 1 } });
    } catch {
      return res.status(400).json({ error: 'Invalid channelId format' });
    }

    if (!channelDoc) {
      return res.status(404).json({ error: 'Channel not found' });
    }

    const epgDoc = await db.collection(EPG_COLL).findOne({ channelId });

    if (!epgDoc) {
      return res.status(404).json({
        error:       'EPG data not available for this channel',
        channelId,
        channelName: channelDoc.name,
      });
    }

    res.json(mapEPG(epgDoc));
  } catch (err) {
    console.error('❌ /epg/:channelId error:', err);
    res.status(500).json({ error: err.message });
  }
});

/**
 * GET /epg
 * Bulk EPG retrieval.
 *
 * Query params:
 *   ids      — comma-separated list of channel DB _ids  (max 100)
 *              e.g. ?ids=abc123,def456,ghi789
 *
 * If no ?ids provided, returns EPG for ALL whitelisted channels (paginated).
 *   page     — page number (default 1)
 *   limit    — results per page (default 50, max 200)
 *
 * Example:
 *   GET /epg?ids=69d955b233bbc2bff8ed6d59,69d955b233bbc2bff8ed6d60
 *   GET /epg?page=1&limit=100
 */
app.get('/epg', async (req, res) => {
  try {
    // ── Mode 1: specific ids ───────────────────────────────────────────────
    if (req.query.ids) {
      const ids = req.query.ids
        .split(',')
        .map(s => s.trim())
        .filter(Boolean)
        .slice(0, 100);

      if (!ids.length) {
        return res.status(400).json({ error: 'No valid ids provided' });
      }

      const epgDocs = await db.collection(EPG_COLL)
        .find({ channelId: { $in: ids } })
        .toArray();

      // Preserve requested order; fill missing slots with null
      const epgMap = {};
      for (const doc of epgDocs) epgMap[doc.channelId] = mapEPG(doc);

      const data = ids.map(id => epgMap[id] ?? { channelId: id, current: null, upcoming: [], available: false });
      return res.json({ count: data.length, data });
    }

    // ── Mode 2: paginated full list (whitelisted channels only) ───────────
    const page  = Math.max(1, parseInt(req.query.page,  10) || 1);
    const limit = Math.min(200, Math.max(1, parseInt(req.query.limit, 10) || 50));
    const skip  = (page - 1) * limit;

    // Get whitelisted channel IDs first
   const whitelistDocs = await db.collection(COLL_NAME)
      .find({}, { projection: { _id: 1 } })
      .toArray();
    const whitelistedIds = whitelistDocs.map(d => d._id.toString());

    const [total, epgDocs] = await Promise.all([
      db.collection(EPG_COLL).countDocuments({ channelId: { $in: whitelistedIds } }),
      db.collection(EPG_COLL)
        .find({ channelId: { $in: whitelistedIds } })
        .sort({ channelName: 1 })
        .skip(skip)
        .limit(limit)
        .toArray(),
    ]);

    const data = epgDocs.map(mapEPG);
    console.log(`[/epg] page=${page} limit=${limit} returned=${data.length} total=${total}`);
    res.json({ total, page, limit, data });
  } catch (err) {
    console.error('❌ /epg error:', err);
    res.status(500).json({ error: err.message });
  }
});


app.get('/ping', (_req, res) => {
  res.json({ ok: true });
});
// ─────────────────────────────────────────────────────────────────────────────

const PORT = process.env.PORT || 3000;

server.listen(PORT, () => {
  console.log(`🚀 HTTP + WebSocket server running on port ${PORT}`);
  console.log(`   • ws://<host>:${PORT}/ws/pin-watch`);
  console.log(`   • ws://<host>:${PORT}/ws/channels  (streaming channel sync)`);
});