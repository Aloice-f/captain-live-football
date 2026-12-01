// Captain: serves the page, a cached /api/matches feed (football-data.org + ESPN), /api/standings league tables, and a live /api/stream (Server-Sent Events) from football-data.org
const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = process.env.PORT || 3000;
const KEY = process.env.FOOTBALL_DATA_KEY;
// PL Premier League, PD La Liga, SA Serie A, BL1 Bundesliga, FL1 Ligue 1, CL Champions League
const COMPETITIONS = process.env.COMPETITIONS || "PL,PD,SA,BL1,FL1,CL";
const CACHE_MS = 30 * 1000; // idle cache: stays well under the free limit of 10 requests a minute
const LIVE_POLL_MS = 15 * 1000; // upstream poll while a match is live (4 requests a minute)
const IDLE_POLL_MS = 60 * 1000; // upstream poll when nothing is live
const HEARTBEAT_MS = 25 * 1000; // keeps proxies from closing idle streams
const DAY = 864e5;

let cache = { at: 0, data: null };

const status = (s) =>
  ["IN_PLAY", "PAUSED", "LIVE"].includes(s) ? "live"
  : ["FINISHED", "AWARDED"].includes(s) ? "ft"
  : "up";

const shape = (m) => ({
  id: m.id,
  c: m.competition.name,
  utc: m.utcDate,
  h: m.homeTeam.shortName || m.homeTeam.name,
  a: m.awayTeam.shortName || m.awayTeam.name,
  hc: m.homeTeam.crest || null,
  ac: m.awayTeam.crest || null,
  hs: m.score?.fullTime?.home ?? 0,
  as: m.score?.fullTime?.away ?? 0,
  s: status(m.status),
  paused: m.status === "PAUSED",
  minute: m.minute || null,
});

// ---- ESPN leagues (no key needed). Extra leagues football-data.org's free plan lacks. ----
// [espn id, display name, table-zone kind]. Override with ESPN_EXTRA="usa.1:MLS,ned.1:Eredivisie" (kind "none").
const ESPN_DEFAULT = [
  ["uefa.europa", "UEFA Europa League", "ucl"],
  ["uefa.europa.conf", "UEFA Conference League", "ucl"],
  ["usa.1", "MLS", "mls"],
  ["eng.2", "Championship", "champ"],
  ["ned.1", "Eredivisie", "rel2po"],
  ["por.1", "Primeira Liga", "rel2po"],
  ["sco.1", "Scottish Premiership", "none"],
  ["bra.1", "Brasileirão Série A", "rel4"],
  ["ksa.1", "Saudi Pro League", "rel3"],
];
const ESPN_LEAGUES = process.env.ESPN_EXTRA
  ? process.env.ESPN_EXTRA.split(",").map((x) => x.split(":")).filter((x) => x[0]).map(([id, name]) => [id.trim(), (name || id).trim(), "none"])
  : ESPN_DEFAULT;
const ESPN_BASE = "https://site.api.espn.com/apis";
const ymd = (t) => new Date(t).toISOString().slice(0, 10).replace(/-/g, "");

const fdStore = { at: 0, data: null };
const esStore = { at: 0, data: null };

// Return fresh data, or the last good copy if the upstream hiccups.
async function fresh(store, maxAge, fn) {
  const now = Date.now();
  if (store.data && now - store.at < maxAge) return store.data;
  try { store.data = await fn(); store.at = now; }
  catch (e) { if (!store.data) throw e; console.error("upstream:", e.message); }
  return store.data;
}

async function fetchFootballData() {
  const now = Date.now();
  const iso = (t) => new Date(t).toISOString().slice(0, 10);
  const url = `https://api.football-data.org/v4/matches?competitions=${COMPETITIONS}&dateFrom=${iso(now - 5 * DAY)}&dateTo=${iso(now + 5 * DAY)}`;
  const r = await fetch(url, { headers: { "X-Auth-Token": KEY } });
  if (!r.ok) throw new Error(`football-data.org answered ${r.status}`);
  const j = await r.json();
  return (j.matches || []).map(shape);
}

async function fetchEspnMatches() {
  const now = Date.now();
  const range = `${ymd(now - 5 * DAY)}-${ymd(now + 5 * DAY)}`;
  const results = await Promise.allSettled(ESPN_LEAGUES.map(async ([id, name]) => {
    const r = await fetch(`${ESPN_BASE}/site/v2/sports/soccer/${id}/scoreboard?dates=${range}&limit=300`);
    if (!r.ok) throw new Error(`ESPN ${id} answered ${r.status}`);
    const j = await r.json();
    const out = [];
    for (const ev of j.events || []) {
      const comp = ev.competitions?.[0];
      const cs = comp?.competitors || [];
      const home = cs.find((x) => x.homeAway === "home") || cs[0];
      const away = cs.find((x) => x.homeAway === "away") || cs[1];
      const t = comp?.status?.type || ev.status?.type || {};
      if (!home || !away || /POSTPONED|CANCEL/.test(t.name || "")) continue;
      const utc = new Date(ev.date || comp?.date);
      if (!Number.isFinite(utc.getTime())) continue;
      const st = t.state === "in" ? "live" : t.state === "post" ? "ft" : "up";
      const num = (v) => (st === "up" ? 0 : parseInt(v, 10) || 0);
      out.push({
        id: "e" + ev.id, c: name, utc: utc.toISOString(),
        h: home.team?.displayName || home.team?.name || "Home",
        a: away.team?.displayName || away.team?.name || "Away",
        hc: home.team?.logo || null, ac: away.team?.logo || null,
        hs: num(home.score), as: num(away.score), s: st,
        paused: t.name === "STATUS_HALFTIME",
        minute: st === "live" ? (comp?.status?.displayClock || "").replace(/[^\d+]/g, "") || null : null,
      });
    }
    return out;
  }));
  const ok = results.filter((x) => x.status === "fulfilled");
  if (!ok.length) throw results[0]?.reason || new Error("ESPN unavailable");
  results.filter((x) => x.status === "rejected").forEach((x) => console.error("espn:", x.reason.message));
  return ok.flatMap((x) => x.value);
}

async function getMatches(maxAge = CACHE_MS) {
  const now = Date.now();
  if (cache.data && now - cache.at < maxAge) return cache;
  const [fd, es] = await Promise.allSettled([
    KEY ? fresh(fdStore, maxAge, fetchFootballData) : Promise.resolve([]),
    ESPN_LEAGUES.length ? fresh(esStore, maxAge, fetchEspnMatches) : Promise.resolve([]),
  ]);
  if (fd.status === "rejected" && es.status === "rejected") {
    if (cache.data) return cache; // serve the last good data if both feeds hiccup
    throw fd.reason;
  }
  if (fd.status === "rejected") console.error(fd.reason.message);
  if (es.status === "rejected") console.error(es.reason.message);
  const data = [...(fd.value || []), ...(es.value || [])];
  if (!data.length && cache.data) return cache;
  cache = { at: now, data };
  return cache;
}

// ---- Live streaming (Server-Sent Events) ----
const clients = new Set();
let pollTimer = null;
let lastSig = "";

const send = (res, event, data) => res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
const broadcast = (event, data) => clients.forEach((res) => send(res, event, data));

// Only what changes during play; used to detect an update worth pushing.
const signature = (list) => list.map((m) => `${m.id}:${m.s}:${m.hs}-${m.as}:${m.minute}:${m.paused}`).join("|");

async function poll() {
  pollTimer = null;
  if (!clients.size) return; // nobody listening: stop polling and save API quota
  let anyLive = false;
  try {
    const c = await getMatches(LIVE_POLL_MS - 1000);
    anyLive = c.data.some((m) => m.s === "live");
    const sig = signature(c.data);
    if (sig !== lastSig) {
      lastSig = sig;
      broadcast("matches", { updated: c.at, matches: c.data });
    }
  } catch (e) {
    console.error("stream poll:", e.message);
  }
  pollTimer = setTimeout(poll, anyLive ? LIVE_POLL_MS : IDLE_POLL_MS);
}

function handleStream(req, res) {
  res.writeHead(200, {
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-cache, no-transform",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no", // disable proxy buffering (nginx / Render)
  });
  res.write("retry: 5000\n\n"); // browser reconnects after 5s if dropped
  clients.add(res);
  // Send the current snapshot straight away so the page fills in at once.
  getMatches()
    .then((c) => { lastSig = signature(c.data); send(res, "matches", { updated: c.at, matches: c.data }); })
    .catch((e) => send(res, "problem", { error: e.message }));
  if (!pollTimer) pollTimer = setTimeout(poll, LIVE_POLL_MS);
  const beat = setInterval(() => res.write(": ping\n\n"), HEARTBEAT_MS);
  req.on("close", () => { clearInterval(beat); clients.delete(res); });
}

// ---- League tables (standings) ----
const STAND_MS = 10 * 60 * 1000; // standings change slowly: refresh every 10 minutes
const KIND = { PL: "top4", PD: "top4", SA: "top4", FL1: "top4", BL1: "bl", CL: "ucl" };
let stCache = { at: 0, data: null };
let stBusy = null;
const normRow = (t) => ({
  pos: t.position,
  team: t.team.shortName || t.team.name,
  crest: t.team.crest || null,
  p: t.playedGames, w: t.won, d: t.draw, l: t.lost,
  gf: t.goalsFor, ga: t.goalsAgainst, gd: t.goalDifference, pts: t.points,
  form: t.form ? String(t.form).split(",") : [],
});

async function getStandings() {
  const now = Date.now();
  if (stCache.data && now - stCache.at < STAND_MS) return stCache;
  if (stBusy) return stBusy;
  stBusy = (async () => {
    const tables = [];
    for (const raw of KEY ? COMPETITIONS.split(",") : []) {
      const code = raw.trim();
      if (!code) continue;
      try {
        const r = await fetch(`https://api.football-data.org/v4/competitions/${code}/standings`, { headers: { "X-Auth-Token": KEY } });
        if (!r.ok) throw new Error(`answered ${r.status}`);
        const j = await r.json();
        const total = (j.standings || []).filter((x) => x.type === "TOTAL");
        if (total.length) tables.push({
          code, kind: KIND[code] || "none", name: j.competition?.name || code,
          groups: total.map((x) => ({ group: x.group && x.group !== "null" ? String(x.group).replace(/_/g, " ") : null, rows: x.table.map(normRow) })),
        });
      } catch (e) { console.error("standings " + code + ":", e.message); }
      await new Promise((ok) => setTimeout(ok, 800)); // stay under the free 10 requests/minute limit
    }
    // ESPN leagues, in parallel (no key, no tight rate limit)
    const extra = await Promise.allSettled(ESPN_LEAGUES.map(async ([id, name, kind]) => {
      const r = await fetch(`${ESPN_BASE}/v2/sports/soccer/${id}/standings`);
      if (!r.ok) throw new Error(`answered ${r.status}`);
      const j = await r.json();
      const groups = [];
      const kids = j.children || [];
      for (const ch of kids) {
        const entries = ch.standings?.entries || [];
        if (!entries.length) continue;
        const rows = entries.map((e) => {
          const st = {};
          (e.stats || []).forEach((x) => { st[x.name] = x.value; });
          const gf = st.pointsFor ?? 0, ga = st.pointsAgainst ?? 0;
          return {
            pos: st.rank || 0, team: e.team?.displayName || e.team?.name || "", crest: e.team?.logos?.[0]?.href || null,
            p: st.gamesPlayed ?? 0, w: st.wins ?? 0, d: st.ties ?? 0, l: st.losses ?? 0,
            gf, ga, gd: st.pointDifferential ?? gf - ga, pts: st.points ?? 0, form: [],
          };
        }).sort((a, b) => a.pos - b.pos);
        groups.push({ group: kids.length > 1 ? ch.name : null, rows });
      }
      if (!groups.length) throw new Error("no table");
      return { code: id, kind, name, groups };
    }));
    extra.forEach((x, i) => { if (x.status === "fulfilled") tables.push(x.value); else console.error("espn standings " + ESPN_LEAGUES[i][0] + ":", x.reason.message); });
    if (tables.length) stCache = { at: Date.now(), data: tables };
    else if (!stCache.data) throw new Error("No standings available");
    return stCache;
  })().finally(() => { stBusy = null; });
  return stBusy;
}

const TYPES = { ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css", ".png": "image/png", ".svg": "image/svg+xml", ".ico": "image/x-icon" };

http.createServer(async (req, res) => {
  const { pathname } = new URL(req.url, "http://x");
  if (pathname === "/health") { res.end("ok"); return; }
  if (pathname === "/api/stream") { handleStream(req, res); return; }
  if (pathname === "/api/matches") {
    try {
      const c = await getMatches();
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "public, max-age=15" });
      res.end(JSON.stringify({ updated: c.at, matches: c.data }));
    } catch (e) {
      console.error(e.message);
      res.writeHead(502, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }
  if (pathname === "/api/standings") {
    try {
      const c = await getStandings();
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "public, max-age=60" });
      res.end(JSON.stringify({ updated: c.at, tables: c.data }));
    } catch (e) {
      console.error(e.message);
      res.writeHead(502, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: e.message }));
    }
    return;
  }
  const file = path.join(__dirname, "public", pathname === "/" ? "index.html" : pathname);
  if (!file.startsWith(path.join(__dirname, "public"))) { res.writeHead(403); res.end(); return; }
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); res.end("Not found"); return; }
    res.writeHead(200, { "Content-Type": TYPES[path.extname(file)] || "application/octet-stream" });
    res.end(buf);
  });
}).listen(PORT, () => console.log("Captain running on port " + PORT));