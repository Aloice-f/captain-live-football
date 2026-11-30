// Captain: serves the page, a cached /api/matches feed, and a live /api/stream (Server-Sent Events) from football-data.org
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

async function getMatches(maxAge = CACHE_MS) {
  const now = Date.now();
  if (cache.data && now - cache.at < maxAge) return cache;
  if (!KEY) throw new Error("FOOTBALL_DATA_KEY is not set");
  const iso = (t) => new Date(t).toISOString().slice(0, 10);
  const url = `https://api.football-data.org/v4/matches?competitions=${COMPETITIONS}&dateFrom=${iso(now - 5 * DAY)}&dateTo=${iso(now + 5 * DAY)}`;
  try {
    const r = await fetch(url, { headers: { "X-Auth-Token": KEY } });
    if (!r.ok) throw new Error(`football-data.org answered ${r.status}`);
    const j = await r.json();
    cache = { at: now, data: (j.matches || []).map(shape) };
  } catch (e) {
    if (cache.data) return cache; // serve the last good data if the API hiccups
    throw e;
  }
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
  const file = path.join(__dirname, "public", pathname === "/" ? "index.html" : pathname);
  if (!file.startsWith(path.join(__dirname, "public"))) { res.writeHead(403); res.end(); return; }
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); res.end("Not found"); return; }
    res.writeHead(200, { "Content-Type": TYPES[path.extname(file)] || "application/octet-stream" });
    res.end(buf);
  });
}).listen(PORT, () => console.log("Captain running on port " + PORT));
