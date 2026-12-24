const http = require("node:http");
const fs = require("node:fs");
const fsp = fs.promises;
const path = require("node:path");
const os = require("node:os");

const PORT = Number(process.env.PORT || 3000);
const PUBLIC_DIR = path.join(__dirname, "public");
const DATA_DIR = path.join(DATA_DIR_BASE = __dirname, "data");
const DB_FILE = path.join(DATA_DIR, "db.json");
const TMP_FILE = path.join(DATA_DIR, "db.tmp.json");
const BAK_FILE = path.join(DATA_DIR, "db.bak.json");
const BACKUP_DIR = path.join(DATA_DIR, "backups");
const DEST_FILE = path.join(DATA_DIR, "respaldo-destino.txt");
const GH_STATE_FILE = path.join(DATA_DIR, "gh-state.json");
const NO_UPDATE_FILE = path.join(DATA_DIR, "sin-auto-update.txt");

/* Repo de GitHub del que se actualizan index.html y supabase-local.js solos */
const GH_REPO = process.env.GH_REPO || "CesarHP1/registro-cctv";
const GH_BRANCH = process.env.GH_BRANCH || "main";
const GH_EVERY_MS = Number(process.env.GH_EVERY_MS || 10 * 60 * 1000); // cada 10 min

const TABLES = new Set(["cctv_actividades", "cctv_cortes", "cctv_inventarios", "cctv_config", "cctv_accesos"]);
const SYNC_TABLES = new Set(["cctv_actividades", "cctv_cortes", "cctv_inventarios", "cctv_config"]);
const MIME = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".mjs": "application/javascript; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".svg": "image/svg+xml",
  ".ico": "image/x-icon"
};

function emptyDB() {
  return { cctv_actividades: [], cctv_cortes: [], cctv_inventarios: [], cctv_config: [], cctv_accesos: [] };
}

function loadDB() {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  for (const file of [DB_FILE, BAK_FILE]) {
    try {
      if (fs.existsSync(file)) {
        const parsed = JSON.parse(fs.readFileSync(file, "utf8"));
        const base = emptyDB();
        for (const t of TABLES) if (Array.isArray(parsed[t])) base[t] = parsed[t];
        return base;
      }
    } catch (e) {}
  }
  try { if (fs.existsSync(DB_FILE)) fs.copyFileSync(DB_FILE, path.join(DATA_DIR, "db.danado." + Date.now() + ".json")); } catch (e) {}
  const fresh = emptyDB();
  fs.writeFileSync(DB_FILE, JSON.stringify(fresh), "utf8");
  return fresh;
}

const db = loadDB();
let saveChain = Promise.resolve();
function scheduleSave() {
  const snapshot = JSON.stringify(db);
  saveChain = saveChain.then(async () => {
    try {
      await fsp.mkdir(DATA_DIR, { recursive: true });
      await fsp.writeFile(TMP_FILE, snapshot, "utf8");
      if (fs.existsSync(DB_FILE)) await fsp.copyFile(DB_FILE, BAK_FILE).catch(() => {});
      await fsp.rename(TMP_FILE, DB_FILE);
    } catch (err) {
      console.error("Error guardando db.json:", err.message);
    }
  });
}

/* ---- respaldos ---- */
function today() {
  const d = new Date(), p = n => String(n).padStart(2, "0");
  return d.getFullYear() + "-" + p(d.getMonth() + 1) + "-" + p(d.getDate());
}
function prune(dir, re, keep) {
  const list = fs.readdirSync(dir).filter(f => re.test(f)).sort();
  list.slice(0, Math.max(0, list.length - keep)).forEach(f => { try { fs.unlinkSync(path.join(dir, f)); } catch (e) {} });
}
function backupDaily() {
  try {
    if (!fs.existsSync(DB_FILE)) return;
    fs.mkdirSync(BACKUP_DIR, { recursive: true });
    const name = "db-" + today() + ".json", file = path.join(BACKUP_DIR, name);
    fs.copyFileSync(DB_FILE, file);
    prune(BACKUP_DIR, /^db-\d{4}-\d{2}-\d{2}\.json$/, 14);
    if (fs.existsSync(DEST_FILE)) {
      const dest = fs.readFileSync(DEST_FILE, "utf8").split(/\r?\n/)[0].trim();
      if (dest) {
        fs.mkdirSync(dest, { recursive: true });
        fs.copyFileSync(file, path.join(dest, name));
        prune(dest, /^db-\d{4}-\d{2}-\d{2}\.json$/, 30);
      }
    }
  } catch (e) {
    console.error("Respaldo:", e.message);
  }
}
let lastPre = 0;
function backupNow(label) {
  try {
    if (Date.now() - lastPre < 10 * 60 * 1000 || !fs.existsSync(DB_FILE)) return;
    lastPre = Date.now();
    fs.mkdirSync(BACKUP_DIR, { recursive: true });
    fs.copyFileSync(DB_FILE, path.join(BACKUP_DIR, label + "-" + Date.now() + ".json"));
    prune(BACKUP_DIR, new RegExp("^" + label + "-\\d+\\.json$"), 10);
  } catch (e) {}
}
setTimeout(backupDaily, 2000);
setInterval(backupDaily, 3 * 60 * 60 * 1000);

/* ---- auto-actualizacion de index.html y supabase-local.js desde GitHub (ETag: 0 bytes si no cambio) ---- */
const GH_FILES = [
  { name: "index.html", ok: s => s.length > 20000 && /<!DOCTYPE html>/i.test(s) && /<\/html>/i.test(s) && /SB_URL/.test(s) },
  { name: "supabase-local.js", ok: s => s.length > 500 && /window\.supabase/.test(s) && /createClient/.test(s) }
];
let ghState = {};
try { ghState = JSON.parse(fs.readFileSync(GH_STATE_FILE, "utf8")); } catch (e) {}
let ghRunning = false, ghWarned = false;

async function checkGithubUpdate() {
  if (ghRunning || fs.existsSync(NO_UPDATE_FILE)) return;
  ghRunning = true;
  try {
    let changed = false;
    for (const f of GH_FILES) {
      const url = `https://raw.githubusercontent.com/${GH_REPO}/${GH_BRANCH}/${f.name}`;
      const headers = {};
      if (ghState[f.name]) headers["If-None-Match"] = ghState[f.name];
      const res = await fetch(url, { headers, signal: AbortSignal.timeout(20000) });
      if (res.status === 304) continue;
      if (!res.ok) throw new Error(`${f.name}: HTTP ${res.status}`);
      const text = await res.text();
      if (!f.ok(text)) { console.log(`[github] ${f.name} ignorado (contenido incompleto)`); continue; }

      const targets = [path.join(__dirname, f.name)];
      const pubFile = path.join(PUBLIC_DIR, f.name);
      if (fs.existsSync(pubFile)) targets.push(pubFile);

      let sameAll = true;
      for (const dst of targets) {
        try { if (fs.readFileSync(dst, "utf8") === text) continue; } catch (e) {}
        sameAll = false;
        fs.mkdirSync(BACKUP_DIR, { recursive: true });
        if (fs.existsSync(dst)) fs.copyFileSync(dst, path.join(BACKUP_DIR, f.name + ".prev"));
        const tmp = dst + ".tmp";
        fs.writeFileSync(tmp, text, "utf8");
        fs.renameSync(tmp, dst);
        console.log(`[github] ${f.name} actualizado desde GitHub -> recarga la pagina con F5`);
      }
      const etag = res.headers.get("etag");
      if (etag) { ghState[f.name] = etag; changed = true; }
      if (sameAll && etag) changed = true;
    }
    if (changed) {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      fs.writeFileSync(GH_STATE_FILE, JSON.stringify(ghState), "utf8");
    }
    ghWarned = false;
  } catch (e) {
    if (!ghWarned) {
      ghWarned = true;
      console.log("[github] sin revision por ahora (" + e.message.slice(0, 80) + "). Sigo usando los archivos locales.");
    }
  } finally {
    ghRunning = false;
  }
}
setTimeout(checkGithubUpdate, 5000);
setInterval(checkGithubUpdate, GH_EVERY_MS);

/* ---- eventos SSE en tiempo real ---- */
const sseClients = new Set();
function broadcast(payload) {
  const line = "data: " + JSON.stringify(payload) + "\n\n";
  for (const res of sseClients) {
    try { res.write(line); } catch (e) { sseClients.delete(res); }
  }
}
setInterval(() => {
  for (const res of sseClients) {
    try { res.write(": ping\n\n"); } catch (e) { sseClients.delete(res); }
  }
}, 25000);

/* ---- sincronizacion automatica con Supabase ---- */
const sync = require("./sync.js")({ db, scheduleSave, broadcast, dataDir: DATA_DIR, appDir: __dirname, backupNow });

function readJson(req, limit = 50 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on("data", c => {
      total += c.length;
      if (total > limit) { reject(new Error("Payload muy grande")); req.destroy(); return; }
      chunks.push(c);
    });
    req.on("end", () => {
      try { resolve(JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}")); }
      catch (e) { reject(e); }
    });
    req.on("error", reject);
  });
}

function sendJson(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
  res.end(body);
}

const server = http.createServer(async (req, res) => {
  try {
    const u = new URL(req.url, "http://localhost");
    const pathname = decodeURIComponent(u.pathname);

    if (req.method === "GET" && pathname === "/api/events") {
      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache, no-transform",
        "Connection": "keep-alive"
      });
      res.write(": connected\n\n");
      sseClients.add(res);
      req.on("close", () => sseClients.delete(res));
      return;
    }

    if (req.method === "GET" && pathname === "/api/sync-status") {
      return sendJson(res, 200, sync.status());
    }

    const mGet = pathname.match(/^\/api\/db\/([^/]+)$/);
    if (req.method === "GET" && mGet && TABLES.has(mGet[1])) {
      return sendJson(res, 200, db[mGet[1]]);
    }

    const mUp = pathname.match(/^\/api\/db\/([^/]+)\/upsert$/);
    if (req.method === "POST" && mUp && TABLES.has(mUp[1])) {
      const table = mUp[1], body = await readJson(req);
      const rows = Array.isArray(body.rows) ? body.rows : (body.row ? [body.row] : []);
      const events = [];
      for (const row of rows) {
        if (!row || !row.id) continue;
        if (SYNC_TABLES.has(table)) row._ts = new Date().toISOString();
        const idx = db[table].findIndex(x => x.id === row.id);
        if (idx >= 0) {
          db[table][idx] = Object.assign({}, db[table][idx], row);
          events.push({ eventType: "UPDATE", table, new: db[table][idx], clientId: body.clientId });
        } else {
          db[table].push(row);
          events.push({ eventType: "INSERT", table, new: row, clientId: body.clientId });
        }
      }
      if (table === "cctv_accesos" && db[table].length > 200) {
        db[table] = db[table].sort((a, b) => String(b.ts || b.fecha || "").localeCompare(String(a.ts || a.fecha || ""))).slice(0, 200);
      }
      scheduleSave();
      if (SYNC_TABLES.has(table) || table === "cctv_accesos") sync.kick(table);
      if (events.length > 3) broadcast({ eventType: "RELOAD", table, clientId: body.clientId });
      else events.forEach(ev => broadcast(ev));
      return sendJson(res, 200, { ok: true, count: events.length });
    }

    const mDel = pathname.match(/^\/api\/db\/([^/]+)\/delete$/);
    if (req.method === "POST" && mDel && TABLES.has(mDel[1])) {
      const table = mDel[1], body = await readJson(req);
      if (body.clearAll) {
        db[table] = [];
        scheduleSave();
        broadcast({ eventType: "CLEAR", table, clientId: body.clientId });
      } else if (body.id) {
        db[table] = db[table].filter(x => x.id !== body.id);
        scheduleSave();
        broadcast({ eventType: "DELETE", table, old: { id: body.id }, clientId: body.clientId });
      }
      if (SYNC_TABLES.has(table)) sync.kick(table);
      return sendJson(res, 200, { ok: true });
    }

    if (req.method === "GET") {
      const rel = pathname === "/" ? "index.html" : pathname.replace(/^\/+/, "");
      let filePath = path.resolve(PUBLIC_DIR, rel);
      if (filePath !== PUBLIC_DIR && !filePath.startsWith(PUBLIC_DIR + path.sep)) { res.writeHead(403); return res.end("Forbidden"); }
      if (!fs.existsSync(filePath) && (rel === "index.html" || rel === "supabase-local.js")) {
        const alt = path.join(__dirname, rel);
        if (fs.existsSync(alt)) filePath = alt;
      }
      if (fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
        const ext = path.extname(filePath).toLowerCase();
        res.writeHead(200, { "Content-Type": MIME[ext] || "application/octet-stream", "Cache-Control": ext === ".html" ? "no-cache" : "public, max-age=86400" });
        return fs.createReadStream(filePath).pipe(res);
      }
    }

    res.writeHead(404);
    res.end("Not found");
  } catch (err) {
    res.writeHead(500);
    res.end("Error: " + err.message);
  }
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("\n=== SERVIDOR CCTV LOCAL ACTIVO ===");
  console.log("Local:   http://localhost:" + PORT);
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const ni of nets[name] || []) {
      if (ni.family === "IPv4" && !ni.internal) {
        console.log("Oficina: http://" + ni.address + ":" + PORT);
      }
    }
  }
  console.log("Datos:   " + DB_FILE);
  console.log("Respaldo diario: " + BACKUP_DIR);
  console.log("Nube:    sincronizacion automatica con Supabase (revisa cada minuto)");
  console.log("GitHub:  auto-actualiza index.html y supabase-local.js (cada 10 min)");
  console.log("Presiona Ctrl+C para detener.\n");
});
