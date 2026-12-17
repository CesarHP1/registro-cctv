const http = require("node:http");
const fs = require("node:fs");
const fsp = fs.promises;
const path = require("node:path");
const os = require("node:os");

const PORT = Number(process.env.PORT || 3000);
const PUBLIC_DIR = path.join(__dirname, "public");
const DATA_DIR = path.join(__dirname, "data");
const DB_FILE = path.join(DATA_DIR, "db.json");
const TMP_FILE = path.join(DATA_DIR, "db.tmp.json");
const BAK_FILE = path.join(DATA_DIR, "db.bak.json");

const TABLES = new Set(["cctv_actividades", "cctv_cortes", "cctv_inventarios", "cctv_config", "cctv_accesos"]);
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
      return sendJson(res, 200, { ok: true });
    }

    if (req.method === "GET") {
      const rel = pathname === "/" ? "index.html" : pathname.replace(/^\/+/, "");
      let filePath = path.resolve(PUBLIC_DIR, rel);
      if (filePath !== PUBLIC_DIR && !filePath.startsWith(PUBLIC_DIR + path.sep)) { res.writeHead(403); return res.end("Forbidden"); }
      if (!fs.existsSync(filePath) && (rel === "index.html" || rel.startsWith("vendor/"))) {
        const alt = path.resolve(__dirname, rel);
        if (alt.startsWith(__dirname + path.sep) && fs.existsSync(alt)) filePath = alt;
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
  console.log("Presiona Ctrl+C para detener.\n");
});
