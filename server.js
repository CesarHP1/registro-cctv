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
  const filePath = path.resolve(PUBLIC_DIR, rel);
  if (!filePath.startsWith(PUBLIC_DIR)) { res.writeHead(403); return res.end("Forbidden"); }
  if (fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
    const ext = path.extname(filePath).toLowerCase();
    res.writeHead(200, { "Content-Type": MIME[ext] || "application/octet-stream", "Cache-Control": ext === ".html" ? "no-cache" : "public, max-age=86400" });
    return fs.createReadStream(filePath).pipe(res);
  }
}

res.writeHead(404);
res.end("Not found");
