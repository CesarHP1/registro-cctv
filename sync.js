"use strict";
/* sync.js - sincroniza el servidor local con Supabase en ambos sentidos.
   - Tablas: cctv_actividades, cctv_cortes, cctv_inventarios
   - cctv_config: sincroniza chat:* (mensajes/avisos) y u:* (cuentas). NO toca main (CCTV).
   - cctv_accesos: solo agrega nuevos (cada 5 min o al iniciar sesion), no borra.
   - Interruptores opcionales en data/:
     sync-apagado.txt | sync-sin-chat.txt | sync-sin-usuarios.txt | sync-sin-accesos.txt */
const fs = require("node:fs");
const path = require("node:path");
const crypto = require("node:crypto");

module.exports = function startSync(ctx) {
  const { db, scheduleSave, broadcast, dataDir, appDir, backupNow } = ctx;
  const TABLES = ["cctv_actividades", "cctv_cortes", "cctv_inventarios"];
  const BASE_FILE = path.join(dataDir, "sync-base.json");
  const OFF_FILE = path.join(dataDir, "sync-apagado.txt");
  const NO_CHAT_FILE = path.join(dataDir, "sync-sin-chat.txt");
  const NO_USER_FILE = path.join(dataDir, "sync-sin-usuarios.txt");
  const NO_ACC_FILE = path.join(dataDir, "sync-sin-accesos.txt");
  const EVERY = Number(process.env.SYNC_EVERY_MS || 60000);
  const ACC_EVERY_CYCLES = 5;
  const PAGE = 1000, CHUNK = 20, META = new Set(["_ts", "updated_at"]);

  let base = {};
  try { base = JSON.parse(fs.readFileSync(BASE_FILE, "utf8")); } catch (e) {}
  const saveBase = () => {
    try { fs.writeFileSync(BASE_FILE + ".tmp", JSON.stringify(base)); fs.renameSync(BASE_FILE + ".tmp", BASE_FILE); }
    catch (e) { console.error("[nube] no pude guardar sync-base:", e.message); }
  };

  const norm = v => (v === null || v === undefined) ? "" : String(v);
  const hash = row => {
    const o = {};
    Object.keys(row).sort().forEach(k => { if (!META.has(k) && norm(row[k]) !== "") o[k] = norm(row[k]); });
    return crypto.createHash("sha1").update(JSON.stringify(o)).digest("hex");
  };
  const payload = row => { const o = {}; Object.keys(row).forEach(k => { if (!META.has(k)) o[k] = row[k]; }); return o; };
  const fromCloud = r => {
    const o = {};
    Object.keys(r).forEach(k => { if (k !== "updated_at") o[k] = r[k] === null ? "" : r[k]; });
    if (r.updated_at) o._ts = r.updated_at;
    return o;
  };

  function readCfg() {
    for (const f of [path.join(appDir, "index.html"), path.join(appDir, "public", "index.html")]) {
      try {
        const h = fs.readFileSync(f, "utf8");
        const u = h.match(/const\s+SB_URL\s*=\s*"([^"]+)"/), k = h.match(/const\s+SB_KEY\s*=\s*"([^"]+)"/);
        if (u && k) return { url: u[1].replace(/\/+$/, ""), key: k[1] };
      } catch (e) {}
    }
    return null;
  }

  async function sb(cfg, method, q, body, extra) {
    const res = await fetch(cfg.url + "/rest/v1/" + q, {
      method,
      headers: Object.assign({ apikey: cfg.key, Authorization: "Bearer " + cfg.key, "Content-Type": "application/json" }, extra || {}),
      body: body ? JSON.stringify(body) : undefined,
      signal: AbortSignal.timeout(30000)
    });
    const text = await res.text();
    if (!res.ok) { const e = new Error("HTTP " + res.status + " " + text.slice(0, 200)); e.body = text; throw e; }
    return text ? JSON.parse(text) : null;
  }
  const idList = ids => "(" + encodeURIComponent(ids.map(x => '"' + String(x).replace(/"/g, "") + '"').join(",")) + ")";

  async function cloudIndex(cfg, t) {
    const out = [];
    for (let off = 0; ; off += PAGE) {
      const rows = await sb(cfg, "GET", `${t}?select=id,updated_at&order=id&limit=${PAGE}&offset=${off}`);
      out.push(...rows);
      if (rows.length < PAGE) break;
    }
    return out;
  }
  async function cloudRows(cfg, t, ids) {
    const out = [];
    for (let i = 0; i < ids.length; i += CHUNK) out.push(...await sb(cfg, "GET", `${t}?select=*&id=in.${idList(ids.slice(i, i + CHUNK))}`));
    return out;
  }
  async function cloudPush(cfg, t, rows, returnCols) {
    const res = [];
    let batch = [], size = 0;
    const qs = returnCols ? `${t}?on_conflict=id&select=${returnCols}` : `${t}?on_conflict=id`;
    const prefer = returnCols ? "resolution=merge-duplicates,return=representation" : "resolution=merge-duplicates";
    const flush = async () => {
      if (!batch.length) return;
      const r = await sb(cfg, "POST", qs, batch, { Prefer: prefer });
      if (Array.isArray(r)) res.push(...r);
      batch = []; size = 0;
    };
    for (const row of rows) {
      const o = payload(row), s = JSON.stringify(o).length;
      if (batch.length && size + s > 900000) await flush();
      batch.push(o); size += s;
    }
    await flush();
    return res;
  }
  async function cloudDelete(cfg, t, ids) {
    for (let i = 0; i < ids.length; i += CHUNK) await sb(cfg, "DELETE", `${t}?id=in.${idList(ids.slice(i, i + CHUNK))}`);
  }

  const warned = new Set();
  const warnOnce = (k, msg) => { if (!warned.has(k)) { warned.add(k); console.log("[nube] " + msg); } };

  async function syncGeneric(cfg, t, baseKey, label, localRows, cloudIdxRows) {
    const B = base[baseKey] = base[baseKey] || {};
    const lmap = new Map(localRows.map(r => [r.id, r]));
    const cmap = new Map(cloudIdxRows.map(r => [r.id, r.updated_at]));
    const seen = {}, push = [], pull = [], check = [], delLocal = [], delCloud = [];

    for (const id of new Set([...lmap.keys(), ...cmap.keys()])) {
      const l = lmap.get(id), inC = cmap.has(id), b = B[id];
      if (l) seen[id] = hash(l);
      if (l && inC) {
        if (!b) check.push(id);
        else {
          const lc = seen[id] !== b.h, cc = cmap.get(id) !== b.u;
          if (lc && cc) check.push(id); else if (lc) push.push(id); else if (cc) pull.push(id);
        }
      } else if (l) {
        if (b) delLocal.push(id); else push.push(id);
      } else {
        if (b) delCloud.push(id); else pull.push(id);
      }
    }

    const total = Math.max(lmap.size, cmap.size), maxDel = Math.max(10, Math.floor(total * 0.5));
    if (delLocal.length > maxDel || delCloud.length > maxDel) {
      warnOnce(baseKey + ":del:" + delLocal.length + ":" + delCloud.length,
        `${label}: demasiados borrados de golpe (${delLocal.length} en local, ${delCloud.length} en la nube). No se borra nada; revisa.`);
      delLocal.length = 0; delCloud.length = 0;
    }

    if (check.length) {
      const cl = new Map((await cloudRows(cfg, t, check)).map(r => [r.id, r]));
      for (const id of check) {
        const c = cl.get(id), l = lmap.get(id);
        if (!c || !l) continue;
        if (hash(fromCloud(c)) === seen[id]) { B[id] = { h: seen[id], u: c.updated_at }; continue; }
        const lt = Date.parse(l._ts || ""), ct = Date.parse(c.updated_at);
        if (!(lt > 0) || lt >= ct) push.push(id); else pull.push(id);
      }
    }

    let up = 0, down = 0, del = 0, dirty = false;

    if (pull.length) {
      const rows = await cloudRows(cfg, t, pull), events = [];
      if (rows.length && t !== "cctv_config") backupNow("pre-sync");
      for (const r of rows) {
        const i = db[t].findIndex(x => x.id === r.id);
        if (i >= 0 && hash(db[t][i]) !== seen[r.id]) continue;
        const row = fromCloud(r);
        if (i >= 0) db[t][i] = row; else db[t].push(row);
        B[r.id] = { h: hash(row), u: r.updated_at };
        events.push({ eventType: i >= 0 ? "UPDATE" : "INSERT", table: t, new: row });
        down++; dirty = true;
      }
      if (events.length > 3) broadcast({ eventType: "RELOAD", table: t });
      else events.forEach(ev => broadcast(ev));
    }

    if (push.length) {
      const rows = push.map(id => lmap.get(id)).filter(Boolean);
      const um = new Map((await cloudPush(cfg, t, rows, "id,updated_at")).map(r => [r.id, r.updated_at]));
      for (const r of rows) if (um.has(r.id)) { B[r.id] = { h: seen[r.id] || hash(r), u: um.get(r.id) }; up++; }
    }

    if (delLocal.length) {
      if (t !== "cctv_config") backupNow("pre-sync");
      const delSet = new Set(delLocal);
      db[t] = db[t].filter(r => !delSet.has(r.id));
      delLocal.forEach(id => { delete B[id]; broadcast({ eventType: "DELETE", table: t, old: { id } }); });
      del += delLocal.length; dirty = true;
    }
    if (delCloud.length) {
      await cloudDelete(cfg, t, delCloud);
      delCloud.forEach(id => { delete B[id]; });
      del += delCloud.length;
    }

    if (dirty) scheduleSave();
    if (up || down || del || check.length) saveBase();
    if (up || down || del) console.log(`[nube] ${label}: subidos ${up}, bajados ${down}, borrados ${del}`);
  }

  async function syncTable(cfg, t) {
    await syncGeneric(cfg, t, t, t, db[t], await cloudIndex(cfg, t));
  }

  async function syncConfig(cfg) {
    const doUsers = !fs.existsSync(NO_USER_FILE);
    const doChat = !fs.existsSync(NO_CHAT_FILE);
    if (!doUsers && !doChat) return;
    const allIdx = await cloudIndex(cfg, "cctv_config"); // 1 sola consulta ligera para usuarios + chat
    if (doUsers) {
      await syncGeneric(
        cfg, "cctv_config", "cctv_config:u", "usuarios",
        db.cctv_config.filter(r => r && String(r.id || "").startsWith("u:")),
        allIdx.filter(r => r && String(r.id || "").startsWith("u:"))
      );
    }
    if (doChat) {
      await syncGeneric(
        cfg, "cctv_config", "cctv_config:chat", "chats",
        db.cctv_config.filter(r => r && String(r.id || "").startsWith("chat:")),
        allIdx.filter(r => r && String(r.id || "").startsWith("chat:"))
      );
    }
  }

  async function syncAccesos(cfg) {
    if (fs.existsSync(NO_ACC_FILE)) return;
    try {
      const cIdx = await sb(cfg, "GET", "cctv_accesos?select=id&limit=200");
      const cIds = new Set((cIdx || []).map(r => r.id));
      const lMap = new Map((db.cctv_accesos || []).map(r => [r.id, r]));
      const push = [...lMap.values()].filter(r => r && r.id && !cIds.has(r.id));
      const pull = [...cIds].filter(id => id && !lMap.has(id));
      let up = 0, down = 0;

      if (pull.length) {
        const rows = await cloudRows(cfg, "cctv_accesos", pull);
        for (const r of rows) {
          if (!db.cctv_accesos.some(x => x.id === r.id)) {
            db.cctv_accesos.push(fromCloud(r));
            down++;
          }
        }
        if (down) {
          db.cctv_accesos = db.cctv_accesos
            .sort((a, b) => String(b.ts || b.fecha || "").localeCompare(String(a.ts || a.fecha || "")))
            .slice(0, 200);
          scheduleSave();
          broadcast({ eventType: "RELOAD", table: "cctv_accesos" });
        }
      }
      if (push.length) {
        await cloudPush(cfg, "cctv_accesos", push, null);
        up = push.length;
      }
      if (up || down) console.log(`[nube] accesos: subidos ${up}, bajados ${down}`);
    } catch (e) {
      warnOnce("accesos:" + (e.message || "").slice(0, 40), "accesos omitido (" + e.message.slice(0, 80) + ")");
    }
  }

  let status = { state: "iniciando" }, running = false, timer = null, kickT = null, fails = 0, cycleN = 0, wantAcc = false;

  async function cycle() {
    if (running) return;
    running = true;
    cycleN++;
    const doAcc = wantAcc || cycleN === 1 || (cycleN % ACC_EVERY_CYCLES === 0);
    wantAcc = false;
    try {
      if (fs.existsSync(OFF_FILE)) { status = { state: "apagado" }; return; }
      const cfg = readCfg();
      if (!cfg) { status = { state: "sin-config" }; warnOnce("cfg", "No encontre SB_URL/SB_KEY en index.html; la sincronizacion queda apagada."); return; }
      for (const t of TABLES) await syncTable(cfg, t);
      await syncConfig(cfg);
      if (doAcc) await syncAccesos(cfg);
      if (fails) console.log("[nube] conexion con Supabase recuperada");
      else if (status.state !== "ok") console.log("[nube] sincronizacion con Supabase activa (actividades, cortes, inventarios, usuarios, chats, accesos)");
      status = { state: "ok", last: new Date().toISOString() };
      fails = 0;
    } catch (e) {
      fails++;
      status = { state: "error", msg: e.message };
      if (/updated_at/.test(e.body || "")) warnOnce("sql", "Falta correr el SQL de updated_at en Supabase (incluyendo cctv_config).");
      else if (fails === 1 || fails % 10 === 0) console.log("[nube] sin conexion con Supabase (" + e.message.slice(0, 80) + "). Reintento solo.");
    } finally {
      running = false;
      clearTimeout(timer);
      timer = setTimeout(cycle, fails ? Math.min(5 * 60000, EVERY * (1 + fails)) : EVERY);
    }
  }

  setTimeout(cycle, Number(process.env.SYNC_FIRST_MS || 3000));
  return {
    kick(table) {
      if (table === "cctv_accesos") wantAcc = true;
      clearTimeout(kickT);
      kickT = setTimeout(cycle, Number(process.env.SYNC_KICK_MS || 5000));
    },
    status() { return status; }
  };
};
