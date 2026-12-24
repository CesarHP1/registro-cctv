/* supabase-local.js
   Imita lo que tu app usa del cliente de Supabase (from/select/order/limit/upsert/delete/eq/neq/like/channel)
   pero habla con tu server.js: /api/db/<tabla>, /api/db/<tabla>/upsert, /api/db/<tabla>/delete y /api/events. */
(function () {
  var CID = Math.random().toString(36).slice(2);
  var cache = {};   // tabla -> { id: json de la fila }, para avisar solo lo que cambió
  var subs = [];    // { table, cb }
  var stat = [];    // callbacks de estado de subscribe()
  var es = null, wasDown = false;

  function api(path, body) {
    var opt = body
      ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(Object.assign({ clientId: CID }, body)) }
      : { cache: "no-store" };
    return fetch("/api/db/" + path, opt).then(function (r) {
      if (!r.ok) throw new Error("HTTP " + r.status);
      return r.json();
    });
  }
  function snap(rows) {
    var m = {};
    rows.forEach(function (r) { m[r.id] = JSON.stringify(r); });
    return m;
  }
  function likeRe(pat) {
    var esc = String(pat == null ? "" : pat).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    return new RegExp("^" + esc.replace(/%/g, ".*").replace(/_/g, ".") + "$");
  }

  /* ---- consultas ---- */
  function Q(t) { this.t = t; this.op = "select"; this.ord = null; this.n = 0; this.fs = []; this.rows = []; }
  Q.prototype.select = function () { this.op = "select"; return this; };
  Q.prototype.order = function (c, o) { this.ord = { c: c, asc: !o || o.ascending !== false }; return this; };
  Q.prototype.limit = function (n) { this.n = n; return this; };
  Q.prototype.upsert = function (r) { this.op = "upsert"; this.rows = Array.isArray(r) ? r : [r]; return this; };
  Q.prototype.delete = function () { this.op = "delete"; return this; };
  Q.prototype.eq = function (c, v) { this.fs.push({ k: "eq", c: c, v: v }); return this; };
  Q.prototype.neq = function (c, v) { this.fs.push({ k: "neq", c: c, v: v }); return this; };
  Q.prototype.like = function (c, v) { this.fs.push({ k: "like", c: c, v: v }); return this; };
  Q.prototype.then = function (ok, bad) { return this.run().then(ok, bad); };
  Q.prototype.run = function () {
    var q = this, t = q.t, p;
    var f0 = q.fs[0] || null;
    if (q.op === "upsert") {
      p = q.rows.length ? api(t + "/upsert", { rows: q.rows }) : Promise.resolve(null);
    } else if (q.op === "delete") {
      p = (f0 && f0.k === "eq") ? api(t + "/delete", { id: f0.v }) : api(t + "/delete", { clearAll: true });
    } else {
      p = api(t).then(function (rows) {
        cache[t] = snap(rows); // guardar snapshot completo ANTES de filtrar
        var out = rows;
        q.fs.forEach(function (f) {
          if (f.k === "eq") out = out.filter(function (r) { return r[f.c] === f.v; });
          else if (f.k === "neq") out = out.filter(function (r) { return r[f.c] !== f.v; });
          else if (f.k === "like") {
            var re = likeRe(f.v);
            out = out.filter(function (r) { return re.test(String(r[f.c] == null ? "" : r[f.c])); });
          }
        });
        if (q.ord) {
          out = out.slice().sort(function (a, b) {
            var x = String(a[q.ord.c] == null ? "" : a[q.ord.c]), y = String(b[q.ord.c] == null ? "" : b[q.ord.c]);
            return q.ord.asc ? x.localeCompare(y) : y.localeCompare(x);
          });
        }
        return q.n ? out.slice(0, q.n) : out;
      });
    }
    return p.then(
      function (d) { return { data: d === undefined ? null : d, error: null }; },
      function (e) { return { data: null, error: { message: String((e && e.message) || e), code: "network" } }; }
    );
  };

  /* ---- tiempo real ---- */
  function emit(t, ev) {
    subs.forEach(function (s) { if (!s.table || s.table === t) { try { s.cb(ev); } catch (e) {} } });
  }
  function resync(t) {
    api(t).then(function (rows) {
      var before = cache[t] || {}, now = snap(rows);
      Object.keys(before).forEach(function (id) { if (!(id in now)) emit(t, { eventType: "DELETE", old: { id: id } }); });
      rows.forEach(function (r) { if (before[r.id] !== now[r.id]) emit(t, { eventType: "UPDATE", new: r }); });
      cache[t] = now;
    }).catch(function () {});
  }
  function resyncAll() {
    var seen = {};
    subs.forEach(function (s) { if (s.table && !seen[s.table]) { seen[s.table] = 1; resync(s.table); } });
  }
  function onEvent(ev) {
    var t = ev.table;
    if (ev.eventType === "RELOAD" || ev.eventType === "CLEAR") { resync(t); return; }
    cache[t] = cache[t] || {};
    if (ev.eventType === "DELETE") { if (ev.old) delete cache[t][ev.old.id]; }
    else if (ev.new) cache[t][ev.new.id] = JSON.stringify(ev.new);
    emit(t, { eventType: ev.eventType, new: ev.new, old: ev.old });
  }
  function connect() {
    if (es) return;
    es = new EventSource("/api/events");
    es.onopen = function () {
      stat.forEach(function (f) { try { f("SUBSCRIBED"); } catch (e) {} });
      if (wasDown) { wasDown = false; resyncAll(); }
    };
    es.onerror = function () { wasDown = true; };
    es.onmessage = function (m) {
      var ev; try { ev = JSON.parse(m.data); } catch (e) { return; }
      if (ev.clientId === CID) return;
      onEvent(ev);
    };
  }

  function Channel() { this.h = []; }
  Channel.prototype.on = function (type, filter, cb) { this.h.push({ table: filter && filter.table, cb: cb }); return this; };
  Channel.prototype.subscribe = function (st) {
    this.h.forEach(function (h) { subs.push(h); });
    if (st) {
      stat.push(st);
      if (es && es.readyState === 1) setTimeout(function () { st("SUBSCRIBED"); }, 0);
    }
    connect();
    return this;
  };

  var client = {
    from: function (t) { return new Q(t); },
    channel: function () { return new Channel(); },
    removeChannel: function () {}
  };
  window.supabase = { createClient: function () { return client; } };
  window.__LOCAL_SERVER__ = true;
})();
