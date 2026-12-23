/* Pie Night: live play outside Claude.
   Provides window.claude.use('db' | 'user' | 'room') with the same shapes the app expects,
   backed by a free public MQTT broker over secure WebSockets.
   Each document is one retained message on its own topic; a collection is a "+" wildcard.
   Nothing here is private: game data (names, picks, scores) passes through the public broker. */
(function () {
  'use strict';
  // updates: phones (and Home Screen apps) can keep an old copy of the page. Check for a newer build; the app offers a one-tap
  // update on its start screen and solo picker only (never over game controls, where a stray tap would reload mid-run).
  (function () {
    var seen = false;
    function check() {
      if (seen || !window.PN_VERSION || document.visibilityState !== 'visible') return;
      fetch('version.json?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { return r.ok ? r.json() : null }).then(function (d) {
        if (!d || !d.v || d.v === window.PN_VERSION || seen) return;
        seen = true; window.PN_UPDATE = String(d.v).slice(0, 40);
        try { window.dispatchEvent(new Event('pn-update')) } catch (e) {}
      }).catch(function () {});
    }
    document.addEventListener('visibilitychange', check);
    window.addEventListener('load', function () { setTimeout(check, 1500) });
    setInterval(check, 5 * 60 * 1000);
  })();
  // invite links (QR code / Copy invite link) point at this site's own address
  window.PN_SHARE_BASE = window.PN_SHARE_BASE || (location.origin + location.pathname);
  if (window.claude && typeof window.claude.use === 'function') return; // inside Claude: use the real thing

  var BROKERS = window.PN_BROKERS || [
    'wss://broker.emqx.io:8084/mqtt',
    'wss://broker.hivemq.com:8884/mqtt'
  ];
  var PREFIX = (window.PN_PREFIX || 'pienight-q7x2k9/v1') + '/';
  var SETTLE_MS = 1200;      // wait after subscribing for retained messages to arrive
  var WRITE_TIMEOUT = 8000;  // a write that isn't acknowledged by then is reported as "unavailable"
  var PER_BROKER_MS = 5000;  // connect attempt per broker (two brokers fit inside the app's 11 s wait)

  function lsGet(k) { try { return localStorage.getItem(k) } catch (e) { return null } }
  function lsSet(k, v) { try { localStorage.setItem(k, v) } catch (e) {} }
  var myId = lsGet('pn.webuid');
  if (!myId) { myId = 'w' + Math.random().toString(36).slice(2, 12); lsSet('pn.webuid', myId) }

  function E(code, message) { return { code: code, message: message || code } }
  var SEG = /^[A-Za-z0-9_\-.~:@+]+$/;
  function norm(p, wantDoc) {
    var s = String(p).split('/');
    for (var i = 0; i < s.length; i++) if (!SEG.test(s[i]) || s[i] === '.' || s[i] === '..') throw new TypeError('Bad path segment in ' + p);
    if ((s.length % 2 === 0) !== wantDoc) throw new TypeError((wantDoc ? 'A document' : 'A collection') + ' path needs an ' + (wantDoc ? 'even' : 'odd') + ' number of segments: ' + p);
    return s.join('/');
  }
  function parentOf(path) { var i = path.lastIndexOf('/'); return path.slice(0, i) }
  function idOf(path) { return path.slice(path.lastIndexOf('/') + 1) }

  /* ---------------- connection ---------------- */
  var client = null, connecting = null, status = 'idle';
  function tryBroker(url) {
    return new Promise(function (resolve) {
      var done = false, c;
      try {
        c = window.mqtt.connect(url, {
          clientId: 'pn_' + myId + '_' + Math.random().toString(36).slice(2, 7),
          clean: true, keepalive: 30, connectTimeout: PER_BROKER_MS, reconnectPeriod: 0, resubscribe: true
        });
      } catch (e) { resolve(null); return }
      var t = setTimeout(function () { finish(false) }, PER_BROKER_MS + 300);
      function finish(ok) {
        if (done) return; done = true; clearTimeout(t);
        if (ok) resolve(c); else { try { c.end(true) } catch (e) {} resolve(null) }
      }
      c.once('connect', function () { finish(true) });
      c.once('error', function () { finish(false) });
      c.once('close', function () { finish(false) });
    });
  }
  function connect() {
    if (connecting) return connecting;
    connecting = (async function () {
      if (!window.mqtt || typeof window.mqtt.connect !== 'function') return null;
      for (var i = 0; i < BROKERS.length; i++) {
        var c = await tryBroker(BROKERS[i]);
        if (c) {
          client = c; status = 'up';
          c.options.reconnectPeriod = 2000; // from now on, reconnect by itself
          c.on('message', onMessage);
          c.on('connect', function () { status = 'up' });
          c.on('offline', function () { status = 'down' });
          c.on('close', function () { status = 'down' });
          c.on('error', function () {});
          return c;
        }
      }
      return null;
    })();
    return connecting;
  }

  /* ---------------- local mirror of what the broker holds ---------------- */
  var docs = new Map();      // path -> raw JSON string, or null when deleted/absent
  var docL = new Map();      // path -> Set(listener)
  var colL = new Map();      // collection path -> Set(listener)
  var subs = new Map();      // topic filter -> {n, ready: Promise (resolves after settle), settled: bool}
  var pending = new Set();   // paths with a write not yet acknowledged

  function onMessage(topic, payload) {
    if (topic.indexOf(PREFIX) !== 0) return;
    var path = topic.slice(PREFIX.length);
    var raw = payload && payload.length ? payload.toString() : null;
    if (pending.has(path)) return; // our own newer write is in flight; its echo will follow
    apply(path, raw);
  }
  function apply(path, raw) {
    var had = docs.has(path) ? docs.get(path) : undefined;
    docs.set(path, raw);
    if (had === raw) return;
    var ls = docL.get(path); if (ls) ls.forEach(function (l) { l.push() });
    var cl = colL.get(parentOf(path)); if (cl) cl.forEach(function (l) { l.push() });
  }
  function subscribe(filter) {
    var s = subs.get(filter);
    if (s) { s.n++; return s.ready }
    s = { n: 1, settled: false };
    s.ready = new Promise(function (resolve) {
      client.subscribe(filter, { qos: 1 }, function () {
        setTimeout(function () { s.settled = true; resolve() }, SETTLE_MS);
      });
    });
    subs.set(filter, s);
    return s.ready;
  }
  function unsubscribe(filter) {
    var s = subs.get(filter); if (!s) return;
    if (--s.n <= 0) { subs.delete(filter); try { client.unsubscribe(filter) } catch (e) {} }
  }
  function covered(path) { // is this doc already mirrored by a settled subscription?
    var a = subs.get(PREFIX + path), b = subs.get(PREFIX + parentOf(path) + '/+');
    return (a && a.settled) || (b && b.settled);
  }

  function snap(path) {
    var raw = docs.has(path) ? docs.get(path) : null, val;
    if (raw != null) { try { val = JSON.parse(raw) } catch (e) { raw = null } }
    return {
      id: idOf(path), exists: raw != null,
      data: function () { return raw != null ? JSON.parse(raw) : undefined },
      metadata: { fromCache: false, hasPendingWrites: pending.has(path) }
    };
  }
  function colSnap(cpath, prev) {
    var out = [];
    docs.forEach(function (raw, p) { if (raw != null && parentOf(p) === cpath) out.push(p) });
    out.sort();
    var list = out.map(snap);
    var before = prev || new Map(), changes = [];
    list.forEach(function (d, i) { var o = before.get(d.id); if (!o) changes.push({ type: 'added', doc: d, oldIndex: -1, newIndex: i }); else if (o.raw !== docs.get(cpath + '/' + d.id)) changes.push({ type: 'modified', doc: d, oldIndex: o.i, newIndex: i }) });
    before.forEach(function (o, id) { if (out.indexOf(cpath + '/' + id) < 0) changes.push({ type: 'removed', doc: o.d, oldIndex: o.i, newIndex: -1 }) });
    var now = new Map(); list.forEach(function (d, i) { now.set(d.id, { i: i, d: d, raw: docs.get(cpath + '/' + d.id) }) });
    return { snap: { docs: list, size: list.length, empty: !list.length, docChanges: function () { return changes }, metadata: { fromCache: false, hasPendingWrites: false } }, state: now };
  }

  /* ---------------- refs ---------------- */
  function docRef(path) {
    path = norm(path, true);
    var topic = PREFIX + path;
    return {
      id: idOf(path), path: path,
      get: async function () {
        if (!client) throw E('unavailable', 'Not connected');
        if (covered(path) || pending.has(path)) return snap(path);
        await subscribe(topic); unsubscribe(topic);
        return snap(path);
      },
      set: function (data) { return write(path, data) },
      update: async function (patch) {
        var cur = await this.get();
        if (!cur.exists) throw E('invalid_argument', 'update() needs an existing document');
        return write(path, merge(cur.data(), patch));
      },
      delete: function () { return write(path, null) },
      onSnapshot: function (next, error) {
        if (!client) { setTimeout(function () { error && error(E('unavailable', 'Not connected')) }, 0); return function () {} }
        var on = true, last, ready = false;
        var l = { push: function () { if (!on || !ready) return; var s = snap(path), key = (s.exists ? docs.get(path) : '∅') + (s.metadata.hasPendingWrites ? '*' : ''); if (key === last) return; last = key; try { next(s) } catch (e) { setTimeout(function () { throw e }) } } };
        if (!docL.has(path)) docL.set(path, new Set());
        docL.get(path).add(l);
        subscribe(topic).then(function () { ready = true; l.push() });
        return function () { if (!on) return; on = false; var s = docL.get(path); if (s) s.delete(l); unsubscribe(topic) };
      },
      collection: function (sub) { return colRef(path + '/' + sub) }
    };
  }
  function colRef(cpath) {
    cpath = norm(cpath, false);
    var filter = PREFIX + cpath + '/+';
    var q = {
      path: cpath,
      doc: function (id) { return docRef(cpath + '/' + (id || Math.random().toString(36).slice(2, 14))) },
      add: async function (data) { var r = q.doc(); await r.set(data); return r },
      where: function () { return q }, orderBy: function () { return q }, limit: function () { return q },
      get: async function () {
        if (!client) throw E('unavailable', 'Not connected');
        var s = subs.get(filter);
        if (!(s && s.settled)) { await subscribe(filter); unsubscribe(filter) }
        return colSnap(cpath).snap;
      },
      onSnapshot: function (next, error) {
        if (!client) { setTimeout(function () { error && error(E('unavailable', 'Not connected')) }, 0); return function () {} }
        var on = true, ready = false, state = null, t = 0;
        var l = { push: function () { if (!on || !ready || t) return; t = setTimeout(function () { t = 0; if (!on) return; var r = colSnap(cpath, state); state = r.state; try { next(r.snap) } catch (e) { setTimeout(function () { throw e }) } }, 40) } };
        if (!colL.has(cpath)) colL.set(cpath, new Set());
        colL.get(cpath).add(l);
        subscribe(filter).then(function () { ready = true; l.push() });
        return function () { if (!on) return; on = false; var s = colL.get(cpath); if (s) s.delete(l); unsubscribe(filter) };
      }
    };
    return q;
  }
  function merge(a, b) {
    var o = Object.assign({}, a);
    Object.keys(b || {}).forEach(function (k) {
      var v = b[k];
      o[k] = (v && typeof v === 'object' && !Array.isArray(v) && o[k] && typeof o[k] === 'object' && !Array.isArray(o[k])) ? merge(o[k], v) : v;
    });
    return o;
  }
  var chains = new Map(); // one write at a time per document, in order
  function write(path, data) {
    if (data !== null && (typeof data !== 'object' || Array.isArray(data))) return Promise.reject(E('invalid_argument', 'Documents must be plain objects'));
    var raw = data === null ? '' : JSON.stringify(data);
    if (raw.length > 200000) return Promise.reject(E('invalid_argument', 'Document too large'));
    if (!client) return Promise.reject(E('unavailable', 'Not connected'));
    pending.add(path); apply(path, data === null ? null : raw); // show it locally at once
    var prev = chains.get(path) || Promise.resolve();
    var p = prev.catch(function () {}).then(function () {
      return new Promise(function (resolve, reject) {
        var done = false;
        var t = setTimeout(function () { if (!done) { done = true; reject(E('unavailable', 'The game server did not answer')) } }, WRITE_TIMEOUT);
        client.publish(PREFIX + path, raw, { qos: 1, retain: true }, function (err) {
          if (done) return; done = true; clearTimeout(t);
          if (err) reject(E('unavailable', String(err && err.message || err))); else resolve();
        });
      });
    });
    chains.set(path, p);
    p.then(settle, settle);
    function settle() { if (chains.get(path) === p) { chains.delete(path); pending.delete(path); apply(path, docs.get(path)) } }
    return p;
  }

  /* ---------------- namespaces ---------------- */
  var dbNS = Object.freeze({ doc: docRef, collection: colRef });
  var userNS = Object.freeze({
    id: async function () { return myId },
    me: async function () { return { id: myId, name: '', avatarUrl: '', color: '#888', email: null, isOwner: false, canEdit: false } },
    isOwner: async function () { return false },
    canEdit: async function () { return false },
    can: async function (n) { return n === 'data.write' ? true : false },
    profiles: async function (ids) { var o = {}; [].concat(ids).forEach(function (i) { o[i] = { id: i, name: '', avatarUrl: '', color: '#888', email: null, isMe: i === myId, guest: false, roles: null } }); return o }
  });

  window.claude = Object.freeze({
    use: async function (name) {
      if (name === 'user') return userNS;
      if (name === 'db') { var c = await connect(); return c ? dbNS : null }
      return null; // room: not needed, the db is live already
    }
  });
  window.__pnLive = { status: function () { return status }, raw: function () { var o = {}; docs.forEach(function (v, k) { if (v != null) o[k] = JSON.parse(v) }); return o } };

  /* ---------------- crew boards ----------------
     Each crew member owns one retained message: PREFIX + 'crew/<CODE>/m/<memberId>' (an empty retained message clears it).
     Records are published to EVERY broker that answers and read from all of them; per member, the copy with the newest `t` wins,
     so a broker that loses its retained data is healed by the next republish. Separate connections from live play. */
  var CREW_RE = /^[A-Z2-9]{8}$/, MID_RE = /^[A-Za-z0-9_-]{1,40}$/;
  var cc = {};        // broker url -> {c, up, p, recs: {code: {id: raw}}}
  var cw = {};        // code -> {cbs: Set, subd: {url: 1}, ready: bool, t: timer}
  var mine = {};      // code -> {id: raw}: our own latest writes, shown at once
  /* clears (leaving a crew) are kept per broker until THAT broker acknowledges, across launches: a broker that was unreachable at
     Leave time gets the empty retained message when it's next reached, so it never keeps a ghost record */
  var CLR_KEY = 'pn.crewClear';
  function clrGet() { try { var o = JSON.parse(lsGet(CLR_KEY) || '{}'); return o && typeof o === 'object' && !Array.isArray(o) ? o : {} } catch (x) { return {} } }
  function clrSet(o) { if (Object.keys(o).length) lsSet(CLR_KEY, JSON.stringify(o)); else { try { localStorage.removeItem(CLR_KEY) } catch (x) {} } }
  function clrDone(path, url) { var o = clrGet(), l = o[path]; if (!Array.isArray(l)) return; o[path] = l.filter(function (u) { return u !== url }); if (!o[path].length) delete o[path]; clrSet(o) }
  function clrFlush(url, c) {
    var o = clrGet();
    Object.keys(o).forEach(function (path) {
      if (!Array.isArray(o[path]) || o[path].indexOf(url) < 0) return;
      try { c.publish(PREFIX + path, '', { qos: 1, retain: true }, function (err) { if (!err) clrDone(path, url) }) } catch (x) {}
    });
  }
  function cconn(url) {
    var e = cc[url];
    if (e && e.p) return e.p;
    e = cc[url] = { c: null, up: false, recs: {}, p: null };
    e.p = new Promise(function (resolve) {
      if (!window.mqtt || typeof window.mqtt.connect !== 'function') { delete cc[url]; resolve(null); return }
      var c, done = false;
      try {
        c = window.mqtt.connect(url, { clientId: 'pnc_' + myId + '_' + Math.random().toString(36).slice(2, 7), clean: true, keepalive: 30, connectTimeout: PER_BROKER_MS, reconnectPeriod: 0 });
      } catch (x) { delete cc[url]; resolve(null); return }
      var t = setTimeout(function () { fin(false) }, PER_BROKER_MS + 300);
      function fin(ok) {
        if (done) return; done = true; clearTimeout(t);
        if (!ok) { try { c.end(true) } catch (x) {} if (cc[url] === e) delete cc[url]; resolve(null); return }
        e.c = c; e.up = true; c.options.reconnectPeriod = 3000;
        c.on('message', function (topic, payload) { cmsg(e, topic, payload) });
        c.on('connect', function () { e.up = true; clrFlush(url, c); Object.keys(cw).forEach(function (code) { cnotify(code) }) });
        clrFlush(url, c);
        c.on('offline', function () { e.up = false; Object.keys(cw).forEach(function (code) { cnotify(code) }) });
        c.on('close', function () { e.up = false });
        c.on('error', function () {});
        resolve(c);
      }
      c.once('connect', function () { fin(true) });
      c.once('error', function () { fin(false) });
      c.once('close', function () { fin(false) });
    });
    return e.p;
  }
  function cmsg(e, topic, payload) {
    if (topic.indexOf(PREFIX + 'crew/') !== 0) return;
    var s = topic.slice(PREFIX.length).split('/'); // crew, CODE, m, ID
    if (s.length !== 4 || s[2] !== 'm' || !CREW_RE.test(s[1]) || !MID_RE.test(s[3])) return;
    if (payload && payload.length > 8192) return; // far over a real record: never even decoded
    var raw = payload && payload.length ? payload.toString() : null, r = e.recs[s[1]] || (e.recs[s[1]] = {});
    if (raw == null) delete r[s[3]]; else r[s[3]] = raw;
    cnotify(s[1]);
  }
  function tOf(raw) { try { var o = JSON.parse(raw); return o && typeof o.t === 'number' ? o.t : -1 } catch (x) { return -1 } }
  function cmerge(code) {
    var out = {}, best = {};
    function add(id, raw) { var t = tOf(raw); if (!(id in best) || t > best[id]) { best[id] = t; out[id] = raw } }
    Object.keys(cc).forEach(function (u) { var r = cc[u].recs[code]; if (r) Object.keys(r).forEach(function (id) { add(id, r[id]) }) });
    var m = mine[code]; if (m) Object.keys(m).forEach(function (id) { if (m[id] == null) delete out[id]; else add(id, m[id]) });
    return out;
  }
  function cup() { var n = 0; Object.keys(cc).forEach(function (u) { if (cc[u].up) n++ }); return n }
  function cnotify(code) {
    var w = cw[code]; if (!w || !w.ready || w.t) return;
    w.t = setTimeout(function () { w.t = 0; var info = { recs: cmerge(code), up: cup(), ready: true }; w.cbs.forEach(function (cb) { try { cb(info) } catch (x) { setTimeout(function () { throw x }) } }) }, 40);
  }
  function cwatch(code, cb) {
    if (!CREW_RE.test(code)) { setTimeout(function () { cb({ recs: {}, up: 0, ready: true, err: 'invalid_argument' }) }, 0); return function () {} }
    var w = cw[code] || (cw[code] = { cbs: new Set(), subd: {}, ready: false, t: 0 }), topic = PREFIX + 'crew/' + code + '/m/+';
    w.cbs.add(cb);
    Promise.all(BROKERS.map(function (u) {
      return cconn(u).then(function (c) {
        if (!c) return false;
        if (w.subd[u]) return true;
        w.subd[u] = 1;
        return new Promise(function (r) { c.subscribe(topic, { qos: 1 }, function (err) { setTimeout(function () { r(!err) }, SETTLE_MS) }) });
      });
    })).then(function () { if (cw[code] !== w) return; w.ready = true; cnotify(code) });
    if (w.ready) cnotify(code);
    return function () {
      w.cbs.delete(cb);
      if (w.cbs.size) return;
      clearTimeout(w.t); delete cw[code];
      Object.keys(cc).forEach(function (u) { if (w.subd[u] && cc[u].c) { try { cc[u].c.unsubscribe(topic) } catch (x) {} } delete cc[u].recs[code] });
    };
  }
  function cput(code, id, obj) {
    if (!CREW_RE.test(code) || !MID_RE.test(id)) return Promise.reject(E('invalid_argument', 'Bad crew path'));
    var raw = obj == null ? '' : JSON.stringify(obj);
    if (raw.length > 4096) return Promise.reject(E('invalid_argument', 'Record too large'));
    (mine[code] || (mine[code] = {}))[id] = obj == null ? null : raw; cnotify(code);
    var path = 'crew/' + code + '/m/' + id, pend = clrGet();
    if (obj == null) pend[path] = BROKERS.slice(); else delete pend[path]; /* a newer record (rejoining) supersedes a pending clear */
    clrSet(pend);
    return new Promise(function (resolve, reject) {
      var left = BROKERS.length, okN = 0; // resolves at the first broker that acknowledges; the others still get it
      function one(ok) { if (ok && ++okN === 1) resolve(1); if (--left === 0 && !okN) reject(E('unavailable', 'No crew server answered')) }
      BROKERS.forEach(function (u) {
        cconn(u).then(function (c) {
          if (!c) return one(false);
          var fired = false, t = setTimeout(function () { if (fired) return; fired = true; one(false) }, WRITE_TIMEOUT);
          try {
            c.publish(PREFIX + 'crew/' + code + '/m/' + id, raw, { qos: 1, retain: true }, function (err) { if (!err && obj == null) clrDone(path, u); if (fired) return; fired = true; clearTimeout(t); one(!err) });
          } catch (x) { if (!fired) { fired = true; clearTimeout(t); one(false) } }
        });
      });
    });
  }
  /* next launch: reach the brokers that still owe a clear */
  setTimeout(function () { var o = clrGet(), urls = {}; Object.keys(o).forEach(function (p) { (o[p] || []).forEach(function (u) { if (BROKERS.indexOf(u) >= 0) urls[u] = 1 }) }); Object.keys(urls).forEach(function (u) { cconn(u) }) }, 1500);
  window.__pnCrew = Object.freeze({ kind: 'mqtt', watch: cwatch, put: cput, status: function () { return { up: cup(), brokers: BROKERS.length } } });
})();
