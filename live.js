/* Live team sync for the auction war room, off claude.ai.
   Same interface the page already uses (doc(k).set, collection(c).onSnapshot), backed by an
   MQTT broker with retained messages: every record is kept on the broker under its own topic,
   so a new viewer gets the whole board on connect and every change after that, live.
   Each device also keeps its own copy in localStorage and re-sends anything the broker is missing.
   The board's address comes from the team password, so it appears nowhere in this file: without the
   password there is nothing to subscribe to. Each device asks once and remembers the address. */
(function () {
  var VERSION = 3;                           // the page must declare the same version, or it stays offline
  var BROKER = 'wss://broker.hivemq.com:8884/mqtt';
  var COLS = ['board', 'teams', 'sales'];
  var VERIFY = '03baedfc12432101bfe84852c5d68471aae71bb96a1541bd26591d77c6d99408';   // PBKDF2 of the password under a separate salt: checks it, reveals nothing
  var STORE = 'awr-board-key';

  function practice() {
    try {
      var q = new URLSearchParams(location.search).get('room');
      if (q && /^[A-Za-z0-9_-]{3,40}$/.test(q)) return q;
    } catch (e) { }
    return null;
  }
  function savedKey() { try { var k = localStorage.getItem(STORE) || ''; return /^[0-9a-f]{24}$/.test(k) ? k : null; } catch (e) { return null; } }
  function derive(pw, salt) {
    var enc = new TextEncoder();
    return crypto.subtle.importKey('raw', enc.encode(pw), 'PBKDF2', false, ['deriveBits']).then(function (k) {
      return crypto.subtle.deriveBits({ name: 'PBKDF2', salt: enc.encode(salt), iterations: 150000, hash: 'SHA-256' }, k, 256);
    }).then(function (b) { return Array.prototype.map.call(new Uint8Array(b), function (x) { return ('0' + x.toString(16)).slice(-2); }).join(''); });
  }
  var main = savedKey(), extra = practice();

  // Locked: block the page's shortcuts and cover it with a password screen.
  function gate() {
    window.addEventListener('keydown', function (e) { if (!e.target || e.target.id !== 'awrPw') e.stopImmediatePropagation(); }, true);
    var o = document.createElement('div');
    o.id = 'awrGate';
    o.setAttribute('style', 'position:fixed;inset:0;z-index:2147483647;background:#0f3d2e;color:#f5f9f6;display:flex;align-items:center;justify-content:center;padding:24px;font:16px/1.4 system-ui,-apple-system,sans-serif');
    o.innerHTML = '<form style="width:min(360px,100%);display:grid;gap:12px">'
      + '<div style="font:700 30px/1.1 \'Barlow Condensed\',\'Arial Narrow\',sans-serif;letter-spacing:.01em">Auction war room</div>'
      + '<label for="awrPw" style="opacity:.85">Team password</label>'
      + '<input id="awrPw" type="password" autocomplete="current-password" autocapitalize="none" spellcheck="false" required style="font:inherit;font-size:18px;padding:12px 14px;border-radius:10px;border:0;color:#0f3d2e">'
      + '<button style="font:inherit;font-weight:600;padding:12px;border-radius:10px;border:0;background:#f5f9f6;color:#0f3d2e;cursor:pointer">Open</button>'
      + '<p id="awrMsg" role="alert" style="min-height:1.4em;margin:0;color:#ffd7cf"></p></form>';
    document.body.appendChild(o);
    var f = o.querySelector('form'), inp = o.querySelector('#awrPw'), msg = o.querySelector('#awrMsg'), btn = o.querySelector('button');
    inp.focus();
    f.addEventListener('submit', function (e) {
      e.preventDefault();
      var pw = inp.value.trim().toLowerCase(); if (!pw) return;
      btn.disabled = true; msg.textContent = 'Checking…';
      derive(pw, 'derajyojith-awr-verify').then(function (v) {
        if (v !== VERIFY) { msg.textContent = 'That is not the team password.'; btn.disabled = false; inp.select(); return; }
        return derive(pw, 'derajyojith-awr-room').then(function (r) { localStorage.setItem(STORE, r.slice(0, 24)); location.reload(); });
      }).catch(function () { msg.textContent = 'This browser cannot check the password. Try Chrome or Safari.'; btn.disabled = false; });
    });
  }
  if (!main) { if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', gate); else gate(); }

  function loadLib() {
    if (window.mqtt) return Promise.resolve();
    return new Promise(function (ok, bad) {
      var s = document.createElement('script');
      s.src = 'mqtt.min.js'; s.onload = ok; s.onerror = bad;
      document.head.appendChild(s);
    });
  }

  window.LiveDB = {
    version: VERSION,
    locked: !main,
    // the main board keeps this device's main copy; practice boards and the locked screen get their own
    room: main ? (extra ? main + '-' + extra : main) : 'locked',
    defaultRoom: main || '',
    forget: function () { try { localStorage.removeItem(STORE); } catch (e) { } location.reload(); },
    open: function () {
      if (this.locked) return Promise.reject({ code: 'locked' });
      if (this.page !== VERSION) return Promise.reject({ code: 'reload' });   // an older copy of the page: stay offline
      var base = 'derajyojith-awr/' + this.room + '/';
      // The page numbers players by its own list; the shared board keeps one fixed numbering (this.ids maps
      // page number -> board number), so pages built from different player lists still read the same records.
      var ids = Array.isArray(this.ids) ? this.ids : null, inv = {};
      if (ids) ids.forEach(function (w, n) { inv[w] = n; });
      var toWire = function (n) { return ids ? ids[n] : n; }, toPage = function (w) { return ids ? inv[w] : w; };
      function conv(col, id, d, f) {
        var nid = id;
        if (col === 'sales') { var n = f(+String(id).slice(1)); if (n === undefined || n === null || isNaN(n)) return null; nid = 'p' + n; }
        if (d && typeof d === 'object') {
          d = Object.assign({}, d);
          if (col === 'sales' && typeof d.i === 'number') { var m = f(d.i); if (m === undefined || m === null) return null; d.i = m; }
          var list = function (a) { return Array.isArray(a) ? a.map(f).filter(function (x) { return x !== undefined && x !== null; }) : a; };
          if (col === 'teams') d.ret = list(d.ret);
          if (col === 'board') d.nomd = list(d.nomd);
        }
        return { id: nid, d: d };
      }
      return loadLib().then(function () {
        var cache = {}, subs = {}, timers = {}, ready = false, settle = null;
        COLS.forEach(function (c) { cache[c] = {}; subs[c] = []; });

        var client = window.mqtt.connect(BROKER, {
          clientId: 'awr_' + Math.random().toString(36).slice(2, 12),
          clean: true, keepalive: 30, reconnectPeriod: 3000, connectTimeout: 10000
        });

        function emit(col) {
          var docs = Object.keys(cache[col]).map(function (id) { var d = cache[col][id]; return { id: id, data: function () { return d; } }; });
          var snap = { docs: docs, metadata: { fromCache: !ready } };
          subs[col].forEach(function (s) { try { s.next(snap); } catch (e) { console.error(e); } });
        }
        function emitSoon(col) { clearTimeout(timers[col]); timers[col] = setTimeout(function () { emit(col); }, 120); }
        function emitAll() { COLS.forEach(emit); }
        function fail() { COLS.forEach(function (c) { subs[c].forEach(function (s) { try { s.error && s.error(); } catch (e) { } }); }); }

        client.on('connect', function () {
          ready = false;
          client.subscribe(base + '#', { qos: 1 }, function (err) {
            if (err) { fail(); return; }
            // Retained records arrive in a burst right after subscribing; wait for it to settle,
            // then hand the page one complete picture per collection.
            clearTimeout(settle);
            settle = setTimeout(function () { ready = true; emitAll(); }, 1500);
          });
        });
        client.on('offline', fail);
        client.on('error', function () { if (!client.connected) fail(); });

        client.on('message', function (topic, payload) {
          if (topic.indexOf(base) !== 0) return;
          var rest = topic.slice(base.length).split('/'), col = rest[0], id = rest[1];
          if (!cache[col] || !id || rest.length !== 2) return;
          if (!payload || !payload.length) { var gone = conv(col, id, null, toPage); if (!gone) return; delete cache[col][gone.id]; }
          else {
            var d; try { d = JSON.parse(payload.toString()); } catch (e) { return; }
            if (!d || typeof d !== 'object' || typeof d.mt !== 'number') return;
            var cv = conv(col, id, d, toPage); if (!cv) return;   // a player not in this page's list
            id = cv.id; d = cv.d;
            var old = cache[col][id];
            if (old && old.mt > d.mt) return;
            cache[col][id] = d;
          }
          if (ready) emitSoon(col);
          else { clearTimeout(settle); settle = setTimeout(function () { ready = true; emitAll(); }, 700); }
        });

        return {
          room: window.LiveDB.room,
          doc: function (k) {
            return {
              set: function (body) {
                var parts = k.split('/');
                if (cache[parts[0]]) cache[parts[0]][parts[1]] = body;
                var w = conv(parts[0], parts[1], body, toWire);
                if (!w) return Promise.reject({ code: 'invalid_argument' });
                return new Promise(function (ok, bad) {
                  var done = false;
                  var t = setTimeout(function () { if (!done) { done = true; bad({ code: 'unavailable' }); } }, 9000);
                  client.publish(base + parts[0] + '/' + w.id, JSON.stringify(w.d), { qos: 1, retain: true }, function (err) {
                    if (done) return; done = true; clearTimeout(t);
                    err ? bad({ code: 'unavailable' }) : ok();
                  });
                });
              }
            };
          },
          collection: function (c) {
            return {
              onSnapshot: function (next, error) {
                if (!subs[c]) return function () { };
                var s = { next: next, error: error }; subs[c].push(s);
                if (ready) setTimeout(function () { emit(c); }, 0);
                return function () { subs[c] = subs[c].filter(function (x) { return x !== s; }); };
              }
            };
          }
        };
      });
    }
  };
})();
