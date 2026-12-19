/* Live team sync for the auction war room, off claude.ai.
   Same interface the page already uses (doc(k).set, collection(c).onSnapshot), backed by an
   MQTT broker with retained messages: every record is kept on the broker under its own topic,
   so a new viewer gets the whole board on connect and every change after that, live.
   Each device also keeps its own copy in localStorage and re-sends anything the broker is missing. */
(function () {
  var BROKER = 'wss://broker.hivemq.com:8884/mqtt';
  var DEFAULT_ROOM = 'k7q2xw9m4tpz';
  var COLS = ['board', 'teams', 'sales'];

  function roomName() {
    try {
      var q = new URLSearchParams(location.search).get('room');
      if (q && /^[A-Za-z0-9_-]{3,40}$/.test(q)) return q;
    } catch (e) { }
    return DEFAULT_ROOM;
  }

  function loadLib() {
    if (window.mqtt) return Promise.resolve();
    return new Promise(function (ok, bad) {
      var s = document.createElement('script');
      s.src = 'mqtt.min.js'; s.onload = ok; s.onerror = bad;
      document.head.appendChild(s);
    });
  }

  window.LiveDB = {
    room: roomName(),
    defaultRoom: DEFAULT_ROOM,
    open: function () {
      var base = 'derajyojith-awr/' + this.room + '/';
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
          if (!payload || !payload.length) { delete cache[col][id]; }
          else {
            var d; try { d = JSON.parse(payload.toString()); } catch (e) { return; }
            if (!d || typeof d !== 'object' || typeof d.mt !== 'number') return;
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
                return new Promise(function (ok, bad) {
                  var done = false;
                  var t = setTimeout(function () { if (!done) { done = true; bad({ code: 'unavailable' }); } }, 9000);
                  client.publish(base + k, JSON.stringify(body), { qos: 1, retain: true }, function (err) {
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
