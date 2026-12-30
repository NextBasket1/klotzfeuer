/* Eigene Online-Lobby über PeerJS (WebRTC). Gleiche Schnittstelle, die das Spiel erwartet:
   KF_ROOM.join(code) -> {peers, presence, onPeers, leave}
   Ein Gerät ist die Zentrale (feste Kennung aus dem Code) und reicht alles weiter.
   Fällt sie aus, übernimmt ein anderes Gerät. */
window.KF_ROOM = {
  join(code) {
    const HUB = 'klotzfeuer-v1-' + code;
    const me = Math.random().toString(36).slice(2, 12) + Math.random().toString(36).slice(2, 6);
    const mine = {}, all = new Map([[me, { v: {}, t: Infinity }]]), subs = [];
    let conns = new Set(), peer = null, up = null, role = '', heard = 0, dead = false, run = 0, queued = false, dirty = false, done, fail;
    const ready = new Promise((a, b) => { done = a; fail = b; });
    const limit = setTimeout(() => { if (!role) { fail(new Error('timeout')); room.leave(); } }, 25000);

    const tell = () => { if (queued) return; queued = true; setTimeout(() => { queued = false; if (!dead) subs.forEach(f => f()); }, 0); };
    const put = (c, m) => { try { if (c && c.open) c.send(m); } catch (e) {} };
    const cast = (m, not) => conns.forEach(c => c !== not && put(c, m));
    const sendMine = () => { const m = { t: 'p', id: me, v: all.get(me).v }; role === 'hub' ? cast(m) : put(up, m); };
    const drop = id => { if (id && id !== me && all.delete(id)) tell(); };
    const good = m => m && typeof m === 'object' && typeof m.id === 'string' && m.id.length < 24 && m.id !== me;
    const store = m => {
      if (!m.v || typeof m.v !== 'object' || JSON.stringify(m.v).length > 8000) return false;
      all.set(m.id, { v: m.v, t: Date.now() }); tell(); return true;
    };
    const stop = () => { run++; const p = peer; peer = up = null; role = ''; conns = new Set(); try { p && p.destroy(); } catch (e) {} };
    const retry = my => { if (my !== run || dead) return; stop(); const r = run; setTimeout(() => { if (r === run && !dead && !document.hidden) start(); }, 300 + Math.random() * 900); };
    const online = r => { role = r; heard = Date.now(); clearTimeout(limit); done(room); sendMine(); tell(); };

    function start() {                       // erst versuchen, Zentrale zu werden
      const my = ++run, p = peer = new Peer(HUB);
      p.on('open', () => my === run && online('hub'));
      p.on('connection', c => {
        if (my !== run || conns.size >= 9) return c.close();
        c.on('open', () => { conns.add(c); all.forEach((x, id) => put(c, { t: 'p', id, v: x.v })); });
        c.on('data', m => {
          if (my !== run || !good(m)) return;
          if (!c.pid) c.pid = m.id;
          if (c.pid !== m.id) return;        // jedes Gerät darf nur für sich sprechen
          if (m.t === 'x') { drop(m.id); cast(m, c); } else if (m.t === 'p' && store(m)) cast(m, c);
        });
        c.on('close', () => { conns.delete(c); if (my === run && c.pid) { drop(c.pid); cast({ t: 'x', id: c.pid }); } });
      });
      p.on('disconnected', () => { if (my === run && role) setTimeout(() => { try { my === run && p.reconnect(); } catch (e) {} }, 1500); });
      p.on('error', e => {
        if (my !== run) return;
        if (e.type === 'unavailable-id') { stop(); client(); } else if (!role) retry(my);
      });
    }
    function client() {                      // Zentrale gibt es schon: verbinden
      const my = ++run, p = peer = new Peer();
      p.on('open', () => {
        if (my !== run) return;
        const c = up = p.connect(HUB, { reliable: true, serialization: 'json' });
        c.on('open', () => my === run && online('client'));
        c.on('data', m => {
          if (my !== run) return; heard = Date.now();
          if (m && m.t === 'bye') return retry(my);
          if (!good(m)) return;
          if (m.t === 'x') drop(m.id); else if (m.t === 'p') store(m);
        });
        c.on('close', () => retry(my));
        setTimeout(() => { if (my === run && !role) retry(my); }, 9000);
      });
      p.on('error', () => { if (my === run && !(up && up.open)) retry(my); });
    }

    const beat = setInterval(() => {
      const now = Date.now();
      all.forEach((x, id) => { if (now - x.t > 9000) drop(id); });
      if (role) sendMine();
      if (role === 'hub') cast({ t: 'h' });
      if (role === 'client' && now - heard > 5000) retry(run);
    }, 1000);
    const flow = setInterval(() => { if (dirty && role) { dirty = false; sendMine(); } }, 45);
    const bye = () => { if (role === 'hub') cast({ t: 'bye' }); else put(up, { t: 'x', id: me }); };
    // Handys frieren Seiten im Hintergrund ein: Platz freigeben, danach wieder verbinden
    const vis = () => { if (dead) return; if (document.hidden) { bye(); const r = run; setTimeout(() => { if (r === run && document.hidden) stop(); }, 120); } else if (!role) { stop(); start(); } };
    document.addEventListener('visibilitychange', vis); addEventListener('pagehide', bye);

    const room = {
      peers: () => [...all].map(([id, x]) => ({ peer: id, kind: 'viewer', sameTab: id === me, presence: x.v })),
      async presence(patch) {
        Object.assign(mine, JSON.parse(JSON.stringify(patch)));
        for (const k in mine) if (mine[k] === null) delete mine[k];
        all.get(me).v = { ...mine }; dirty = true; tell();
      },
      onPeers(f) { subs.push(f); tell(); return () => subs.splice(subs.indexOf(f), 1); },
      async leave() {
        if (dead) return; bye(); dead = true; clearInterval(beat); clearInterval(flow); clearTimeout(limit);
        document.removeEventListener('visibilitychange', vis); removeEventListener('pagehide', bye); setTimeout(stop, 150);
      }
    };
    if (!window.Peer) return Promise.reject(new Error('PeerJS fehlt'));
    start(); return ready;
  }
};
