/* Online-Lobby über öffentliche MQTT-Vermittler (WebSocket). Klappt auch zwischen WLAN und Handynetz.
   KF_ROOM.join(code) -> {peers, presence, onPeers, leave}
   Jedes Gerät schickt seinen Stand an alle; niemand ist Zentrale. Alles ist mit dem Code verschlüsselt.
   Der erste Server trägt das Spiel, der zweite springt ein, wenn jemand über den ersten nicht zu hören ist. */
window.KF_ROOM = {
  async join(code) {
    const URLS = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt'];
    const te = new TextEncoder(), td = new TextDecoder(), rid = () => [...crypto.getRandomValues(new Uint8Array(8))].map(b => b.toString(16).padStart(2, '0')).join('');
    const base = await crypto.subtle.importKey('raw', te.encode(code), 'PBKDF2', false, ['deriveBits']);
    const bits = new Uint8Array(await crypto.subtle.deriveBits({ name: 'PBKDF2', hash: 'SHA-256', salt: te.encode('klotzfeuer-v2'), iterations: 100000 }, base, 384));
    const key = await crypto.subtle.importKey('raw', bits.slice(0, 32), 'AES-GCM', false, ['encrypt', 'decrypt']);
    const topic = 'klotzfeuer2/' + [...bits.slice(32)].map(b => b.toString(16).padStart(2, '0')).join('');

    const me = rid(), mine = {}, all = new Map([[me, { v: {} }]]), seen = new Map(), subs = [], links = [];
    let seq = Date.now(), dead = false, asleep = false, queued = false, dirty = false, out = Promise.resolve(), done, fail;
    const ready = new Promise((a, b) => { done = a; fail = b; });
    const tell = () => { if (queued) return; queued = true; setTimeout(() => { queued = false; if (!dead) subs.forEach(f => f()); }, 0); };

    // --- kleines MQTT 3.1.1 (nur QoS 0) ---
    const str = s => { const b = te.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
    const packet = (head, parts) => {
      const n = parts.reduce((a, p) => a + p.length, 0), len = []; let k = n;
      do { const d = k % 128; k = k >> 7; len.push(k ? d | 128 : d); } while (k);
      const r = new Uint8Array(1 + len.length + n); r[0] = head; r.set(len, 1); let o = 1 + len.length;
      for (const p of parts) { r.set(p, o); o += p.length; } return r;
    };
    function link(i) {
      const L = { up: false, ws: null, wait: 500, timer: 0 };
      L.open = () => {
        if (dead || asleep || L.ws) return;
        let ws, buf = new Uint8Array(0); try { ws = new WebSocket(URLS[i], 'mqtt'); } catch (e) { return; }
        L.ws = ws; ws.binaryType = 'arraybuffer'; const slow = setTimeout(() => { if (!L.up) ws.close(); }, 9000);
        ws.onopen = () => ws.send(packet(16, [str('MQTT'), [4, 2, 0, 30], str('kf' + rid())]));
        ws.onmessage = e => {
          const add = new Uint8Array(e.data), b = new Uint8Array(buf.length + add.length); b.set(buf); b.set(add, buf.length); let p = 0;
          while (p + 1 < b.length) {
            let q = p + 1, n = 0, m = 1, c; do { if (q >= b.length) { n = -1; break; } c = b[q++]; n += (c & 127) * m; m *= 128; } while (c & 128);
            if (n < 0 || q + n > b.length) break;
            const type = b[p] >> 4, body = b.subarray(q, q + n); p = q + n;
            if (type === 2) { if (body[1]) ws.close(); else ws.send(packet(130, [[0, 1], str(topic), [0]])); }
            else if (type === 9) { L.up = true; L.wait = 500; clearTimeout(slow); say({ q: 1 }, true); if (i === 0) done(); else setTimeout(done, 1500); }
            else if (type === 3) { const t = body[0] << 8 | body[1]; hear(body.slice(2 + t), i); }
          }
          buf = b.slice(p);
        };
        ws.onclose = () => { clearTimeout(slow); if (L.ws !== ws) return; L.ws = null; L.up = false; if (!dead && !asleep) { L.timer = setTimeout(L.open, L.wait); L.wait = Math.min(5000, L.wait * 2); } };
      };
      L.close = () => { clearTimeout(L.timer); const w = L.ws; L.ws = null; L.up = false; try { w && w.close(); } catch (e) {} };
      return L;
    }
    // Schnelle Meldungen gehen über Server 1; über Server 2 nur, wenn Server 1 nicht alle erreicht
    const needB = () => { if (!links[0].up) return true; const t = Date.now(); for (const [id, x] of all) if (id !== me && t - x.a > 3000) return true; return false; };
    function say(extra, both) {
      const msg = te.encode(JSON.stringify({ i: me, s: ++seq, v: all.get(me).v, ...extra }));
      return out = out.then(async () => {
        const to = links.filter((l, i) => l.up && l.ws && l.ws.readyState === 1 && l.ws.bufferedAmount < 30000 && (i === 0 || both || needB())); if (!to.length) return;
        const iv = crypto.getRandomValues(new Uint8Array(12)), data = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, msg));
        const pk = packet(48, [str(topic), iv, data]); to.forEach(l => { try { l.ws.send(pk); } catch (e) {} });
      }).catch(() => {});
    }
    async function hear(b, via) {
      if (b.length < 29 || b.length > 12000) return;
      let m; try { m = JSON.parse(td.decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: b.slice(0, 12) }, key, b.slice(12)))); } catch (e) { return; }
      if (dead || asleep || !m || typeof m.i !== 'string' || m.i.length > 20 || m.i === me || !Number.isFinite(m.s)) return;
      const now = Date.now(), old = all.get(m.i); if (old && via === 0) old.a = now;
      if (m.s <= (seen.get(m.i) || 0)) return; seen.set(m.i, m.s);
      if (m.x) { if (all.delete(m.i)) tell(); return; }
      if (!m.v || typeof m.v !== 'object' || Array.isArray(m.v) || (!old && all.size >= 12)) return;
      // unveränderte Teile behalten ihre Identität, damit das Spiel sie nicht doppelt verarbeitet
      const v = m.v; if (old) for (const k in v) if (typeof v[k] === 'object' && JSON.stringify(v[k]) === JSON.stringify(old.v[k])) v[k] = old.v[k];
      all.set(m.i, { v, t: now, a: via === 0 ? now : old ? old.a : now }); tell();
      if (m.q) say({}, true);
    }

    const beat = setInterval(() => {
      if (asleep) return; const now = Date.now();
      all.forEach((x, id) => { if (id !== me && now - x.t > 7000) { all.delete(id); tell(); } });
      say({}, true);
    }, 1000);
    const flow = setInterval(() => { if (dirty && !asleep) { dirty = false; say({}); } }, 50);
    const vis = () => {
      if (dead) return;
      if (document.hidden) { say({ x: 1 }, true).then(() => { if (document.hidden) { asleep = true; links.forEach(l => l.close()); } }); }
      else { asleep = false; const now = Date.now(); all.forEach((x, id) => { if (id !== me) x.t = x.a = now; }); links.forEach(l => { if (!l.up) { l.close(); l.wait = 500; l.open(); } }); say({ q: 1 }, true); }
    };
    const bye = () => { if (!dead) say({ x: 1 }, true); };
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
        if (dead) return; const last = say({ x: 1 }, true); dead = true; clearInterval(beat); clearInterval(flow);
        document.removeEventListener('visibilitychange', vis); removeEventListener('pagehide', bye); await last; setTimeout(() => links.forEach(l => l.close()), 200);
      }
    };
    URLS.forEach((u, i) => links.push(link(i))); links.forEach(l => l.open());
    const limit = setTimeout(() => { fail(new Error('timeout')); room.leave(); }, 15000);
    await ready; clearTimeout(limit); return room;
  }
};
