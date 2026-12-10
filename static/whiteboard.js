(() => {
  const CW = 1280, CH = 800, TB = 96;
  const AREA = { x: 0, y: TB, w: CW, h: CH - TB };
  const BG = '#1e2127';
  const COLORS = ['#ffffff', '#2f80ed', '#eb5757', '#f2c94c', '#27ae60', '#f2994a', '#9b51e0', '#9aa0ab'];
  const SIZES = [4, 10, 22], ERASER_W = 40;
  const MAX_CHUNK = 400, MAX_STROKE = 24000, FLUSH_MS = 60;
  const swatch = (i) => ({ x: 24 + i * 80, y: 16, w: 64, h: 64 });
  const sizeBtn = (j) => ({ x: 690 + j * 80, y: 16, w: 64, h: 64 });
  const ERASER = { x: 940, y: 16, w: 130, h: 64 }, CLEAR = { x: 1090, y: 16, w: 170, h: 64 };
  const inside = (r, x, y) => x >= r.x && x <= r.x + r.w && y >= r.y && y <= r.y + r.h;
  const clamp01 = (v) => Math.min(1, Math.max(0, v));
  const keyOf = (op) => op.id + '@' + op.o;
  function rr(g, x, y, w, h, r) {
    g.beginPath(); g.moveTo(x + r, y); g.arcTo(x + w, y, x + w, y + h, r); g.arcTo(x + w, y + h, x, y + h, r);
    g.arcTo(x, y + h, x, y, r); g.arcTo(x, y, x + w, y, r); g.closePath();
  }
  const layer = () => { const c = document.createElement('canvas'); c.width = AREA.w; c.height = AREA.h; return c; };

  const view = document.getElementById('board'), g = view.getContext('2d');
  view.width = CW; view.height = CH;
  const board = layer(), bg = board.getContext('2d');
  const prev = layer(), pg = prev.getContext('2d');

  const st = {
    status: {}, connected: false, committed: 0,
    boardLast: new Map(),
    pending: [],
    pendingKeys: new Set(),
    outbox: [], sending: false,
    tool: { ci: 1, si: 1, eraser: false }, armT: -1e9, hover: null,
    cur: null, down: false, ui: false, lastFlush: 0, seq: 0, msg: '', msgT: 0,
    tag: Math.random().toString(36).slice(2, 6), dirty: true,
  };

  function drawOp(ctx, op, last, fallback) {
    const p = op.p, pts = [];
    for (let i = 0; i < p.length; i += 2) pts.push([p[i] * AREA.w, p[i + 1] * AREA.h]);
    const from = op.o > 0 ? (last.get(op.id) || (fallback && fallback.get(op.id))) : null;
    if (from) pts.unshift(from);
    last.set(op.id, pts[pts.length - 1]);
    ctx.save();
    ctx.strokeStyle = ctx.fillStyle = op.c; ctx.lineWidth = op.w; ctx.lineCap = 'round'; ctx.lineJoin = 'round';
    if (pts.length === 1) { ctx.beginPath(); ctx.arc(pts[0][0], pts[0][1], op.w / 2, 0, Math.PI * 2); ctx.fill(); }
    else { ctx.beginPath(); ctx.moveTo(pts[0][0], pts[0][1]); for (let i = 1; i < pts.length; i++) ctx.lineTo(pts[i][0], pts[i][1]); ctx.stroke(); }
    ctx.restore();
    st.dirty = true;
  }
  function clearLayer(ctx, fill) {
    if (fill) { ctx.fillStyle = BG; ctx.fillRect(0, 0, AREA.w, AREA.h); } else ctx.clearRect(0, 0, AREA.w, AREA.h);
    st.dirty = true;
  }
  function rebuildPreview() {
    clearLayer(pg, false);
    const last = new Map();
    for (const op of st.pending) drawOp(pg, op, last, st.boardLast);
    const c = st.cur;
    if (c && c.p.length > c.sent) {
      const o = Math.max(0, c.sent - 2);
      drawOp(pg, { id: c.id, c: c.c, w: c.w, o: c.sent ? o : 0, p: c.p.slice(o) }, new Map(), null);
    }
  }

  function applyDelivered(op) {
    if (op.t === 'c') { clearLayer(bg, true); st.boardLast.clear(); st.committed = 0; }
    else if (op.t === 's') {
      drawOp(bg, op, st.boardLast, null); st.committed++;
      const k = keyOf(op);
      if (st.pendingKeys.has(k)) {
        st.pendingKeys.delete(k);
        st.pending = st.pending.filter((x) => keyOf(x) !== k);
        rebuildPreview();
      }
    }
  }
  function resetFrom(hello) {
    clearLayer(bg, true); st.boardLast.clear(); st.committed = 0;
    st.pending = []; st.pendingKeys.clear(); st.outbox = []; st.cur = null; st.down = false;
    clearLayer(pg, false);
    for (const op of hello.ops) applyDelivered(op);
    setStatus(hello.status);
  }

  function send(op) {
    if (op.t === 's') { st.pending.push(op); st.pendingKeys.add(keyOf(op)); }
    st.outbox.push(op); pump();
  }
  async function pump() {
    if (st.sending || !st.outbox.length) return;
    st.sending = true;
    const batch = st.outbox.splice(0, 64);
    try {
      const r = await fetch('op', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(batch) });
      if (!r.ok) {
        const e = await r.json().catch(() => ({}));
        flash(e.error || ('erro ' + r.status));
        st.outbox = []; st.pending = []; st.pendingKeys.clear(); st.cur = null; rebuildPreview();
      }
    } catch (e) { flash('sem conexão com o par'); }
    st.sending = false;
    if (st.outbox.length) pump();
  }
  function flash(m) { st.msg = m; st.msgT = performance.now(); st.dirty = true; }

  function drawBar() {
    const t = st.tool, armed = performance.now() - st.armT < 2500;
    g.fillStyle = '#2a2e36'; g.fillRect(0, 0, CW, TB);
    g.fillStyle = t.eraser ? '#9aa0ab' : COLORS[t.ci]; g.fillRect(0, TB - 4, CW, 4);
    const outline = (r, on, hv) => {
      g.lineWidth = on ? 6 : hv ? 4 : 2; g.strokeStyle = on ? '#fff' : hv ? '#c8ccd4' : 'rgba(255,255,255,.3)'; rr(g, r.x, r.y, r.w, r.h, 10); g.stroke();
    };
    COLORS.forEach((c, i) => {
      const r = swatch(i);
      g.fillStyle = c; rr(g, r.x, r.y, r.w, r.h, 10); g.fill();
      outline(r, !t.eraser && t.ci === i, st.hover === 'c' + i);
    });
    SIZES.forEach((w, j) => {
      const r = sizeBtn(j), hv = st.hover === 's' + j;
      g.fillStyle = hv ? '#3a404c' : '#30353f'; rr(g, r.x, r.y, r.w, r.h, 10); g.fill();
      g.fillStyle = t.eraser ? '#9aa0ab' : COLORS[t.ci]; g.beginPath(); g.arc(r.x + r.w / 2, r.y + r.h / 2, Math.min(26, w * 0.9 + 2), 0, Math.PI * 2); g.fill();
      outline(r, !t.eraser && t.si === j, hv);
    });
    g.font = 'bold 28px system-ui, sans-serif'; g.textAlign = 'center';
    const eh = st.hover === 'e';
    g.fillStyle = t.eraser ? '#4a5160' : (eh ? '#3a404c' : '#30353f'); rr(g, ERASER.x, ERASER.y, ERASER.w, ERASER.h, 10); g.fill();
    outline(ERASER, t.eraser, eh);
    g.fillStyle = '#fff'; g.fillText('Borracha', ERASER.x + ERASER.w / 2, ERASER.y + 42);
    const ch = st.hover === 'x';
    g.fillStyle = armed ? '#d9534f' : (ch ? '#3a404c' : '#30353f'); rr(g, CLEAR.x, CLEAR.y, CLEAR.w, CLEAR.h, 10); g.fill();
    outline(CLEAR, armed, ch);
    g.fillStyle = '#fff'; g.fillText(armed ? 'Confirmar?' : 'Limpar', CLEAR.x + CLEAR.w / 2, CLEAR.y + 42);
  }
  function hit(x, y) {
    if (y >= TB) return null;
    for (let i = 0; i < COLORS.length; i++) if (inside(swatch(i), x, y)) return { key: 'c' + i, type: 'color', i };
    for (let j = 0; j < SIZES.length; j++) if (inside(sizeBtn(j), x, y)) return { key: 's' + j, type: 'size', j };
    if (inside(ERASER, x, y)) return { key: 'e', type: 'eraser' };
    if (inside(CLEAR, x, y)) return { key: 'x', type: 'clear' };
    return { key: null, type: 'bar' };
  }
  function press(act) {
    const t = st.tool;
    if (act.type === 'color') { t.ci = act.i; t.eraser = false; }
    else if (act.type === 'size') { t.si = act.j; t.eraser = false; }
    else if (act.type === 'eraser') t.eraser = !t.eraser;
    else if (act.type === 'clear') {
      if (performance.now() - st.armT < 2500) { st.armT = -1e9; if (canDraw()) send({ t: 'c' }); }
      else st.armT = performance.now();
    }
    st.dirty = true;
  }

  const canDraw = () => st.connected && st.status.state === 'running';
  const norm = (p) => [+clamp01((p.x - AREA.x) / AREA.w).toFixed(4), +clamp01((p.y - AREA.y) / AREA.h).toFixed(4)];
  function begin(p) {
    if (!canDraw()) { flash(st.status.state === 'running' ? 'sem conexão com o par' : 'aguarde o início da sessão'); return; }
    const t = st.tool, s = st.status;
    const id = 'p' + s.id + '-' + (s.session % 1e6) + '-' + st.tag + '-' + (st.seq++);
    st.cur = { id, c: t.eraser ? BG : COLORS[t.ci], w: t.eraser ? ERASER_W : SIZES[t.si], p: norm(p), sent: 0 };
    rebuildPreview();
  }
  function extend(p) {
    const c = st.cur;
    if (!c) return;
    const q = norm(p), n = c.p.length;
    if (Math.abs(q[0] - c.p[n - 2]) < 0.0015 && Math.abs(q[1] - c.p[n - 1]) < 0.0015) return;
    if (n >= MAX_STROKE) { flush(); st.cur = null; begin(p); return; }
    c.p.push(q[0], q[1]);
    const a = [c.p[n - 2] * AREA.w, c.p[n - 1] * AREA.h];
    pg.save(); pg.strokeStyle = c.c; pg.lineWidth = c.w; pg.lineCap = 'round'; pg.beginPath();
    pg.moveTo(a[0], a[1]); pg.lineTo(q[0] * AREA.w, q[1] * AREA.h); pg.stroke(); pg.restore();
    st.dirty = true;
  }
  function flush() {
    const c = st.cur;
    if (!c) return;
    while (c.sent < c.p.length) {
      const part = c.p.slice(c.sent, c.sent + MAX_CHUNK);
      send({ t: 's', id: c.id, c: c.c, w: c.w, o: c.sent, p: part });
      c.sent += part.length;
    }
    st.lastFlush = performance.now();
  }
  function end() { if (st.cur) { flush(); st.cur = null; } }

  function toCanvas(e) {
    const r = view.getBoundingClientRect();
    return { x: (e.clientX - r.left) * CW / r.width, y: (e.clientY - r.top) * CH / r.height };
  }
  view.addEventListener('pointerdown', (e) => {
    const p = toCanvas(e);
    try { view.setPointerCapture(e.pointerId); } catch (err) {  }
    e.preventDefault();
    st.down = true;
    const act = hit(p.x, p.y);
    if (act) { st.ui = true; press(act); return; }
    st.ui = false; begin(p);
  });
  view.addEventListener('pointermove', (e) => {
    const p = toCanvas(e);
    if (st.down && !st.ui) {
      if (p.y < TB) { end(); return; }
      if (!st.cur) begin(p); else extend(p);
      return;
    }
    const act = hit(p.x, p.y), k = act ? act.key : null;
    if (k !== st.hover) { st.hover = k; st.dirty = true; }
    view.style.cursor = k ? 'pointer' : (p.y >= TB ? 'crosshair' : 'default');
  });
  const up = () => { end(); st.down = false; st.ui = false; };
  view.addEventListener('pointerup', up);
  view.addEventListener('pointercancel', up);
  view.addEventListener('pointerleave', () => { if (st.hover) { st.hover = null; st.dirty = true; } });

  function frame() {
    const now = performance.now();
    if (st.armT > 0 && now - st.armT > 2500) { st.armT = -1e9; st.dirty = true; }
    if (st.cur && now - st.lastFlush > FLUSH_MS) flush();
    if (st.msg && now - st.msgT > 2500) { st.msg = ''; st.dirty = true; }
    if (st.dirty) {
      st.dirty = false;
      g.clearRect(0, 0, CW, CH);
      drawBar();
      g.drawImage(board, AREA.x, AREA.y);
      g.globalAlpha = 0.55; g.drawImage(prev, AREA.x, AREA.y); g.globalAlpha = 1;
      g.textAlign = 'center';
      const s = st.status.state;
      if (!st.committed && !st.pending.length && !st.cur && s === 'running') {
        g.fillStyle = 'rgba(200,205,215,.35)'; g.font = '44px system-ui, sans-serif';
        g.fillText('Clique e arraste para desenhar', CW / 2, AREA.y + AREA.h / 2);
      }
      const banner = !st.connected ? 'Sem conexão com o par…' : s === 'idle' ? 'Aguardando o início da sessão'
        : s === 'starting' ? 'Iniciando a sessão…' : s === 'ending' ? 'Encerrando: aguardando os outros pares'
        : s === 'done' ? 'Sessão encerrada'
        : s === 'aborted' ? 'Sessão abortada (algum processo falhou?)' : '';
      const text = st.msg || banner;
      if (text) {
        g.font = 'bold 30px system-ui, sans-serif';
        const w = g.measureText(text).width + 60;
        g.fillStyle = 'rgba(0,0,0,.65)'; rr(g, CW / 2 - w / 2, CH - 90, w, 56, 12); g.fill();
        g.fillStyle = '#fff'; g.fillText(text, CW / 2, CH - 52);
      }
    }
    requestAnimationFrame(frame);
  }

  const $ = (id) => document.getElementById(id);
  const STATE = { idle: 'aguardando', starting: 'iniciando', running: 'em andamento', ending: 'encerrando', done: 'encerrada', aborted: 'abortada' };
  function setStatus(s) {
    const wasRunning = st.status.state === 'running';
    st.status = s; st.dirty = true;
    if (wasRunning && s.state !== 'running') end();
    if (s.state === 'aborted' && (st.pending.length || st.outbox.length)) {
      st.pending = []; st.pendingKeys.clear(); st.outbox = []; st.cur = null; rebuildPreview();
    }
    $('peer').textContent = s.id == null ? '–' : s.id + ' (grupo de ' + s.n + ')';
    $('ordering').textContent = ({ lamport: 'total (Lamport, ACK explícito)', total: 'total (Lamport, ACK implícito)', none: 'nenhuma' })[s.ordering] || '–';
    $('ordering').className = 'v ' + (s.ordering === 'none' ? 'warn' : '');
    $('state').textContent = STATE[s.state] || s.state;
    $('delivered').textContent = s.delivered;
    $('pending').textContent = s.pending + (s.pending && s.blocked_by && s.blocked_by.length ? ' (esperando o processo ' + s.blocked_by.join(', ') + ')' : '');
    $('mine').textContent = st.pending.length;
    $('hash').textContent = s.session == null ? '–' : s.hash;
    $('net').textContent = s.jitter_ms || s.delay_ms || s.loss ? (s.delay_ms + '±' + s.jitter_ms + ' ms' + (s.loss ? ', perda ' + (s.loss * 100) + '%' : '')) : 'sem emulação';
  }
  function connect() {
    const es = new EventSource('events');
    es.addEventListener('hello', (e) => { st.connected = true; $('conn').className = 'dot on'; resetFrom(JSON.parse(e.data)); });
    es.addEventListener('op', (e) => {
      const d = JSON.parse(e.data);
      applyDelivered(d.op);
      st.status.delivered = d.n; st.status.hash = d.hash;
      $('delivered').textContent = d.n; $('hash').textContent = d.hash; $('mine').textContent = st.pending.length;
    });
    es.addEventListener('status', (e) => setStatus(JSON.parse(e.data)));
    es.onerror = () => { st.connected = false; st.dirty = true; $('conn').className = 'dot'; };
  }

  clearLayer(bg, true);
  connect();
  requestAnimationFrame(frame);
})();
