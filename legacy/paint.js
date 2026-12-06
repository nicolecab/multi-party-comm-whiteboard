/* Componente: kiosk-paint  (desenho colaborativo na tela de um quiosque)
 *
 * Cobre a tela do quiosque (nó `KioskD1_Tela` do GLB) com um canvas: barra de ferramentas (8 cores, 3 espessuras,
 * borracha, limpar) e área de desenho. Todos desenham ao mesmo tempo; clique e arraste sobre a tela.
 * Rede, mensagens 'paint':
 *   {t:'s', id, c, w, o, p}  trecho de um traço (id, cor, largura px, `o` = índice do 1º número, `p` = [x,y,x,y…] em 0..1)
 *   {t:'c', v}               limpar tudo (versão crescente; vence a maior)
 *   {t:'y', cv, s:[…]}       traços existentes, enviados a quem acabou de entrar (em blocos; `o` torna a junção idempotente)
 * O desenho vive só na memória dos clientes (some quando todos saem). A borracha é um traço na cor do fundo.
 */
(() => {
  const T = AFRAME.THREE;
  const CW = 1280, CH = 800, TB = 96;                           // canvas (proporção 1,6 = a da tela) e altura da barra

  // LOCALIZAÇÃO DA PINTURA QUANDO O QUIOSQUE NÃO EXISTIR NO GLB.
  // position: posição no mundo (x, y, z); rotation: rotação em graus (x, y, z).
  // O plano fica com 4 x 2.5 unidades e voltado para +Z por padrão.
  const FALLBACK = {
    //position: { x: 0, y: 2, z: 4 },
    position: { x: 15, y: 5.6, z: -16.9 },
    rotation: { x: 0, y: 0, z: 0 },
    //width: 4,
    //height: 2.5
    width: 12.5,
    height: 8
  };

  const AREA = { x: 0, y: TB, w: CW, h: CH - TB };
  const BG = '#1e2127';
  const COLORS = ['#ffffff', '#2f80ed', '#eb5757', '#f2c94c', '#27ae60', '#f2994a', '#9b51e0', '#9aa0ab'];
  const SIZES = [4, 10, 22], ERASER_W = 40;
  const HEX = /^#[0-9a-fA-F]{6}$/;
  const MAX_TOTAL = 40000, KEEP_TOTAL = 30000, MAX_STROKE = 24000, MAX_MSG = 2400;
  const swatch = (i) => ({ x: 24 + i * 80, y: 16, w: 64, h: 64 });
  const sizeBtn = (j) => ({ x: 690 + j * 80, y: 16, w: 64, h: 64 });
  const ERASER = { x: 940, y: 16, w: 130, h: 64 }, CLEAR = { x: 1090, y: 16, w: 170, h: 64 };
  const inside = (r, x, y) => x >= r.x && x <= r.x + r.w && y >= r.y && y <= r.y + r.h;
  const clamp01 = (v) => Math.min(1, Math.max(0, v));
  function rr(g, x, y, w, h, r) {
    g.beginPath(); g.moveTo(x + r, y); g.arcTo(x + w, y, x + w, y + h, r); g.arcTo(x + w, y + h, x, y + h, r);
    g.arcTo(x, y + h, x, y, r); g.arcTo(x, y, x + w, y, r); g.closePath();
  }

  AFRAME.registerComponent('kiosk-paint', {
    schema: { target: { type: 'string', default: 'KioskD1_Tela' }, hall: { type: 'string', default: '#hallmodel' } },

    init() {
      const scene = this.el.sceneEl;
      this.cv = document.createElement('canvas'); this.cv.width = CW; this.cv.height = CH;
      this.g = this.cv.getContext('2d');
      this.tex = new T.CanvasTexture(this.cv); this.tex.colorSpace = T.SRGBColorSpace; this.tex.anisotropy = 8;
      this.mesh = new T.Mesh(new T.PlaneGeometry(1, 1), new T.MeshBasicMaterial({ map: this.tex, toneMapped: false }));

      // Static-colored back side
      const back = new T.Mesh(
        new T.PlaneGeometry(1, 1),
        new T.MeshBasicMaterial({ color: 0x30343b, toneMapped: false })
      );
      back.rotation.y = Math.PI;
      back.position.z = -0.001;
      this.mesh.add(back);

      this.attached = false;

      this.strokes = new Map(); this.order = []; this.total = 0; this.clearV = 0;
      this.tool = { ci: 1, si: 1, eraser: false }; this.armT = -1e9; this.hover = null; this.dirty = true;
      this.cur = null; this.down = false; this.ui = false; this.lastFlush = 0; this.seq = 0; this.dd = false;
      this.tag = Math.random().toString(36).slice(2, 7);

      this.ray = new T.Raycaster(); this.ndc = new T.Vector2();

      Net.on('paint', (d) => this.onNet(d));
      Net.on('net:peer-open', ({ id }) => this.sendAll(id));    // quem entra recebe o desenho atual

      const hall = document.querySelector(this.data.hall);
      this.onHall = () => this.attach();
      this.onHallError = () => this.attachFallback();
      if (hall) {
        hall.addEventListener('model-loaded', this.onHall);
        hall.addEventListener('model-error', this.onHallError);
        if (hall.getObject3D('mesh')) this.attach();
      } else {
        this.attachFallback();
      }

      const pt = (e) => (e.touches && e.touches[0]) ? e.touches[0] : e;
      this.onDown = (e) => {
        if (e.target !== scene.canvas) return;
        const p = pt(e), h = this.pick(p.clientX, p.clientY);
        if (!h) return;
        e.stopPropagation(); e.preventDefault();
        this.dd = true; this.setLook(false);
        this.pointerDown(h);
      };
      this.onMove = (e) => {
        const p = pt(e), h = this.pick(p.clientX, p.clientY);
        if (this.dd) { if (h) this.pointerMove(h); else this.pointerEnd(); e.stopPropagation(); return; }
        const act = h && this.hit(h.x, h.y);
        this.setHover(act ? act.key : null);
        if (h && scene.canvas) scene.canvas.style.cursor = act ? 'pointer' : 'crosshair';
        else if (scene.canvas && scene.canvas.style.cursor) scene.canvas.style.cursor = '';
      };
      this.onUp = () => { if (this.dd) { this.dd = false; this.pointerUp(); this.setLook(true); } };
      this.evs = [['mousedown', this.onDown], ['touchstart', this.onDown], ['mousemove', this.onMove], ['touchmove', this.onMove], ['mouseup', this.onUp], ['touchend', this.onUp]];
      for (const [ev, fn] of this.evs) window.addEventListener(ev, fn, { capture: true, passive: false });
      this.redraw();
    },

    remove() {
      for (const [ev, fn] of this.evs) window.removeEventListener(ev, fn, true);
      const hall = document.querySelector(this.data.hall);
      if (hall) {
        hall.removeEventListener('model-loaded', this.onHall);
        hall.removeEventListener('model-error', this.onHallError);
      }
      if (this.mesh.parent) this.mesh.parent.remove(this.mesh);
    },

    setLook(on) { const h = document.getElementById('head'); if (h) h.setAttribute('look-controls', 'enabled', on); },

    // cola o plano na frente da tela do quiosque (filho do nó: herda posição, giro e escala do GLB)
    attach() {
      if (this.attached) return;
      const hall = document.querySelector(this.data.hall), root = hall && hall.getObject3D('mesh');
      const node = root && root.getObjectByName(this.data.target);
      if (!node || !node.geometry) {
        console.warn('kiosk-paint: nó "' + this.data.target + '" não encontrado no GLB; usando posição estática.');
        this.attachFallback();
        return;
      }
      node.geometry.computeBoundingBox();
      const bb = node.geometry.boundingBox, size = new T.Vector3(), ctr = new T.Vector3();
      bb.getSize(size); bb.getCenter(ctr);
      this.mesh.scale.set(size.x, size.y, 1);
      this.mesh.position.set(ctr.x, ctr.y, bb.max.z + 0.05);      // face da frente (+z local)
      node.add(this.mesh); this.attached = true;
    },

    // Adiciona o quadro diretamente à cena, sem depender de qualquer objeto do GLB.
    attachFallback() {
      if (this.attached) return;
      const scene = this.el.sceneEl;
      this.mesh.scale.set(FALLBACK.width, FALLBACK.height, 1);
      this.mesh.position.set(FALLBACK.position.x, FALLBACK.position.y, FALLBACK.position.z);
      this.mesh.rotation.set(
        T.MathUtils.degToRad(FALLBACK.rotation.x),
        T.MathUtils.degToRad(FALLBACK.rotation.y),
        T.MathUtils.degToRad(FALLBACK.rotation.z)
      );
      scene.object3D.add(this.mesh);
      this.attached = true;
    },

    /* ---------------- desenho ---------------- */
    drawSeg(s, from) {
      const g = this.g, p = s.p, n = p.length / 2;
      if (n === 0 || from >= n) return;
      g.save(); g.beginPath(); g.rect(AREA.x, AREA.y, AREA.w, AREA.h); g.clip();
      const X = (i) => p[2 * i] * AREA.w + AREA.x, Y = (i) => p[2 * i + 1] * AREA.h + AREA.y;
      g.strokeStyle = g.fillStyle = s.c; g.lineWidth = s.w; g.lineCap = 'round'; g.lineJoin = 'round';
      if (n === 1) { g.beginPath(); g.arc(X(0), Y(0), s.w / 2, 0, Math.PI * 2); g.fill(); }
      else { g.beginPath(); g.moveTo(X(from), Y(from)); for (let i = from + 1; i < n; i++) g.lineTo(X(i), Y(i)); g.stroke(); }
      g.restore(); this.dirty = true;
    },
    redraw() {
      const g = this.g;
      g.fillStyle = BG; g.fillRect(AREA.x, AREA.y, AREA.w, AREA.h);
      if (!this.order.length) {
        g.fillStyle = 'rgba(200,205,215,.35)'; g.font = '44px sans-serif'; g.textAlign = 'center';
        g.fillText('Clique e arraste para desenhar', CW / 2, AREA.y + AREA.h / 2);
      }
      for (const id of this.order) { const s = this.strokes.get(id); if (s) this.drawSeg(s, 0); }
      this.drawBar();
    },
    drawBar() {
      const g = this.g, t = this.tool, armed = performance.now() - this.armT < 2500;
      g.fillStyle = '#2a2e36'; g.fillRect(0, 0, CW, TB);
      g.fillStyle = COLORS[t.ci]; g.fillRect(0, TB - 4, CW, 4);
      const outline = (r, on, hv) => {
        g.lineWidth = on ? 6 : hv ? 4 : 2; g.strokeStyle = on ? '#fff' : hv ? '#c8ccd4' : 'rgba(255,255,255,.3)'; rr(g, r.x, r.y, r.w, r.h, 10); g.stroke();
      };
      COLORS.forEach((c, i) => {
        const r = swatch(i);
        g.fillStyle = c; rr(g, r.x, r.y, r.w, r.h, 10); g.fill();
        outline(r, !t.eraser && t.ci === i, this.hover === 'c' + i);
      });
      SIZES.forEach((w, j) => {
        const r = sizeBtn(j), hv = this.hover === 's' + j;
        g.fillStyle = hv ? '#3a404c' : '#30353f'; rr(g, r.x, r.y, r.w, r.h, 10); g.fill();
        g.fillStyle = t.eraser ? '#9aa0ab' : COLORS[t.ci]; g.beginPath(); g.arc(r.x + r.w / 2, r.y + r.h / 2, Math.min(26, w * 0.9 + 2), 0, Math.PI * 2); g.fill();
        outline(r, !t.eraser && t.si === j, hv);
      });
      g.font = 'bold 28px sans-serif'; g.textAlign = 'center';
      const eh = this.hover === 'e';
      g.fillStyle = t.eraser ? '#4a5160' : (eh ? '#3a404c' : '#30353f'); rr(g, ERASER.x, ERASER.y, ERASER.w, ERASER.h, 10); g.fill();
      outline(ERASER, t.eraser, eh);
      g.fillStyle = '#fff'; g.fillText('Borracha', ERASER.x + ERASER.w / 2, ERASER.y + 42);
      const ch = this.hover === 'x';
      g.fillStyle = armed ? '#d9534f' : (ch ? '#3a404c' : '#30353f'); rr(g, CLEAR.x, CLEAR.y, CLEAR.w, CLEAR.h, 10); g.fill();
      outline(CLEAR, armed, ch);
      g.fillStyle = '#fff'; g.fillText(armed ? 'Confirmar?' : 'Limpar', CLEAR.x + CLEAR.w / 2, CLEAR.y + 42);
      this.dirty = true;
    },
    setHover(k) { if (k !== this.hover) { this.hover = k; this.drawBar(); } },
    wipe() { this.strokes.clear(); this.order = []; this.total = 0; this.cur = null; this.redraw(); },

    /* ---------------- interação ---------------- */
    hit(x, y) {
      if (y >= TB) return null;
      for (let i = 0; i < COLORS.length; i++) if (inside(swatch(i), x, y)) return { key: 'c' + i, type: 'color', i };
      for (let j = 0; j < SIZES.length; j++) if (inside(sizeBtn(j), x, y)) return { key: 's' + j, type: 'size', j };
      if (inside(ERASER, x, y)) return { key: 'e', type: 'eraser' };
      if (inside(CLEAR, x, y)) return { key: 'x', type: 'clear' };
      return { key: null, type: 'bar' };                         // barra, fora dos botões
    },
    pick(cx, cy) {
      const scene = this.el.sceneEl, cam = scene.camera, cvs = scene.canvas;
      if (!cam || !cvs || !this.attached) return null;
      const r = cvs.getBoundingClientRect();
      this.ndc.set(((cx - r.left) / r.width) * 2 - 1, -((cy - r.top) / r.height) * 2 + 1);
      this.mesh.updateWorldMatrix(true, false);
      this.ray.setFromCamera(this.ndc, cam);
      const h = this.ray.intersectObject(this.mesh, false)[0];
      return h ? { x: h.uv.x * CW, y: (1 - h.uv.y) * CH } : null;
    },
    press(act) {
      const t = this.tool;
      if (act.type === 'color') { t.ci = act.i; t.eraser = false; }
      else if (act.type === 'size') { t.si = act.j; t.eraser = false; }
      else if (act.type === 'eraser') t.eraser = !t.eraser;
      else if (act.type === 'clear') {
        if (performance.now() - this.armT < 2500) { this.armT = -1e9; this.clearV += 1; this.wipe(); this.bcast({ t: 'c', v: this.clearV }); }
        else this.armT = performance.now();
      }
      this.drawBar();
    },
    pointerDown(p) {
      this.down = true;
      const act = this.hit(p.x, p.y);
      if (act) { this.ui = true; this.press(act); return; }
      this.ui = false; this.begin(p);
    },
    pointerMove(p) {
      if (!this.down || this.ui) return;
      if (p.y < TB) { this.pointerEnd(); return; }
      if (!this.cur) this.begin(p); else this.extend(p);
    },
    pointerEnd() { if (this.cur) { this.flush(); this.cur = null; } },
    pointerUp() { this.pointerEnd(); this.down = false; this.ui = false; },

    norm(p) { return [+clamp01((p.x - AREA.x) / AREA.w).toFixed(4), +clamp01((p.y - AREA.y) / AREA.h).toFixed(4)]; },
    begin(p) {
      const t = this.tool, id = (Net.id || 'l') + '-' + this.tag + '-' + (this.seq++);
      const s = { id, c: t.eraser ? BG : COLORS[t.ci], w: t.eraser ? ERASER_W : SIZES[t.si], p: [] };
      this.strokes.set(id, s); this.order.push(id);
      const first = this.order.length === 1;
      this.cur = { id, sent: 0 };
      this.add(s, this.norm(p));
      if (first) this.redraw(); else this.drawSeg(s, 0);          // some o texto de ajuda
    },
    extend(p) {
      const s = this.cur && this.strokes.get(this.cur.id);
      if (!s) return;
      const q = this.norm(p), n = s.p.length;
      if (Math.abs(q[0] - s.p[n - 2]) < 0.0015 && Math.abs(q[1] - s.p[n - 1]) < 0.0015) return;
      if (n >= MAX_STROKE) { this.flush(); this.cur = null; this.begin(p); return; }
      this.add(s, q); this.drawSeg(s, n / 2 - 1);
    },
    add(s, flat) { for (const v of flat) s.p.push(v); this.total += flat.length / 2; },
    flush() {
      const cur = this.cur, s = cur && this.strokes.get(cur.id);
      if (!s) return;
      while (cur.sent < s.p.length) {
        const part = s.p.slice(cur.sent, cur.sent + 2000);
        this.bcast({ t: 's', id: s.id, c: s.c, w: s.w, o: cur.sent, p: part });
        cur.sent += part.length;
      }
      this.lastFlush = performance.now();
    },

    /* ---------------- rede ---------------- */
    bcast(data, to) { if (to) Net.send(to, 'paint', data); else Net.broadcast('paint', data); },
    sendAll(to) {
      if (!this.order.length && !this.clearV) return;
      let batch = [], cnt = 0;
      const out = () => { if (batch.length) this.bcast({ t: 'y', cv: this.clearV, s: batch }, to); batch = []; cnt = 0; };
      for (const id of this.order) {
        const s = this.strokes.get(id);
        if (!s) continue;
        for (let o = 0; o < s.p.length; o += 1200) {
          const part = s.p.slice(o, o + 1200);
          if (cnt + part.length > MAX_MSG) out();
          batch.push({ id: s.id, c: s.c, w: s.w, o, p: part }); cnt += part.length;
        }
      }
      out();
      if (!this.order.length) this.bcast({ t: 'y', cv: this.clearV, s: [] }, to);
    },
    onNet(d) {
      if (!d || typeof d.t !== 'string') return;
      if (d.t === 's') this.onStroke(d);
      else if (d.t === 'c') { if (typeof d.v === 'number' && isFinite(d.v) && d.v > this.clearV) { this.clearV = d.v; this.wipe(); } }
      else if (d.t === 'y') {
        if (typeof d.cv === 'number' && isFinite(d.cv) && d.cv > this.clearV) { this.clearV = d.cv; this.wipe(); }
        if (Array.isArray(d.s)) for (const s of d.s.slice(0, 200)) this.onStroke(s);
      }
    },
    // junta um trecho recebido ao traço; `o` torna a operação idempotente (duplicatas são ignoradas)
    onStroke(d) {
      if (!d || typeof d.id !== 'string' || d.id.length > 64 || !HEX.test(d.c) || typeof d.w !== 'number' || !(d.w >= 1 && d.w <= 80)) return;
      if (!Array.isArray(d.p) || d.p.length === 0 || d.p.length > 2400 || d.p.length % 2 || typeof d.o !== 'number' || d.o % 2) return;
      for (const v of d.p) if (typeof v !== 'number' || !(v >= 0 && v <= 1)) return;
      let s = this.strokes.get(d.id);
      if (!s) {
        if (d.o !== 0) return;
        s = { id: d.id, c: d.c, w: d.w, p: [] };
        this.strokes.set(d.id, s); this.order.push(d.id);
        if (this.order.length === 1) { this.addRemote(s, d); this.redraw(); return; }
      }
      this.addRemote(s, d);
      if (this.total > MAX_TOTAL) this.trim();
    },
    addRemote(s, d) {
      const have = s.p.length;
      if (d.o > have || d.o + d.p.length <= have || have >= MAX_STROKE) return;     // lacuna ou duplicata
      this.add(s, d.p.slice(have - d.o));
      this.drawSeg(s, Math.max(0, have / 2 - 1));
    },
    trim() {
      while (this.total > KEEP_TOTAL && this.order.length > 1) { const id = this.order.shift(), s = this.strokes.get(id); if (s) this.total -= s.p.length / 2; this.strokes.delete(id); }
      this.redraw();
    },

    tick() {
      if (this.armT > 0 && performance.now() - this.armT > 2500) { this.armT = -1e9; this.drawBar(); }
      if (this.cur && performance.now() - this.lastFlush > 60) this.flush();
      if (this.dirty) { this.tex.needsUpdate = true; this.dirty = false; }
    }
  });
})();
