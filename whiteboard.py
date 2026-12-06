import hashlib
import json
import math
import random

CW, CH, TB = 1280, 800, 96
AW, AH = CW, CH - TB
BG = '#1e2127'
COLORS = ['#ffffff', '#2f80ed', '#eb5757', '#f2c94c', '#27ae60', '#f2994a', '#9b51e0', '#9aa0ab']
SIZES = [4, 10, 22]
ERASER_W = 40
MAX_CHUNK = 400
MAX_STROKE = 24000


def _is_hex(c):
  return isinstance(c, str) and len(c) == 7 and c[0] == '#' and all(ch in '0123456789abcdefABCDEF' for ch in c[1:])


def validate(op):
  if not isinstance(op, dict):
    return None
  t = op.get('t')
  if t in ('c', 'end'):
    return {'t': t}
  if t != 's':
    return None
  sid, c, w, o, p = op.get('id'), op.get('c'), op.get('w'), op.get('o'), op.get('p')
  if not isinstance(sid, str) or not 0 < len(sid) <= 64 or not _is_hex(c):
    return None
  if isinstance(w, bool) or not isinstance(w, (int, float)) or not 1 <= w <= 80:
    return None
  if isinstance(o, bool) or not isinstance(o, int) or o < 0 or o % 2 or o + (len(p) if isinstance(p, list) else 0) > MAX_STROKE:
    return None
  if not isinstance(p, list) or not p or len(p) % 2 or len(p) > MAX_CHUNK:
    return None
  for v in p:
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not 0 <= v <= 1:
      return None
  return {'t': 's', 'id': sid, 'c': c.lower(), 'w': w, 'o': o, 'p': p}


class Board:

  def __init__(self):
    self.ops = []
    self.lens = {}
    self.log = []
    self.digest = ''

  def reset(self):
    self.__init__()

  def apply(self, src, ts, op):
    self.log.append((src, list(ts), op))
    if op['t'] == 'c':
      self.ops, self.lens, self.digest = [], {}, ''
    elif op['t'] == 's':
      have = self.lens.get(op['id'])
      if have is None:
        have = op['o']
      elif op['o'] != have:
        return False
      self.lens[op['id']] = have + len(op['p'])
      self.ops.append(op)
      self.digest = hashlib.sha256((self.digest + json.dumps(op, separators=(',', ':'), sort_keys=True)).encode()).hexdigest()
    return True

  def state_hash(self):
    return self.digest or hashlib.sha256(b'').hexdigest()


def op_key(src, op):
  if op['t'] == 's':
    return '%s@%d' % (op['id'], op['o'])
  return '%s#%d' % (op['t'], src)


def render(ops, scale=1.0):
  from PIL import Image, ImageDraw
  W, H = int(AW * scale), int(AH * scale)
  ss = 2
  img = Image.new('RGB', (W * ss, H * ss), BG)
  d = ImageDraw.Draw(img)
  k = scale * ss
  last = {}
  for op in ops:
    pts = [(op['p'][i] * AW * k, op['p'][i + 1] * AH * k) for i in range(0, len(op['p']), 2)]
    if op['o'] > 0 and op['id'] in last:
      pts.insert(0, last[op['id']])
    last[op['id']] = pts[-1]
    w = max(1, op['w'] * k)
    r = w / 2
    if len(pts) > 1:
      d.line(pts, fill=op['c'], width=int(round(w)), joint='curve')
    for (x, y) in (pts if len(pts) < 64 else pts[::4] + [pts[-1]]):
      d.ellipse((x - r, y - r, x + r, y + r), fill=op['c'])
  return img.resize((W, H), Image.LANCZOS)


class Bot:

  def __init__(self, peer_id, session, seed=None, eraser_prob=0.25, clear_prob=0.0):
    self.rng = random.Random(None if seed is None else seed * 1000 + peer_id)
    self.prefix = 'p%d-s%d-' % (peer_id, session)
    self.eraser_prob, self.clear_prob = eraser_prob, clear_prob
    self.seq = 0
    self.pending = []

  def _stroke(self):
    r = self.rng
    eraser = r.random() < self.eraser_prob
    color = BG if eraser else r.choice(COLORS[1:7])
    width = ERASER_W if eraser else r.choice([10, 22, 22])
    sid = self.prefix + str(self.seq)
    self.seq += 1
    x, y = r.uniform(0.25, 0.75), r.uniform(0.25, 0.75)
    ang, step = r.uniform(0, 2 * math.pi), r.uniform(0.008, 0.016)
    pts = []
    for _ in range(r.randint(20, 48)):
      pts += [round(x, 4), round(y, 4)]
      ang += r.uniform(-0.45, 0.45)
      nx, ny = x + math.cos(ang) * step, y + math.sin(ang) * step * 1.6
      if not (0.05 < nx < 0.95 and 0.05 < ny < 0.95):
        ang += math.pi
        nx, ny = x + math.cos(ang) * step, y + math.sin(ang) * step * 1.6
      x, y = min(0.98, max(0.02, nx)), min(0.98, max(0.02, ny))
    chunk = 12
    return [{'t': 's', 'id': sid, 'c': color, 'w': width, 'o': o, 'p': pts[o:o + chunk]}
            for o in range(0, len(pts), chunk)]

  def next_op(self):
    if not self.pending:
      if self.clear_prob and self.seq and self.rng.random() < self.clear_prob:
        return {'t': 'c'}
      self.pending = self._stroke()
    return self.pending.pop(0)
