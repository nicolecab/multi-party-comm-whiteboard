import bisect
import heapq
import threading


class NoOrdering:
  name = 'none'

  def __init__(self, transport, me, n, deliver):
    self.transport, self.me, self.n, self.deliver = transport, me, n, deliver
    self.lock = threading.Lock()
    self.seq = 0
    self.stats = {'data_sent': 0, 'acks_sent': 0}

  def multicast(self, body):
    with self.lock:
      self.seq += 1
      m = {'k': 'D', 'ts': self.seq, 'from': self.me, 'b': body}
      self.stats['data_sent'] += 1
      self.transport.broadcast(m)
      self.deliver(self.me, body, (self.seq, self.me))

  def on_receive(self, src, m):
    if not isinstance(m, dict) or m.get('k') != 'D':
      return
    with self.lock:
      self.deliver(src, m.get('b'), (m.get('ts'), src))

  def pending(self):
    return 0

  def blocked_by(self):
    return []


class TotalOrdering:
  name = 'total'

  def __init__(self, transport, me, n, deliver):
    self.transport, self.me, self.n, self.deliver = transport, me, n, deliver
    self.lock = threading.Lock()
    self.clock = 0
    self.queue = []
    self.last_seen = [(-1, q) for q in range(n)]
    self.last_sent = (-1, me)
    self.stats = {'data_sent': 0, 'acks_sent': 0, 'acks_saved': 0}

  def multicast(self, body):
    with self.lock:
      self.clock += 1
      ts = self.clock
      m = {'k': 'D', 'ts': ts, 'from': self.me, 'b': body}
      self.last_sent = (ts, self.me)
      self.stats['data_sent'] += 1
      self.transport.broadcast(m)
      self._on_message(self.me, m)

  def on_receive(self, src, m):
    if not isinstance(m, dict) or m.get('k') not in ('D', 'A') or not isinstance(m.get('ts'), int):
      return
    with self.lock:
      self._on_message(src, m)

  def _on_message(self, src, m):
    ts = m['ts']
    self.clock = max(self.clock, ts) + 1
    if src != self.me:
      self.last_seen[src] = max(self.last_seen[src], (ts, src))
    if m['k'] == 'D':
      heapq.heappush(self.queue, (ts, src, m.get('b')))
      if src != self.me:
        if self.last_sent < (ts, src):
          self.clock += 1
          self.last_sent = (self.clock, self.me)
          self.stats['acks_sent'] += 1
          self.transport.broadcast({'k': 'A', 'ts': self.clock, 'from': self.me})
        else:
          self.stats['acks_saved'] += 1
    self._try_deliver()

  def _try_deliver(self):
    while self.queue:
      ts, src, body = self.queue[0]
      head = (ts, src)
      for q in range(self.n):
        if q != src and q != self.me and not (self.last_seen[q] > head):
          return
      heapq.heappop(self.queue)
      self.deliver(src, body, head)

  def pending(self):
    return len(self.queue)

  def blocked_by(self):
    try:
      ts, src, _ = self.queue[0]
    except IndexError:
      return []
    head = (ts, src)
    return [q for q in range(self.n) if q not in (src, self.me) and not (self.last_seen[q] > head)]


class LamportOrdering:
  name = 'lamport'

  def __init__(self, transport, me, n, deliver):
    self.transport, self.me, self.n, self.deliver = transport, me, n, deliver
    self.lock = threading.Lock()
    self.clock = 0
    self.queue = []
    self.newest = [None] * n
    self.stats = {'data_sent': 0, 'acks_sent': 0}

  def multicast(self, body):
    with self.lock:
      self.clock += 1
      m = {'k': 'D', 'ts': self.clock, 'b': body}
      self.stats['data_sent'] += 1
      self.transport.broadcast(m)
      self._receive(self.me, m)
      self._try_deliver()

  def on_receive(self, src, m):
    if not isinstance(m, dict) or m.get('k') not in ('D', 'A') or not isinstance(m.get('ts'), int):
      return
    if not 0 <= src < self.n:
      return
    with self.lock:
      self._receive(src, m)
      self._try_deliver()

  def _receive(self, src, m):
    ts = m['ts']
    self.clock = max(self.clock, ts) + 1
    self._enqueue(ts, src, m['k'], m.get('b'))
    if m['k'] == 'D':
      self.clock += 1
      self.stats['acks_sent'] += 1
      self.transport.broadcast({'k': 'A', 'ts': self.clock, 'of': [ts, src]})
      self._enqueue(self.clock, self.me, 'A', None)

  def _enqueue(self, ts, src, kind, body):
    bisect.insort(self.queue, (ts, src, kind, body))
    if self.newest[src] is None or ts > self.newest[src]:
      self.newest[src] = ts

  def _try_deliver(self):
    q, i = self.queue, 0
    while i < len(q):
      ts, src, kind, body = q[i]
      if kind == 'A':
        if self.newest[src] > ts:
          del q[i]
        else:
          i += 1
        continue
      if self._waiting_for(ts):
        return
      del q[i]
      if self.newest[src] == ts:
        self.newest[src] = max((e[0] for e in q if e[1] == src), default=None)
      self.deliver(src, body, (ts, src))

  def _waiting_for(self, ts):
    return [k for k in range(self.n) if self.newest[k] is None or self.newest[k] <= ts]

  def pending(self):
    return sum(1 for e in self.queue if e[2] == 'D')

  def blocked_by(self):
    head = next((e for e in self.queue if e[2] == 'D'), None)
    return self._waiting_for(head[0]) if head else []


POLICIES = {'lamport': LamportOrdering, 'total': TotalOrdering, 'none': NoOrdering}
