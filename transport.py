import heapq
import json
import random
import threading
import time

from constMP import RTO_MIN, MAX_UDP_PAYLOAD


class NetEm:

  def __init__(self, sock):
    self.sock = sock
    self.delay = 0.0
    self.jitter = 0.0
    self.loss = 0.0
    self.heap = []
    self.cv = threading.Condition()
    self.dropped = 0
    threading.Thread(target=self._run, daemon=True, name='netem').start()

  def configure(self, delay_ms=0, jitter_ms=0, loss=0.0):
    self.delay, self.jitter, self.loss = delay_ms / 1000.0, jitter_ms / 1000.0, float(loss)

  def sendto(self, data, addr):
    if self.loss and random.random() < self.loss:
      self.dropped += 1
      return
    d = self.delay + (random.random() * self.jitter if self.jitter else 0.0)
    if d <= 0:
      self._raw(data, addr)
      return
    with self.cv:
      heapq.heappush(self.heap, (time.monotonic() + d, id(data), data, addr))
      self.cv.notify()

  def _raw(self, data, addr):
    try:
      self.sock.sendto(data, addr)
    except OSError as e:
      print('[netem] erro ao enviar para %s: %s' % (addr, e))

  def _run(self):
    while True:
      with self.cv:
        while not self.heap or self.heap[0][0] > time.monotonic():
          self.cv.wait(None if not self.heap else self.heap[0][0] - time.monotonic())
        _, _, data, addr = heapq.heappop(self.heap)
      self._raw(data, addr)


class _In:
  __slots__ = ('expected', 'buffer', 'nacked')

  def __init__(self):
    self.expected = 1
    self.buffer = {}
    self.nacked = {}


class ReliableMulticast:

  def __init__(self, sock, on_receive):
    self.sock = sock
    self.on_receive = on_receive
    self.net = NetEm(sock)
    self.lock = threading.Lock()
    self.hlock = threading.Lock()
    self.session = None
    self.me = None
    self.addrs = []
    self.dests = []
    self.next = 1
    self.history = {}
    self.acked = {}
    self.inp = {}
    self.future = []
    self.rto = RTO_MIN
    self.stats = {'sent': 0, 'datagrams': 0, 'retransmitted': 0, 'nacks_sent': 0, 'nack_retransmitted': 0,
                  'received': 0, 'duplicates': 0, 'out_of_order': 0, 'acks': 0}
    threading.Thread(target=self._recv_loop, daemon=True, name='udp-recv').start()
    threading.Thread(target=self._timer_loop, daemon=True, name='udp-timer').start()

  def start_session(self, session, me, addrs, delay_ms=0, jitter_ms=0, loss=0.0):
    self.net.configure(delay_ms, jitter_ms, loss)
    rtt = 2 * (delay_ms + jitter_ms) / 1000.0
    with self.lock:
      self.session, self.me, self.addrs = session, me, [tuple(a) for a in addrs]
      self.dests = [i for i in range(len(addrs)) if i != me]
      self.next, self.history = 1, {}
      self.acked = {i: 0 for i in self.dests}
      self.inp = {i: _In() for i in self.dests}
      self.rto = max(RTO_MIN, rtt + 0.05)
      for k in self.stats:
        self.stats[k] = 0
      pending, self.future = [p for p in self.future if p['s'] == session], []
    for pkt in pending:
      self._handle(pkt)

  def abort_session(self):
    with self.lock:
      self.dests, self.history, self.acked, self.inp = [], {}, {}, {}

  def broadcast(self, body):
    with self.lock:
      if not self.dests:
        return
      seq, self.next = self.next, self.next + 1
      data = self._encode({'k': 'D', 'q': seq, 'b': body})
      if len(data) > MAX_UDP_PAYLOAD:
        raise ValueError('mensagem grande demais para um datagrama (%d bytes)' % len(data))
      self.history[seq] = [data, time.monotonic(), self.rto, 0]
      out = [self.addrs[d] for d in self.dests]
      self.stats['sent'] += 1
      self.stats['datagrams'] += len(out)
    for addr in out:
      self.net.sendto(data, addr)

  def unacked_count(self):
    with self.lock:
      return len(self.history)

  def _encode(self, pkt):
    pkt['s'], pkt['f'] = self.session, self.me
    return json.dumps(pkt, separators=(',', ':')).encode()

  def _missing(self, i, upto, now):
    miss = []
    for q in range(i.expected, upto):
      if q not in i.buffer and now - i.nacked.get(q, -1e9) > self.rto:
        i.nacked[q] = now
        miss.append(q)
        if len(miss) >= 256:
          break
    return miss

  def _timer_loop(self):
    while True:
      time.sleep(0.05)
      now, todo = time.monotonic(), []
      with self.lock:
        for seq, item in self.history.items():
          if now - item[1] > item[2]:
            item[1] = now
            item[3] += 1
            if item[3] >= 3:
              item[2] = min(item[2] * 2, 3.0)
            for d in self.dests:
              if self.acked[d] < seq:
                todo.append((item[0], self.addrs[d]))
        self.stats['retransmitted'] += len(todo)
        for src, i in self.inp.items():
          if i.buffer:
            miss = self._missing(i, max(i.buffer), now)
            if miss:
              self.stats['nacks_sent'] += 1
              todo.append((self._encode({'k': 'N', 'm': miss}), self.addrs[src]))
      for data, addr in todo:
        self.net.sendto(data, addr)

  def _recv_loop(self):
    while True:
      try:
        data, _ = self.sock.recvfrom(65535)
        pkt = json.loads(data.decode())
        if not isinstance(pkt, dict) or not isinstance(pkt.get('s'), int) or not isinstance(pkt.get('f'), int):
          continue
      except (ValueError, UnicodeDecodeError):
        continue
      except OSError:
        return
      self._handle(pkt)

  def _handle(self, pkt):
    with self.hlock:
      self._handle_locked(pkt)

  def _handle_locked(self, pkt):
    deliver, out = [], []
    with self.lock:
      if self.session is None or pkt['s'] > self.session:
        if len(self.future) < 100000:
          self.future.append(pkt)
        return
      if pkt['s'] < self.session:
        return
      src, sess, kind = pkt['f'], self.session, pkt.get('k')
      if src not in self.acked:
        return
      if kind == 'A':
        a = pkt.get('a')
        if isinstance(a, int) and a > self.acked[src]:
          self.acked[src] = a
          stable = min(self.acked.values())
          for q in [q for q in self.history if q <= stable]:
            del self.history[q]
        return
      if kind == 'N':
        m = pkt.get('m')
        if isinstance(m, list):
          for q in m[:256]:
            item = self.history.get(q) if isinstance(q, int) else None
            if item is not None and self.acked[src] < q:
              out.append((item[0], self.addrs[src]))
          self.stats['nack_retransmitted'] += len(out)
      elif kind == 'D':
        i, q = self.inp[src], pkt.get('q')
        if not isinstance(q, int) or q < 1:
          return
        self.stats['received'] += 1
        if q < i.expected or q in i.buffer:
          self.stats['duplicates'] += 1
        else:
          i.buffer[q] = pkt.get('b')
          if q != i.expected:
            self.stats['out_of_order'] += 1
          while i.expected in i.buffer:
            deliver.append(i.buffer.pop(i.expected))
            i.nacked.pop(i.expected, None)
            i.expected += 1
          if i.buffer:
            miss = self._missing(i, max(i.buffer), time.monotonic())
            if miss:
              self.stats['nacks_sent'] += 1
              out.append((self._encode({'k': 'N', 'm': miss}), self.addrs[src]))
        out.append((self._encode({'k': 'A', 'a': i.expected - 1}), self.addrs[src]))
        self.stats['acks'] += 1
    for data, addr in out:
      self.net.sendto(data, addr)
    for body in deliver:
      self.on_receive(sess, src, body)
