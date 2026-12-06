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


class _Out:
  __slots__ = ('next', 'unacked')

  def __init__(self):
    self.next = 1
    self.unacked = {}


class _In:
  __slots__ = ('expected', 'buffer')

  def __init__(self):
    self.expected = 1
    self.buffer = {}


class ReliableTransport:

  def __init__(self, sock, on_receive):
    self.sock = sock
    self.on_receive = on_receive
    self.net = NetEm(sock)
    self.lock = threading.Lock()
    self.hlock = threading.Lock()
    self.session = None
    self.me = None
    self.addrs = []
    self.out = {}
    self.inp = {}
    self.future = []
    self.rto = RTO_MIN
    self.stats = {'sent': 0, 'retransmitted': 0, 'received': 0, 'duplicates': 0, 'acks': 0}
    threading.Thread(target=self._recv_loop, daemon=True, name='udp-recv').start()
    threading.Thread(target=self._retx_loop, daemon=True, name='udp-retx').start()

  def start_session(self, session, me, addrs, delay_ms=0, jitter_ms=0, loss=0.0):
    self.net.configure(delay_ms, jitter_ms, loss)
    rtt = 2 * (delay_ms + jitter_ms) / 1000.0
    with self.lock:
      self.session, self.me, self.addrs = session, me, [tuple(a) for a in addrs]
      self.out = {i: _Out() for i in range(len(addrs)) if i != me}
      self.inp = {i: _In() for i in range(len(addrs)) if i != me}
      self.rto = max(RTO_MIN, rtt + 0.05)
      for k in self.stats:
        self.stats[k] = 0
      pending, self.future = [p for p in self.future if p['s'] == session], []
    for pkt in pending:
      self._handle(pkt)

  def abort_session(self):
    with self.lock:
      self.out, self.inp = {}, {}

  def send(self, dest, body):
    with self.lock:
      o = self.out.get(dest)
      if o is None:
        return
      seq, o.next = o.next, o.next + 1
      data = json.dumps({'s': self.session, 'f': self.me, 'k': 'D', 'q': seq, 'b': body},
                        separators=(',', ':')).encode()
      if len(data) > MAX_UDP_PAYLOAD:
        raise ValueError('mensagem grande demais para um datagrama (%d bytes)' % len(data))
      o.unacked[seq] = [data, time.monotonic(), self.rto, 0]
      addr = self.addrs[dest]
      self.stats['sent'] += 1
    self.net.sendto(data, addr)

  def broadcast(self, body):
    for dest in list(self.out):
      self.send(dest, body)

  def unacked_count(self):
    with self.lock:
      return sum(len(o.unacked) for o in self.out.values())

  def _retx_loop(self):
    while True:
      time.sleep(0.05)
      now, todo = time.monotonic(), []
      with self.lock:
        for dest, o in self.out.items():
          for item in o.unacked.values():
            if now - item[1] > item[2]:
              item[1] = now
              item[3] += 1
              if item[3] >= 3:
                item[2] = min(item[2] * 2, 3.0)
              todo.append((item[0], self.addrs[dest]))
        self.stats['retransmitted'] += len(todo)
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
    deliver, ack = [], None
    with self.lock:
      if self.session is None or pkt['s'] > self.session:
        if len(self.future) < 100000:
          self.future.append(pkt)
        return
      if pkt['s'] < self.session:
        return
      src, sess = pkt['f'], self.session
      if pkt.get('k') == 'A':
        o = self.out.get(src)
        a = pkt.get('a')
        if o is not None and isinstance(a, int):
          for q in [q for q in o.unacked if q <= a]:
            del o.unacked[q]
        return
      i = self.inp.get(src)
      q = pkt.get('q')
      if i is None or not isinstance(q, int) or q < 1:
        return
      self.stats['received'] += 1
      if q < i.expected or q in i.buffer:
        self.stats['duplicates'] += 1
      else:
        i.buffer[q] = pkt.get('b')
        while i.expected in i.buffer:
          deliver.append(i.buffer.pop(i.expected))
          i.expected += 1
      ack = (json.dumps({'s': self.session, 'f': self.me, 'k': 'A', 'a': i.expected - 1},
                        separators=(',', ':')).encode(), self.addrs[src])
      self.stats['acks'] += 1
    self.net.sendto(*ack)
    for body in deliver:
      self.on_receive(sess, src, body)
