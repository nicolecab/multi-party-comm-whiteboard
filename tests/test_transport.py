import json
import os
import socket
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from transport import ReliableMulticast


class Node:
  def __init__(self):
    self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    self.sock.bind(('127.0.0.1', 0))
    self.addr = self.sock.getsockname()
    self.got = []
    self.cv = threading.Condition()
    self.tr = ReliableMulticast(self.sock, self._recv)

  def _recv(self, session, src, body):
    with self.cv:
      self.got.append((session, src, body))
      self.cv.notify_all()

  def wait_for(self, n, timeout=30):
    end = time.time() + timeout
    with self.cv:
      while len(self.got) < n and time.time() < end:
        self.cv.wait(0.1)
      return list(self.got)


class Raw:
  def __init__(self):
    self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    self.sock.bind(('127.0.0.1', 0))
    self.sock.settimeout(2)
    self.addr = self.sock.getsockname()

  def data(self, to, session, src, q, body):
    self.sock.sendto(json.dumps({'s': session, 'f': src, 'k': 'D', 'q': q, 'b': body}).encode(), to)

  def recv(self, kind, timeout=3):
    end = time.time() + timeout
    while time.time() < end:
      try:
        pkt = json.loads(self.sock.recv(65535).decode())
      except socket.timeout:
        break
      if pkt.get('k') == kind:
        return pkt
    return None


def make_group(n):
  nodes = [Node() for _ in range(n)]
  return nodes, [nd.addr for nd in nodes]


def wait_until(cond, timeout=30):
  end = time.time() + timeout
  while not cond() and time.time() < end:
    time.sleep(0.05)
  return cond()


class TransportTest(unittest.TestCase):
  def test_fifo_exactly_once_under_heavy_loss_and_jitter(self):
    nodes, addrs = make_group(3)
    for i, nd in enumerate(nodes):
      nd.tr.start_session(1, i, addrs, jitter_ms=40, loss=0.3)
    K = 300
    for k in range(K):
      for i, nd in enumerate(nodes):
        nd.tr.broadcast({'from': i, 'k': k})
    for i, nd in enumerate(nodes):
      got = nd.wait_for(2 * K)
      self.assertEqual(len(got), 2 * K, 'nó %d recebeu %d de %d' % (i, len(got), 2 * K))
      for src in range(3):
        if src != i:
          self.assertEqual([b['k'] for (_, s, b) in got if s == src], list(range(K)), 'FIFO/duplicata de %d em %d' % (src, i))
    self.assertGreater(sum(nd.tr.stats['nacks_sent'] for nd in nodes), 0)
    self.assertGreater(sum(nd.tr.stats['nack_retransmitted'] for nd in nodes), 0)
    self.assertGreater(sum(nd.tr.stats['out_of_order'] for nd in nodes), 0)
    self.assertTrue(wait_until(lambda: sum(nd.tr.unacked_count() for nd in nodes) == 0))

  def test_gap_triggers_nack_and_holds_back_later_messages(self):
    node, raw = Node(), Raw()
    self.addCleanup(raw.sock.close)
    addrs = [raw.addr, node.addr]
    node.tr.start_session(3, 1, addrs)
    raw.data(node.addr, 3, 0, 1, 'm1')
    self.assertEqual(raw.recv('A')['a'], 1)
    raw.data(node.addr, 3, 0, 3, 'm3')
    raw.data(node.addr, 3, 0, 4, 'm4')
    nack = raw.recv('N')
    self.assertEqual(nack['m'], [2])
    time.sleep(0.2)
    self.assertEqual([b for (_, _, b) in node.got], ['m1'], 'm3/m4 não podem ser entregues antes de m2')
    nack = raw.recv('N', timeout=2)
    self.assertIsNotNone(nack, 'NACK deve ser repetido enquanto a lacuna persistir')
    self.assertEqual(nack['m'], [2])
    raw.data(node.addr, 3, 0, 2, 'm2')
    self.assertEqual([b for (_, _, b) in node.wait_for(4)], ['m1', 'm2', 'm3', 'm4'])
    ack = raw.recv('A')
    while ack is not None and ack['a'] < 4:
      ack = raw.recv('A')
    self.assertEqual(ack['a'], 4)

  def test_nack_is_answered_from_history_buffer(self):
    node, raw = Node(), Raw()
    self.addCleanup(raw.sock.close)
    addrs = [node.addr, raw.addr]
    node.tr.start_session(4, 0, addrs)
    for k in range(5):
      node.tr.broadcast({'k': k})
    seen = set()
    for _ in range(5):
      seen.add(raw.recv('D')['q'])
    self.assertEqual(seen, {1, 2, 3, 4, 5})
    self.assertEqual(node.tr.unacked_count(), 5, 'sem ACK, tudo fica no buffer de histórico')
    raw.sock.sendto(json.dumps({'s': 4, 'f': 1, 'k': 'N', 'm': [2, 4]}).encode(), node.addr)
    self.assertTrue(wait_until(lambda: node.tr.stats['nack_retransmitted'] == 2, timeout=2))
    resent = set()
    for _ in range(20):
      pkt = raw.recv('D', timeout=0.3)
      if pkt is None:
        break
      resent.add(pkt['q'])
      if {2, 4} <= resent:
        break
    self.assertTrue({2, 4} <= resent)
    raw.sock.sendto(json.dumps({'s': 4, 'f': 1, 'k': 'A', 'a': 3}).encode(), node.addr)
    self.assertTrue(wait_until(lambda: node.tr.unacked_count() == 2))
    raw.sock.sendto(json.dumps({'s': 4, 'f': 1, 'k': 'A', 'a': 5}).encode(), node.addr)
    self.assertTrue(wait_until(lambda: node.tr.unacked_count() == 0))

  def test_history_kept_until_every_member_acks(self):
    nodes, addrs = make_group(3)
    nodes[0].tr.start_session(9, 0, addrs)
    nodes[1].tr.start_session(9, 1, addrs)
    for k in range(20):
      nodes[0].tr.broadcast({'k': k})
    nodes[1].wait_for(20)
    time.sleep(0.3)
    self.assertEqual(nodes[0].tr.unacked_count(), 20, 'o nó 2 ainda não confirmou nada')
    nodes[2].tr.start_session(9, 2, addrs)
    self.assertEqual([b['k'] for (_, _, b) in nodes[2].wait_for(20)], list(range(20)))
    self.assertTrue(wait_until(lambda: nodes[0].tr.unacked_count() == 0))

  def test_tail_loss_recovered_by_timeout(self):
    nodes, addrs = make_group(2)
    for i, nd in enumerate(nodes):
      nd.tr.start_session(2, i, addrs)
    nodes[0].tr.net.configure(loss=1.0)
    nodes[0].tr.broadcast({'k': 'último'})
    time.sleep(0.4)
    self.assertEqual(nodes[1].got, [])
    nodes[0].tr.net.configure(loss=0.0)
    self.assertEqual([b for (_, _, b) in nodes[1].wait_for(1)], [{'k': 'último'}])
    self.assertGreater(nodes[0].tr.stats['retransmitted'], 0)

  def test_late_starter_gets_buffered_messages(self):
    nodes, addrs = make_group(2)
    nodes[0].tr.start_session(7, 0, addrs)
    for k in range(50):
      nodes[0].tr.broadcast({'k': k})
    time.sleep(0.5)
    self.assertEqual(nodes[1].got, [])
    nodes[1].tr.start_session(7, 1, addrs)
    got = nodes[1].wait_for(50)
    self.assertEqual([b['k'] for (_, _, b) in got], list(range(50)))
    self.assertTrue(all(s == 7 for (s, _, _) in got))

  def test_old_session_packets_are_ignored(self):
    nodes, addrs = make_group(2)
    for i, nd in enumerate(nodes):
      nd.tr.start_session(5, i, addrs)
    nodes[0].tr.broadcast({'k': 'novo'})
    nodes[1].wait_for(1)
    stale = json.dumps({'s': 4, 'f': 0, 'k': 'D', 'q': 2, 'b': {'k': 'velho'}}).encode()
    nodes[0].sock.sendto(stale, addrs[1])
    time.sleep(0.3)
    self.assertEqual([b['k'] for (_, _, b) in nodes[1].got], ['novo'])

  def test_duplicates_and_garbage_are_harmless(self):
    nodes, addrs = make_group(2)
    for i, nd in enumerate(nodes):
      nd.tr.start_session(1, i, addrs)
    raw = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    pkt = json.dumps({'s': 1, 'f': 0, 'k': 'D', 'q': 1, 'b': {'k': 0}}).encode()
    for junk in [b'\x00\xff\xfe', b'{nao e json', b'[]', b'{"s":"x","f":0}', b'{"s":1,"f":99,"k":"D","q":1}',
                 b'{"s":1,"f":0,"k":"D","q":-3}', b'{"s":1,"f":0,"k":"A","a":"x"}', b'{"s":1,"f":0,"k":"N","m":"x"}',
                 b'{"s":1,"f":0,"k":"N","m":[1,"a",null]}', b'{"s":1,"f":1,"k":"D","q":1}', pkt, pkt, pkt]:
      raw.sendto(junk, addrs[1])
    raw.close()
    time.sleep(0.5)
    self.assertEqual([b for (_, _, b) in nodes[1].got], [{'k': 0}], 'o mesmo datagrama 3x deve ser entregue 1x')
    self.assertEqual(nodes[1].tr.stats['duplicates'], 2)
    nodes[1].tr.broadcast({'k': 'ok'})
    self.assertEqual([b for (_, _, b) in nodes[0].wait_for(1)], [{'k': 'ok'}])

  def test_concurrent_senders_threads(self):
    nodes, addrs = make_group(3)
    for i, nd in enumerate(nodes):
      nd.tr.start_session(1, i, addrs, jitter_ms=10, loss=0.1)
    def worker(t):
      for k in range(200):
        nodes[0].tr.broadcast({'t': t, 'k': k})
    ths = [threading.Thread(target=worker, args=(t,)) for t in range(4)]
    for th in ths:
      th.start()
    for th in ths:
      th.join()
    for nd in nodes[1:]:
      got = nd.wait_for(800)
      self.assertEqual(len(got), 800)
      for t in range(4):
        self.assertEqual([b['k'] for (_, _, b) in got if b['t'] == t], list(range(200)))
    self.assertEqual([b for (_, _, b) in nodes[1].got], [b for (_, _, b) in nodes[2].got],
                     'mesmo remetente, mesma sequência em todos os receptores')

  def test_abort_stops_retransmissions(self):
    nodes, addrs = make_group(2)
    nodes[0].tr.start_session(6, 0, addrs)
    for k in range(10):
      nodes[0].tr.broadcast({'k': k})
    self.assertEqual(nodes[0].tr.unacked_count(), 10)
    nodes[0].tr.abort_session()
    self.assertEqual(nodes[0].tr.unacked_count(), 0)
    before = nodes[0].tr.stats['retransmitted']
    time.sleep(0.6)
    self.assertEqual(nodes[0].tr.stats['retransmitted'], before)
    nodes[0].tr.broadcast({'k': 'depois'})
    self.assertEqual(nodes[0].tr.unacked_count(), 0)


if __name__ == '__main__':
  unittest.main()
