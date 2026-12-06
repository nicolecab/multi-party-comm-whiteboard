import json
import os
import socket
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from transport import ReliableTransport


class Node:
  def __init__(self):
    self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    self.sock.bind(('127.0.0.1', 0))
    self.addr = self.sock.getsockname()
    self.got = []
    self.cv = threading.Condition()
    self.tr = ReliableTransport(self.sock, self._recv)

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


def make_group(n):
  nodes = [Node() for _ in range(n)]
  return nodes, [nd.addr for nd in nodes]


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
    self.assertGreater(sum(nd.tr.stats['retransmitted'] for nd in nodes), 0)
    end = time.time() + 30
    while sum(nd.tr.unacked_count() for nd in nodes) and time.time() < end:
      time.sleep(0.1)
    self.assertEqual(sum(nd.tr.unacked_count() for nd in nodes), 0)

  def test_late_starter_gets_buffered_messages(self):
    nodes, addrs = make_group(2)
    nodes[0].tr.start_session(7, 0, addrs)
    for k in range(50):
      nodes[0].tr.send(1, {'k': k})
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
    nodes[0].tr.send(1, {'k': 'novo'})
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
                 b'{"s":1,"f":0,"k":"D","q":-3}', b'{"s":1,"f":0,"k":"A","a":"x"}', pkt, pkt, pkt]:
      raw.sendto(junk, addrs[1])
    raw.close()
    time.sleep(0.5)
    self.assertEqual([b for (_, _, b) in nodes[1].got], [{'k': 0}], 'o mesmo datagrama 3x deve ser entregue 1x')
    self.assertEqual(nodes[1].tr.stats['duplicates'], 2)
    nodes[1].tr.send(0, {'k': 'ok'})
    self.assertEqual([b for (_, _, b) in nodes[0].wait_for(1)], [{'k': 'ok'}])

  def test_concurrent_senders_threads(self):
    nodes, addrs = make_group(2)
    for i, nd in enumerate(nodes):
      nd.tr.start_session(1, i, addrs, jitter_ms=10)
    def worker(t):
      for k in range(200):
        nodes[0].tr.send(1, {'t': t, 'k': k})
    ths = [threading.Thread(target=worker, args=(t,)) for t in range(4)]
    for th in ths:
      th.start()
    for th in ths:
      th.join()
    got = nodes[1].wait_for(800)
    self.assertEqual(len(got), 800)
    for t in range(4):
      self.assertEqual([b['k'] for (_, _, b) in got if b['t'] == t], list(range(200)))


if __name__ == '__main__':
  unittest.main()
