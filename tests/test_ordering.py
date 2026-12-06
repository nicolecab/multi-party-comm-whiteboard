import os
import random
import sys
import unittest
from collections import deque

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import ordering


class SimNet:
  def __init__(self, n, policy_cls, rng):
    self.n, self.rng = n, rng
    self.chan = {(i, j): deque() for i in range(n) for j in range(n) if i != j}
    self.delivered = [[] for _ in range(n)]
    self.procs = []
    for i in range(n):
      tr = _FakeTransport(self, i)
      self.procs.append(policy_cls(tr, i, n, self._deliver_fn(i)))

  def _deliver_fn(self, i):
    return lambda src, body, ts: self.delivered[i].append(body['id'])

  def step(self):
    busy = [k for k, q in self.chan.items() if q]
    if not busy:
      return False
    i, j = self.rng.choice(busy)
    self.procs[j].on_receive(i, self.chan[(i, j)].popleft())
    return True

  def drain(self):
    while self.step():
      pass


class _FakeTransport:
  def __init__(self, net, me):
    self.net, self.me = net, me

  def broadcast(self, body):
    for j in range(self.net.n):
      if j != self.me:
        self.net.chan[(self.me, j)].append(body)


def run(policy_cls, seed, n=4, per_proc=25, send_prob=0.3):
  rng = random.Random(seed)
  net = SimNet(n, policy_cls, rng)
  sent = [0] * n
  causal = {}
  while any(s < per_proc for s in sent):
    if rng.random() < send_prob or not net.step():
      i = rng.choice([k for k in range(n) if sent[k] < per_proc])
      mid = '%d:%d' % (i, sent[i])
      causal[mid] = list(net.delivered[i])
      net.procs[i].multicast({'id': mid})
      sent[i] += 1
  net.drain()
  return net, causal


class TotalOrderingTest(unittest.TestCase):
  SEEDS = range(300)

  def test_agreement_total_order_fifo_causality_liveness(self):
    for seed in self.SEEDS:
      n = 2 + seed % 5
      net, causal = run(ordering.TotalOrdering, seed, n=n)
      ref = net.delivered[0]
      with self.subTest(seed=seed, n=n):
        self.assertEqual(len(ref), n * 25, 'faltaram entregas (vivacidade)')
        self.assertEqual(len(set(ref)), len(ref), 'entrega duplicada')
        for i in range(1, n):
          self.assertEqual(net.delivered[i], ref, 'ordem diferente no processo %d' % i)
        pos = {m: k for k, m in enumerate(ref)}
        for p in range(n):
          mine = [pos['%d:%d' % (p, k)] for k in range(25)]
          self.assertEqual(mine, sorted(mine), 'FIFO violado para a origem %d' % p)
        for m, before in causal.items():
          for b in before:
            self.assertLess(pos[b], pos[m], 'causalidade violada: %s entregue antes do envio de %s' % (b, m))
        for proc in net.procs:
          self.assertEqual(proc.pending(), 0)

  def test_single_process_group(self):
    net, _ = run(ordering.TotalOrdering, 1, n=1)
    self.assertEqual(len(net.delivered[0]), 25)

  def test_implicit_acks_save_messages(self):
    net, _ = run(ordering.TotalOrdering, 42, n=4, per_proc=200, send_prob=0.6)
    saved = sum(p.stats['acks_saved'] for p in net.procs)
    sent = sum(p.stats['acks_sent'] for p in net.procs)
    self.assertGreater(saved, 0)
    self.assertLess(sent, 4 * 3 * 200, 'deveria enviar menos que um ACK por mensagem recebida')

  def test_no_ordering_diverges(self):
    diverged = 0
    for seed in range(50):
      net, _ = run(ordering.NoOrdering, seed, n=4)
      self.assertEqual(sorted(net.delivered[0]), sorted(net.delivered[1]))
      diverged += any(net.delivered[i] != net.delivered[0] for i in range(1, 4))
    self.assertGreater(diverged, 45)


if __name__ == '__main__':
  unittest.main()
