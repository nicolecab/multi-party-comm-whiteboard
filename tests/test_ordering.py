import os
import random
import sys
import unittest
from collections import deque

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import ordering


class SimNet:
  def __init__(self, n, policy_cls, rng, on_deliver=None):
    self.n, self.rng = n, rng
    self.chan = {(i, j): deque() for i in range(n) for j in range(n) if i != j}
    self.delivered = [[] for _ in range(n)]
    self.sent_log = []
    self.on_deliver = on_deliver
    self.crashed = set()
    self.procs = []
    for i in range(n):
      tr = _FakeTransport(self, i)
      self.procs.append(policy_cls(tr, i, n, self._deliver_fn(i)))

  def _deliver_fn(self, i):
    def deliver(src, body, ts):
      if self.on_deliver:
        self.on_deliver(self, i, src, body, ts)
      self.delivered[i].append(body['id'])
    return deliver

  def step(self):
    busy = [k for k, q in self.chan.items() if q and k[1] not in self.crashed]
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
    self.reach = None

  def broadcast(self, body):
    self.net.sent_log.append((self.me, dict(body)))
    if self.me in self.net.crashed:
      return
    dests = [j for j in range(self.net.n) if j != self.me]
    if self.reach is not None:
      dests = dests[:self.reach]
      self.net.crashed.add(self.me)
    for j in dests:
      self.net.chan[(self.me, j)].append(body)


def run(policy_cls, seed, n=4, per_proc=25, send_prob=0.3, on_deliver=None, crash=None):
  rng = random.Random(seed)
  net = SimNet(n, policy_cls, rng, on_deliver)
  sent = [0] * n
  causal = {}
  while any(s < per_proc for s in sent):
    alive = [k for k in range(n) if sent[k] < per_proc and k not in net.crashed]
    if not alive:
      break
    if rng.random() < send_prob or not net.step():
      i = rng.choice(alive)
      if crash and crash[0] == i and crash[1] == sent[i]:
        net.procs[i].transport.reach = crash[2]
      mid = '%d:%d' % (i, sent[i])
      causal[mid] = list(net.delivered[i])
      net.procs[i].multicast({'id': mid})
      sent[i] += 1
  net.drain()
  return net, causal


TOTAL_POLICIES = [ordering.LamportOrdering, ordering.TotalOrdering]


class TotalOrderingTest(unittest.TestCase):
  SEEDS = range(300)

  def test_agreement_total_order_fifo_causality_liveness(self):
    for cls in TOTAL_POLICIES:
      for seed in self.SEEDS:
        n = 2 + seed % 5
        net, causal = run(cls, seed, n=n)
        ref = net.delivered[0]
        with self.subTest(policy=cls.name, seed=seed, n=n):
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

  def test_delivery_order_is_timestamp_order(self):
    for cls in TOTAL_POLICIES:
      for seed in range(100):
        stamps = [[] for _ in range(4)]
        run(cls, seed, n=4, on_deliver=lambda net, i, src, body, ts: stamps[i].append(ts))
        with self.subTest(policy=cls.name, seed=seed):
          self.assertEqual(stamps[0], sorted(stamps[0]))
          self.assertEqual(len(set(stamps[0])), len(stamps[0]), 'timestamps (L, id) devem ser únicos')

  def test_single_process_group(self):
    for cls in TOTAL_POLICIES:
      net, _ = run(cls, 1, n=1)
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


class LamportSpecTest(unittest.TestCase):

  def test_delivery_condition_holds_at_every_delivery(self):
    checked = [0]

    def oracle(net, i, src, body, ts):
      q = net.procs[i].queue
      data = [(e[0], e[1]) for e in q if e[2] == 'D']
      self.assertFalse([d for d in data if d < ts], 'condição (a): %s entregue com mensagem menor ainda na fila' % (ts,))
      for k in range(net.n):
        self.assertTrue(any(e[1] == k and e[0] > ts[0] for e in q),
                        'condição (b): nenhuma mensagem de P%d com timestamp > %d na fila de P%d' % (k, ts[0], i))
      checked[0] += 1

    for seed in range(200):
      n = 2 + seed % 5
      with self.subTest(seed=seed, n=n):
        run(ordering.LamportOrdering, seed, n=n, on_deliver=oracle)
    self.assertGreater(checked[0], 200 * 2 * 25)

  def test_every_message_is_acked_by_every_process_with_larger_timestamp(self):
    for seed in range(50):
      n = 2 + seed % 5
      net, _ = run(ordering.LamportOrdering, seed, n=n)
      data = {(m['ts'], src) for (src, m) in net.sent_log if m['k'] == 'D'}
      acks = [(src, m) for (src, m) in net.sent_log if m['k'] == 'A']
      with self.subTest(seed=seed, n=n):
        self.assertEqual(len(data), n * 25)
        self.assertEqual(len(acks), n * len(data), 'cada processo confirma cada mensagem (inclusive as próprias)')
        by_msg = {}
        for src, m in acks:
          of = tuple(m['of'])
          self.assertIn(of, data)
          self.assertGreater(m['ts'], of[0], 'ACK deve ter timestamp maior que a mensagem confirmada')
          by_msg.setdefault(of, []).append(src)
        for of, who in by_msg.items():
          self.assertEqual(sorted(who), list(range(n)))
        self.assertEqual(sum(p.stats['acks_sent'] for p in net.procs), len(acks))

  def test_ack_overtaking_its_message_is_not_lost(self):
    delivered = [[] for _ in range(3)]
    sent = [[] for _ in range(3)]

    class T:
      def __init__(self, me):
        self.me = me

      def broadcast(self, body):
        sent[self.me].append(body)

    procs = [ordering.LamportOrdering(T(i), i, 3, lambda s, b, ts, i=i: delivered[i].append(b)) for i in range(3)]
    procs[0].multicast('m')
    m = sent[0][0]
    procs[2].on_receive(0, m)
    ack2 = sent[2][-1]
    procs[1].on_receive(2, ack2)
    self.assertEqual(procs[1].queue[0][2], 'A')
    procs[1].on_receive(0, m)
    procs[1].on_receive(0, sent[0][1])
    self.assertEqual(delivered[1], ['m'], 'o ACK de P2 chegou antes de m e ainda deve contar como evidência')
    self.assertEqual(procs[1].pending(), 0)

  def test_waits_for_every_process_and_reports_who(self):
    sent = [[] for _ in range(3)]
    delivered = []

    class T:
      def __init__(self, me):
        self.me = me

      def broadcast(self, body):
        sent[self.me].append(body)

    procs = [ordering.LamportOrdering(T(i), i, 3, lambda s, b, ts: delivered.append(b) if i == 1 else None)
             for i in range(3)]
    procs[0].multicast('m')
    procs[1].on_receive(0, sent[0][0])
    procs[1].on_receive(0, sent[0][1])
    self.assertEqual(procs[1].pending(), 1)
    self.assertEqual(procs[1].blocked_by(), [2])
    procs[2].on_receive(0, sent[0][0])
    procs[1].on_receive(2, sent[2][0])
    self.assertEqual(procs[1].pending(), 0)
    self.assertEqual(procs[1].blocked_by(), [])

  def test_queue_does_not_grow_without_bound(self):
    net, _ = run(ordering.LamportOrdering, 7, n=5, per_proc=400, send_prob=0.5)
    for p in net.procs:
      self.assertEqual(p.pending(), 0)
      self.assertLessEqual(len(p.queue), p.n, 'só deve sobrar no máximo um ACK por processo')

  def test_ignores_malformed_messages(self):
    sent = []

    class T:
      def broadcast(self, body):
        sent.append(body)

    got = []
    p = ordering.LamportOrdering(T(), 0, 2, lambda s, b, ts: got.append(b))
    for junk in [None, 'x', {}, {'k': 'D'}, {'k': 'D', 'ts': 'a'}, {'k': 'Z', 'ts': 3}]:
      p.on_receive(1, junk)
    p.on_receive(7, {'k': 'D', 'ts': 1, 'b': 'fora do grupo'})
    self.assertEqual((got, sent, p.queue), ([], [], []))

  def test_sender_crash_mid_multicast_never_breaks_agreement(self):
    for seed in range(300):
      n = 3 + seed % 4
      crasher = seed % n
      net, _ = run(ordering.LamportOrdering, seed, n=n, crash=(crasher, 5 + seed % 10, seed % (n - 1)))
      alive = [i for i in range(n) if i != crasher]
      seqs = sorted((net.delivered[i] for i in alive), key=len)
      with self.subTest(seed=seed, n=n, crasher=crasher):
        for a, b in zip(seqs, seqs[1:]):
          self.assertEqual(b[:len(a)], a, 'sequências entregues devem ser prefixos umas das outras')


if __name__ == '__main__':
  unittest.main()
