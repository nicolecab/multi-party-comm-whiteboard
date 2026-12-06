import os
import random
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import whiteboard as wb


def S(sid, o, p, c='#2f80ed', w=10):
  return {'t': 's', 'id': sid, 'c': c, 'w': w, 'o': o, 'p': p}


class ValidateTest(unittest.TestCase):
  def test_accepts_valid(self):
    self.assertEqual(wb.validate(S('a', 0, [0, 1, 0.5, 0.25])), S('a', 0, [0, 1, 0.5, 0.25]))
    self.assertEqual(wb.validate({'t': 'c', 'lixo': 1}), {'t': 'c'})
    self.assertEqual(wb.validate(S('a', 0, [0.1, 0.1], c='#ABCDEF'))['c'], '#abcdef')

  def test_rejects_malformed(self):
    bad = [None, 'x', 42, [], {}, {'t': 'z'}, {'t': None},
           S('', 0, [0, 0]), S('x' * 65, 0, [0, 0]), S(7, 0, [0, 0]),
           S('a', 0, [0, 0], c='red'), S('a', 0, [0, 0], c='#12345'), S('a', 0, [0, 0], c='#gggggg'),
           S('a', 0, [0, 0], w=0), S('a', 0, [0, 0], w=81), S('a', 0, [0, 0], w='10'), S('a', 0, [0, 0], w=True),
           S('a', 1, [0, 0]), S('a', -2, [0, 0]), S('a', 1.0, [0, 0]), S('a', True, [0, 0]),
           S('a', 0, []), S('a', 0, [0.5]), S('a', 0, [0, 1.5]), S('a', 0, [-0.1, 0]), S('a', 0, ['0', 0]),
           S('a', 0, [0, float('nan')]), S('a', 0, [0, True]), S('a', 0, [0] * (wb.MAX_CHUNK + 2)),
           S('a', wb.MAX_STROKE, [0, 0]), S('a', 0, 'abc'), S('a', 0, None)]
    for op in bad:
      with self.subTest(op=str(op)[:60]):
        self.assertIsNone(wb.validate(op))

  def test_fuzz_never_raises(self):
    rng = random.Random(0)
    vals = [None, True, -1, 0, 1, 2, 0.5, 1e309, float('nan'), '', 'a', '#ffffff', [], [0, 0], [0.1] * 3, {}, {'t': 's'}]
    for _ in range(5000):
      op = {k: rng.choice(vals) for k in rng.sample(['t', 'id', 'c', 'w', 'o', 'p'], rng.randint(0, 6))}
      if rng.random() < 0.5:
        op['t'] = rng.choice(['s', 'c', 'end', 'y'])
      r = wb.validate(op)
      if r is not None and r['t'] == 's':
        self.assertTrue(all(0 <= v <= 1 for v in r['p']))


class BoardTest(unittest.TestCase):
  def ops(self):
    return [S('a', 0, [0.1, 0.1, 0.2, 0.2]), S('b', 0, [0.3, 0.3], c='#eb5757'),
            S('a', 4, [0.3, 0.3]), {'t': 'c'}, S('c', 0, [0.5, 0.5, 0.6, 0.6], c=wb.BG, w=40), S('b', 2, [0.4, 0.4])]

  def apply_all(self, ops):
    b = wb.Board()
    for k, op in enumerate(ops):
      b.apply(k % 3, (k, k % 3), op)
    return b

  def test_same_sequence_same_state(self):
    self.assertEqual(self.apply_all(self.ops()).state_hash(), self.apply_all(self.ops()).state_hash())

  def test_order_changes_state(self):
    o = self.ops()
    swapped = o[:4] + [o[5], o[4]]
    self.assertNotEqual(self.apply_all(o).state_hash(), self.apply_all(swapped).state_hash())

  def test_clear_resets_state(self):
    b = self.apply_all(self.ops())
    self.assertEqual([op.get('id') for op in b.ops], ['c', 'b'])
    fresh = wb.Board()
    fresh.apply(0, (0, 0), S('c', 0, [0.5, 0.5, 0.6, 0.6], c=wb.BG, w=40))
    fresh.apply(0, (1, 0), S('b', 2, [0.4, 0.4]))
    self.assertEqual(b.state_hash(), fresh.state_hash())
    self.assertEqual(len(b.log), 6)

  def test_stroke_continues_after_clear(self):
    b = wb.Board()
    b.apply(0, (1, 0), S('a', 0, [0.1, 0.1, 0.2, 0.2]))
    b.apply(1, (2, 1), {'t': 'c'})
    self.assertTrue(b.apply(0, (3, 0), S('a', 4, [0.3, 0.3])))
    self.assertTrue(b.apply(0, (4, 0), S('a', 6, [0.4, 0.4])))
    self.assertFalse(b.apply(0, (5, 0), S('a', 6, [0.4, 0.4])))

  def test_gap_or_duplicate_chunk_rejected(self):
    b = wb.Board()
    self.assertTrue(b.apply(0, (1, 0), S('a', 0, [0, 0, 0.1, 0.1])))
    self.assertFalse(b.apply(0, (2, 0), S('a', 0, [0, 0, 0.1, 0.1])))
    self.assertFalse(b.apply(0, (3, 0), S('a', 8, [0.2, 0.2])))
    self.assertTrue(b.apply(0, (4, 0), S('a', 4, [0.2, 0.2])))

  def test_empty_hash_stable(self):
    self.assertEqual(wb.Board().state_hash(), self.apply_all([{'t': 'c'}]).state_hash())


class RenderTest(unittest.TestCase):
  def setUp(self):
    try:
      import PIL
    except ImportError:
      self.skipTest('Pillow não instalado')

  def diff_pct(self, a, b):
    from PIL import ImageChops
    m = ImageChops.difference(a, b).convert('L').point(lambda v: 255 if v > 40 else 0)
    return 100.0 * m.histogram()[255] / (m.width * m.height)

  def test_chunked_stroke_equals_whole_stroke(self):
    pts = []
    for k in range(60):
      pts += [round(0.1 + k * 0.013, 4), round(0.5 + 0.3 * ((k % 20) / 20 - 0.5), 4)]
    whole = [S('a', 0, pts, w=22)]
    chunks = [S('a', o, pts[o:o + 12], w=22) for o in range(0, len(pts), 12)]
    self.assertLess(self.diff_pct(wb.render(whole), wb.render(chunks)), 0.05)

  def test_eraser_order_matters(self):
    blue, eraser = S('a', 0, [0.1, 0.5, 0.9, 0.5], w=22), S('e', 0, [0.5, 0.1, 0.5, 0.9], c=wb.BG, w=40)
    self.assertGreater(self.diff_pct(wb.render([blue, eraser]), wb.render([eraser, blue])), 0.05)

  def test_bot_ops_are_valid_and_reproducible(self):
    a, b = wb.Bot(1, 9, seed=3, clear_prob=0.1), wb.Bot(1, 9, seed=3, clear_prob=0.1)
    seq = [a.next_op() for _ in range(500)]
    self.assertEqual(seq, [b.next_op() for _ in range(500)])
    self.assertTrue(all(wb.validate(op) == op for op in seq))
    self.assertNotEqual(seq[:50], [wb.Bot(2, 9, seed=3).next_op() for _ in range(50)])
    board = wb.Board()
    self.assertTrue(all(board.apply(1, (k, 1), op) for k, op in enumerate(seq)))


class MetricsTest(unittest.TestCase):

  def test_inversions(self):
    import comparisonServer as cs
    ref = ['a', 'c#1', 'b', 'c#1', 'd']
    self.assertEqual(cs.inversions(ref, ref), 0)
    self.assertEqual(cs.inversions(ref, ['a', 'c#1', 'c#1', 'b', 'd']), 1)
    self.assertEqual(cs.inversions(list('abcd'), list('dcba')), 6)
    rng = random.Random(1)
    for _ in range(50):
      xs = list(range(40)); ys = xs[:]; rng.shuffle(ys)
      naive = sum(1 for i in range(40) for j in range(i + 1, 40) if ys[i] > ys[j])
      self.assertEqual(cs.inversions(xs, ys), naive)


if __name__ == '__main__':
  unittest.main()
