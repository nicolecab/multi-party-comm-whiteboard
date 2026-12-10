import os
import socket
import subprocess
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_integration import ROOT, Cluster


def free_port():
  s = socket.socket()
  s.bind(('127.0.0.1', 0))
  p = s.getsockname()[1]
  s.close()
  return p


class FailureTest(Cluster):
  BASE = 25000

  def status(self, i):
    return self.ctrl(i, 'status')['status']

  def coordinator(self, *args, timeout=120):
    out = os.path.join(ROOT, 'results', 'tests')
    cmd = [sys.executable, '-u', 'comparisonServer.py', '--batch', '--groupmngr-port', str(self.BASE),
           '--port', str(free_port()), '--out', out, '--no-images'] + list(args)
    return subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout).stdout

  def test_1_crash_blocks_others_abort_releases_them(self):
    self.start({'ordering': 'lamport', 'mode': 'bots', 'n_ops': 400, 'jitter_ms': 20})
    time.sleep(1.0)
    self.procs[1 + 3].kill()
    self.procs[1 + 3].wait()
    time.sleep(1.5)
    before = [self.status(i) for i in range(3)]
    time.sleep(1.0)
    after = [self.status(i) for i in range(3)]
    for b, a in zip(before, after):
      self.assertIn(a['state'], ('running', 'ending'))
      self.assertEqual(a['delivered'], b['delivered'], 'não deveria entregar nada sem o processo 3')
      self.assertGreater(a['pending'], 0)
      self.assertEqual(a['blocked_by'], [3], 'deveria apontar o processo 3 como bloqueio')
    with self.assertRaises(socket.timeout):
      self.collect(timeout=2)
    for i in range(3):
      r = self.ctrl(i, 'abort')
      self.assertTrue(r['ok'])
      self.assertEqual(r['blocked_by'], [3])
      self.assertEqual(self.status(i)['state'], 'aborted')
      self.assertEqual(self.status(i)['unacked'], 0, 'abort deve parar as retransmissões')

  def test_2_next_session_skips_dead_peer(self):
    out = self.coordinator('--ordering', 'lamport', '--ops', '30', '--jitter', '30', '--timeout', '60')
    self.assertIn('não responde', out)
    self.assertIn('réplicas CONSISTENTES', out)
    self.assertEqual(out.count('Received log from peer'), 3)

  def test_3_coordinator_aborts_when_a_peer_dies_mid_session(self):
    proc = subprocess.Popen([sys.executable, '-u', 'comparisonServer.py', '--batch', '--groupmngr-port', str(self.BASE),
                             '--port', str(free_port()), '--ordering', 'lamport', '--ops', '500', '--timeout', '6',
                             '--no-images', '--out', os.path.join(ROOT, 'results', 'tests')],
                            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    time.sleep(2.0)
    self.procs[1 + 2].kill()
    out = proc.communicate(timeout=60)[0]
    self.assertIn('Timeout', out)
    self.assertIn('faltam os pares [0, 1, 2]', out)
    dead = '127.0.0.1:%d' % self.peers[2]['udp_port']
    self.assertIn('par %s não respondeu' % dead, out)
    self.assertEqual(out.count('esperava pelos processos'), 2)
    self.assertTrue(all(line.endswith('(%s)' % dead) for line in out.splitlines() if 'esperava pelos' in line))
    for i in range(2):
      self.assertEqual(self.status(i)['state'], 'aborted')

  def test_4_stale_session_from_crashed_coordinator(self):
    self.peers = self.peers[:2]
    import test_integration
    old_n, test_integration.N = test_integration.N, 2
    try:
      self.start({'ordering': 'lamport', 'mode': 'interactive'})
    finally:
      test_integration.N = old_n
    self.assertEqual(self.status(0)['state'], 'running')
    out = self.coordinator('--ordering', 'lamport', '--ops', '20', '--timeout', '60')
    self.assertIn('preso na sessão', out)
    self.assertIn('réplicas CONSISTENTES', out)
    self.assertEqual(out.count('Received log from peer'), 2)


if __name__ == '__main__':
  unittest.main()
