import http.client
import json
import os
import socket
import subprocess
import sys
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import netutil
import whiteboard as wb

BASE = 23000
N = 4


def http_req(port, method, path, body=None, raw=None, timeout=5):
  c = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
  data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
  c.request(method, path, body=data, headers={'Content-Type': 'application/json'})
  r = c.getresponse()
  out = r.status, r.read()
  c.close()
  return out


def wait_until(cond, timeout=15):
  end = time.time() + timeout
  while not cond() and time.time() < end:
    time.sleep(0.05)
  return cond()


class SSE(threading.Thread):

  def __init__(self, port):
    super().__init__(daemon=True)
    self.port, self.events = port, []

  def run(self):
    c = http.client.HTTPConnection('127.0.0.1', self.port)
    c.request('GET', '/events')
    r = c.getresponse()
    ev = None
    for line in r:
      line = line.decode().rstrip('\n')
      if line.startswith('event: '):
        ev = line[7:]
      elif line.startswith('data: '):
        self.events.append((ev, json.loads(line[6:])))


class Cluster(unittest.TestCase):
  BASE = BASE
  @classmethod
  def setUpClass(cls):
    cls.procs = []
    cls.logdir = os.path.join(ROOT, 'logs', 'tests')
    os.makedirs(cls.logdir, exist_ok=True)

    def spawn(name, argv):
      with open(os.path.join(cls.logdir, name + '.log'), 'w') as log:
        cls.procs.append(subprocess.Popen([sys.executable, '-u'] + argv, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT))
    spawn('groupmngr', ['GroupMngr.py', '--port', str(cls.BASE)])
    time.sleep(0.5)
    for k in range(N):
      spawn('peer%d' % k, ['peerCommunicatorUDP.py', '--ip', '127.0.0.1', '--groupmngr-port', str(cls.BASE),
                           '--udp-port', str(cls.BASE + 100 + k), '--tcp-port', str(cls.BASE + 200 + k), '--http-port', str(cls.BASE + 300 + k)])
    for _ in range(100):
      try:
        if len(netutil.request(('127.0.0.1', cls.BASE), {'op': 'list'}, timeout=1)['peers']) == N:
          break
      except OSError:
        pass
      time.sleep(0.1)
    cls.peers = sorted(netutil.request(('127.0.0.1', cls.BASE), {'op': 'list'})['peers'], key=lambda p: p['udp_port'])
    assert len(cls.peers) == N, 'pares não se registraram'
    cls.report = netutil.listen_tcp(0)
    cls.report_port = cls.report.getsockname()[1]

  @classmethod
  def tearDownClass(cls):
    for p in cls.peers:
      try:
        netutil.request(('127.0.0.1', p['tcp_port']), {'op': 'shutdown'}, timeout=2)
      except OSError:
        pass
    try:
      netutil.request(('127.0.0.1', cls.BASE), {'op': 'stop'}, timeout=2)
    except OSError:
      pass
    time.sleep(0.5)
    for p in cls.procs:
      p.terminate()
      p.wait(5)
    cls.report.close()

  def start(self, cfg, late=None, late_delay=0.0):
    self.session = int(time.time() * 1000)
    members = [{'ipaddr': p['ipaddr'], 'udp_port': p['udp_port']} for p in self.peers]
    def go(i):
      msg = dict(cfg, op='start', session=self.session, id=i, peers=members, report_port=self.report_port)
      r = netutil.request(('127.0.0.1', self.peers[i]['tcp_port']), msg)
      self.assertTrue(r['ok'], r)
    for i in range(N):
      if i != late:
        go(i)
    if late is not None:
      time.sleep(late_delay)
      go(late)

  def ctrl(self, i, op):
    return netutil.request(('127.0.0.1', self.peers[i]['tcp_port']), {'op': op})

  def collect(self, timeout=90):
    logs = {}
    self.report.settimeout(timeout)
    while len(logs) < N:
      conn, _ = self.report.accept()
      with conn:
        rep = netutil.recv_msg(conn)
      if rep['session'] == self.session:
        logs[rep['id']] = rep
    return [logs[i] for i in range(N)]

  def assertConsistent(self, logs, expected_ops=None):
    seqs = [[wb.op_key(s, op) for (s, ts, op) in r['log']] for r in logs]
    for i in range(1, N):
      self.assertEqual(seqs[i], seqs[0], 'par %d entregou em ordem diferente' % i)
    self.assertEqual(len({r['state_hash'] for r in logs}), 1)
    if expected_ops is not None:
      self.assertEqual(len(seqs[0]), expected_ops)
    return seqs[0]


class IntegrationTest(Cluster):
  def test_1_http_rejected_when_idle(self):
    st, body = http_req(self.peers[0]['http_port'], 'POST', '/op', {'t': 'c'})
    self.assertEqual(st, 409)
    self.assertFalse(json.loads(body)['ok'])

  def test_2_bots_lamport_with_loss_jitter_and_late_starter(self):
    self.start({'ordering': 'lamport', 'mode': 'bots', 'n_ops': 60, 'jitter_ms': 60, 'loss': 0.15, 'seed': 5,
                'clear_prob': 0.05}, late=3, late_delay=1.5)
    logs = self.collect()
    self.assertConsistent(logs, expected_ops=N * 61)
    self.assertGreater(sum(r['stats']['nack_retransmitted'] for r in logs), 0)
    self.assertEqual(sum(r['stats']['acks_sent'] for r in logs), N * N * 61)

  def test_3_http_concurrent_users_with_clear(self):
    sse = SSE(self.peers[2]['http_port'])
    sse.start()
    self.start({'ordering': 'lamport', 'mode': 'interactive', 'jitter_ms': 40})
    time.sleep(0.3)
    sent = {i: [] for i in range(N)}

    def user(i):
      port = self.peers[i]['http_port']
      for s in range(6):
        sid = 'u%d-%d' % (i, s)
        pts = [round(0.1 + 0.8 * k / 30, 4) for k in range(30) for _ in (0, 1)]
        for o in range(0, len(pts), 10):
          op = {'t': 's', 'id': sid, 'c': wb.COLORS[i + 1], 'w': 10, 'o': o, 'p': pts[o:o + 10]}
          st, _ = http_req(port, 'POST', '/op', [op])
          self.assertEqual(st, 200)
          sent[i].append(wb.op_key(i, op))
        if i == 1 and s == 3:
          self.assertEqual(http_req(port, 'POST', '/op', {'t': 'c'})[0], 200)
          sent[i].append(wb.op_key(i, {'t': 'c'}))
    ths = [threading.Thread(target=user, args=(i,)) for i in range(N)]
    for t in ths:
      t.start()
    for t in ths:
      t.join()
    for i in range(N):
      self.assertEqual(self.ctrl(i, 'stop')['ok'], True)
    logs = self.collect()
    seq = self.assertConsistent(logs)
    for i in range(N):
      mine = [k for k in seq if k in set(sent[i])]
      self.assertEqual(mine, sent[i])
    wait_until(lambda: sum(1 for (ev, d) in sse.events if ev == 'op' and d['op']['t'] == 'end') >= N)
    evs = sse.events
    start = max(k for k, (ev, d) in enumerate(evs) if ev == 'hello' and d['status']['session'] == self.session)
    ops = [d for (ev, d) in evs[start + 1:] if ev == 'op']
    self.assertEqual([d['n'] for d in ops], list(range(1, len(seq) + 1)), 'eventos faltando ou fora de ordem')
    self.assertEqual([wb.op_key(d['from'], d['op']) for d in ops], seq)
    self.assertEqual(ops[-1]['hash'], logs[2]['state_hash'][:12])

  def test_4_reconnecting_browser_gets_same_state(self):
    self.start({'ordering': 'lamport', 'mode': 'bots', 'n_ops': 40, 'jitter_ms': 30, 'seed': 8})
    logs = self.collect()
    sse = SSE(self.peers[1]['http_port'])
    sse.start()
    self.assertTrue(wait_until(lambda: any(ev == 'hello' for (ev, _) in sse.events)))
    hello = [d for (ev, d) in sse.events if ev == 'hello'][0]
    self.assertEqual(hello['ops'], logs[1]['ops'])
    self.assertEqual(hello['status']['state'], 'done')
    self.assertEqual(hello['status']['hash'], logs[1]['state_hash'][:12])

  def test_5_malformed_inputs(self):
    self.start({'ordering': 'lamport', 'mode': 'interactive'})
    time.sleep(0.3)
    port = self.peers[0]['http_port']
    self.assertEqual(http_req(port, 'POST', '/op', raw=b'{nao e json')[0], 400)
    self.assertEqual(http_req(port, 'POST', '/op', raw=b'x' * 1_100_000)[0], 400)
    self.assertEqual(http_req(port, 'POST', '/op', {'t': 'end'})[0], 409)
    self.assertEqual(http_req(port, 'POST', '/op', {'t': 's', 'id': 'a', 'c': 'red', 'w': 5, 'o': 0, 'p': [0, 0]})[0], 409)
    self.assertEqual(http_req(port, 'POST', '/nada')[0], 404)
    self.assertEqual(http_req(port, 'GET', '/static/../constMP.py')[0], 404)
    self.assertEqual(http_req(port, 'GET', '/static/%2e%2e/constMP.py')[0], 404)
    self.assertEqual(http_req(port, 'GET', '/static/whiteboard.js')[0], 200)
    u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    for junk in [b'\xff' * 100, b'{}', b'{"s":1,"f":0}', json.dumps({'s': self.session, 'f': 3, 'k': 'D', 'q': 99, 'b': 1}).encode()]:
      u.sendto(junk, ('127.0.0.1', self.peers[0]['udp_port']))
    u.close()
    for addr in [('127.0.0.1', self.peers[0]['tcp_port']), ('127.0.0.1', self.BASE)]:
      with socket.create_connection(addr) as s:
        s.sendall(b'\x00\x00\x00\x05lixo!')
      self.assertFalse(netutil.request(addr, {'op': 'inexistente'})['ok'])
    self.assertEqual(self.ctrl(1, 'start')['ok'], False)
    self.assertEqual(http_req(port, 'POST', '/op', {'t': 's', 'id': 'ok', 'c': '#ffffff', 'w': 5, 'o': 0, 'p': [0.5, 0.5]})[0], 200)
    for i in range(N):
      self.ctrl(i, 'stop')
    logs = self.collect()
    seq = self.assertConsistent(logs)
    self.assertIn('ok@0', seq)

  def test_6_no_ordering_control_diverges(self):
    self.start({'ordering': 'none', 'mode': 'bots', 'n_ops': 60, 'jitter_ms': 80, 'seed': 2})
    logs = self.collect()
    seqs = [[wb.op_key(s, op) for (s, ts, op) in r['log']] for r in logs]
    self.assertTrue(all(sorted(x) == sorted(seqs[0]) for x in seqs))
    self.assertGreater(len({r['state_hash'] for r in logs}), 1)

  def test_7_back_to_back_sessions_reset_state(self):
    for ordering in ('lamport', 'total', 'none', 'lamport', 'total'):
      self.start({'ordering': ordering, 'mode': 'bots', 'n_ops': 15})
      logs = self.collect()
      self.assertTrue(all(len(r['log']) == N * 16 for r in logs))
      if ordering != 'none':
        self.assertConsistent(logs)


if __name__ == '__main__':
  unittest.main()
