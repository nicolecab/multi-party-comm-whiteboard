import argparse
import atexit
import random
import socket
import threading
import time

import netutil
import ordering
import whiteboard
from constMP import (GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT, PEER_HTTP_PORT, PEER_TCP_PORT,
                     PEER_UDP_PORT, SERVER_PORT)
from transport import ReliableMulticast
from webui import WebUI


class Peer:
  def __init__(self, args):
    self.args = args
    self.ui_lock = threading.RLock()
    self.board = whiteboard.Board()
    self.policy = None
    self.session = None
    self.me, self.n, self.cfg = None, 0, {}
    self.state = 'idle'
    self.ended_local = False
    self.ends = set()
    self.report_to = None
    self.t_start = 0.0
    self.sent_at = {}
    self.latencies = []

    self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    self.sock.bind(('0.0.0.0', args.udp_port))
    self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    self.transport = ReliableMulticast(self.sock, self._from_transport)

    self.ctrl = netutil.listen_tcp(args.tcp_port)
    threading.Thread(target=self._control_loop, daemon=True, name='control').start()
    self.ui = WebUI(self, args.http_port)
    threading.Thread(target=self._status_loop, daemon=True, name='status').start()

  def register(self):
    req = {'op': 'register', 'ipaddr': self.args.ip, 'udp_port': self.args.udp_port,
           'tcp_port': self.args.tcp_port, 'http_port': self.args.http_port}
    while True:
      try:
        netutil.request(self.gm, req)
        print('Registered with group manager %s:%d as %s:%d' % (self.gm + (self.args.ip, self.args.udp_port)))
        return
      except OSError as e:
        print('Group manager unreachable (%s); retrying in 2 s...' % e)
        time.sleep(2)

  def unregister(self):
    try:
      netutil.request(self.gm, {'op': 'unregister', 'ipaddr': self.args.ip, 'udp_port': self.args.udp_port}, timeout=2)
    except OSError:
      pass

  @property
  def gm(self):
    return (self.args.groupmngr, self.args.groupmngr_port)

  def _control_loop(self):
    while True:
      conn, addr = self.ctrl.accept()
      with conn:
        try:
          req = netutil.recv_msg(conn)
          resp = self._control(req, addr)
        except Exception as e:
          resp = {'ok': False, 'error': repr(e)}
        try:
          netutil.send_msg(conn, resp)
        except OSError:
          pass

  def _control(self, req, addr):
    op = req.get('op')
    if op == 'start':
      return self.start(req, addr)
    if op == 'stop':
      self.end_local()
      return {'ok': True, 'msg': 'peer %s ending' % self.me}
    if op == 'status':
      return {'ok': True, 'status': self.status()}
    if op == 'abort':
      return self.abort(req.get('reason', 'abortada pelo coordenador'))
    if op == 'shutdown':
      threading.Timer(0.2, self._shutdown).start()
      return {'ok': True}
    return {'ok': False, 'error': 'operação desconhecida'}

  def _shutdown(self):
    print('Terminating.')
    self.unregister()
    import os
    os._exit(0)

  def abort(self, reason):
    with self.ui_lock:
      if self.state not in ('starting', 'running', 'ending'):
        return {'ok': True, 'msg': 'nada a abortar (estado %s)' % self.state}
      blocked = self.policy.blocked_by() if self.policy else []
      self.state, self.policy = 'aborted', None
      self.transport.abort_session()
    print('Session %s aborted (%s); was waiting for %s' % (self.session, reason, blocked))
    self.push_status()
    return {'ok': True, 'msg': 'peer %s aborted' % self.me, 'blocked_by': blocked}

  def start(self, req, addr):
    with self.ui_lock:
      if self.state in ('starting', 'running', 'ending'):
        return {'ok': False, 'error': 'sessão %s ainda em andamento' % self.session}
      self.session, self.me = int(req['session']), int(req['id'])
      peers = req['peers']
      self.n, self.cfg = len(peers), req
      self.report_to = (addr[0], int(req.get('report_port', SERVER_PORT)))
      self.board.reset()
      self.ends, self.ended_local = set(), False
      self.sent_at, self.latencies = {}, []
      self.policy = ordering.POLICIES[req.get('ordering', 'lamport')](self.transport, self.me, self.n, self._deliver)
      self.policy.session = self.session
      self.state, self.t_start = 'starting', time.time()
    print('Session %d: I am peer %d of %d; ordering=%s, mode=%s' % (self.session, self.me, self.n, self.policy.name, req.get('mode')))
    self.transport.start_session(self.session, self.me, [(p['ipaddr'], p['udp_port']) for p in peers],
                                 req.get('delay_ms', 0), req.get('jitter_ms', 0), req.get('loss', 0.0))
    with self.ui_lock:
      self.state = 'running'
      self.ui.push('hello', self.snapshot())
    if req.get('mode') == 'bots':
      threading.Thread(target=self._bot_loop, args=(req,), daemon=True, name='bot').start()
    return {'ok': True, 'msg': 'Peer process %d started.' % self.me}

  def local_op(self, op):
    policy = self.policy
    if self.state != 'running' or self.ended_local or policy is None:
      return False, 'nenhuma sessão em andamento'
    op = whiteboard.validate(op)
    if op is None or op['t'] == 'end':
      return False, 'operação inválida'
    self._multicast(op)
    return True, None

  def _multicast(self, op):
    policy = self.policy
    if policy is None:
      return
    self.sent_at[whiteboard.op_key(self.me, op)] = time.monotonic()
    policy.multicast(op)

  def end_local(self):
    with self.ui_lock:
      if self.state != 'running' or self.ended_local:
        return
      self.ended_local, self.state = True, 'ending'
      policy = self.policy
    policy.multicast({'t': 'end'})
    self.push_status()

  def _bot_loop(self, cfg):
    bot = whiteboard.Bot(self.me, self.session, seed=cfg.get('seed'),
                         eraser_prob=cfg.get('eraser_prob', 0.25), clear_prob=cfg.get('clear_prob', 0.0))
    for _ in range(int(cfg.get('n_ops', 0))):
      time.sleep(random.randrange(10, 100) / 1000)
      if self.state != 'running':
        return
      self._multicast(bot.next_op())
    self.end_local()

  def _from_transport(self, session, src, body):
    policy = self.policy
    if policy is not None and policy.session == session:
      policy.on_receive(src, body)

  def _deliver(self, src, body, ts):
    op = whiteboard.validate(body)
    if op is None:
      return
    if src == self.me:
      t0 = self.sent_at.pop(whiteboard.op_key(src, op), None)
      if t0 is not None:
        self.latencies.append(time.monotonic() - t0)
    with self.ui_lock:
      if not self.board.apply(src, ts, op):
        return
      entry = {'n': len(self.board.log), 'from': src, 'ts': list(ts), 'op': op, 'hash': self.board.state_hash()[:12]}
      self.ui.push('op', entry)
      if op['t'] == 'end':
        self.ends.add(src)
        if len(self.ends) == self.n:
          self.state = 'done'
          threading.Thread(target=self._report, daemon=True, name='report').start()

  def _report(self):
    self.push_status()
    print('Session %d done: %d operations delivered, state %s' % (self.session, len(self.board.log), self.board.state_hash()[:12]))
    rep = {'op': 'log', 'session': self.session, 'id': self.me, 'ordering': self.policy.name,
           'log': self.board.log, 'state_hash': self.board.state_hash(), 'ops': self.board.ops,
           'elapsed': time.time() - self.t_start, 'latency': latency_stats(self.latencies),
           'stats': dict(self.transport.stats, **self.policy.stats, netem_dropped=self.transport.net.dropped)}
    for attempt in range(10):
      try:
        netutil.request(self.report_to, rep, timeout=30, expect_reply=False)
        print('Sent delivery log to the comparison server.')
        return
      except OSError as e:
        print('Could not send log (%s); retrying...' % e)
        time.sleep(1 + attempt)

  def status(self):
    return {'session': self.session, 'id': self.me, 'n': self.n, 'state': self.state,
            'ordering': self.policy.name if self.policy else self.cfg.get('ordering'), 'mode': self.cfg.get('mode'),
            'delivered': len(self.board.log), 'pending': self.policy.pending() if self.policy else 0,
            'blocked_by': self.policy.blocked_by() if self.policy else [],
            'unacked': self.transport.unacked_count(), 'hash': self.board.state_hash()[:12],
            'ended': sorted(self.ends), 'jitter_ms': self.cfg.get('jitter_ms', 0),
            'delay_ms': self.cfg.get('delay_ms', 0), 'loss': self.cfg.get('loss', 0)}

  def snapshot(self):
    with self.ui_lock:
      return {'status': self.status(), 'ops': self.board.ops}

  def push_status(self):
    self.ui.push('status', self.status())

  def _status_loop(self):
    while True:
      time.sleep(0.5)
      self.push_status()


def latency_stats(xs):
  if not xs:
    return {}
  xs = sorted(xs)
  pct = lambda p: xs[min(len(xs) - 1, int(p * len(xs)))] * 1000
  return {'mean': round(sum(xs) / len(xs) * 1000, 2), 'p50': round(pct(0.5), 2), 'p95': round(pct(0.95), 2),
          'max': round(xs[-1] * 1000, 2), 'n': len(xs)}


def main():
  ap = argparse.ArgumentParser(description='Par do whiteboard colaborativo (multicast com ordenação total).')
  ap.add_argument('--ip', default=None, help="IP pelo qual os outros alcançam este par: um endereço, 'local' (IP da "
                  "interface que leva ao gerenciador de grupo; use numa rede local ou entre contêineres) ou 'public' "
                  "(IP público, de api.ipify.org; use na nuvem). Padrão: 127.0.0.1 se o gerenciador for local, senão 'public'")
  ap.add_argument('--udp-port', type=int, default=PEER_UDP_PORT)
  ap.add_argument('--tcp-port', type=int, default=PEER_TCP_PORT)
  ap.add_argument('--http-port', type=int, default=PEER_HTTP_PORT)
  ap.add_argument('--groupmngr', default=GROUPMNGR_ADDR)
  ap.add_argument('--groupmngr-port', type=int, default=GROUPMNGR_TCP_PORT)
  args = ap.parse_args()
  if args.ip is None:
    args.ip = '127.0.0.1' if args.groupmngr in ('127.0.0.1', 'localhost') else 'public'
  if args.ip == 'public':
    args.ip = netutil.get_public_ip()
  elif args.ip == 'local':
    args.ip = netutil.local_ip_towards(args.groupmngr, args.groupmngr_port)
  peer = Peer(args)
  peer.register()
  atexit.register(peer.unregister)
  print('Whiteboard UI: http://%s:%d/' % (args.ip, args.http_port))
  print('Waiting for signal to start...')
  try:
    while True:
      time.sleep(3600)
  except KeyboardInterrupt:
    print('Terminating.')


if __name__ == '__main__':
  main()
