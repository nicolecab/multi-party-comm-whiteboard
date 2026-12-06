import argparse
import threading

import netutil
from constMP import GROUPMNGR_TCP_PORT


class GroupMngr:
  def __init__(self, port):
    self.port = port
    self.members = {}
    self.lock = threading.Lock()

  def handle(self, req):
    op = req.get('op') if isinstance(req, dict) else None
    with self.lock:
      if op == 'register':
        key = (str(req['ipaddr']), int(req['udp_port']))
        self.members.pop(key, None)
        self.members[key] = {'ipaddr': key[0], 'udp_port': key[1],
                             'tcp_port': int(req['tcp_port']), 'http_port': int(req.get('http_port', 0))}
        print('Registered peer:', self.members[key])
        return {'ok': True}
      if op == 'unregister':
        key = (str(req['ipaddr']), int(req['udp_port']))
        removed = self.members.pop(key, None)
        print('Unregistered peer:', key if removed else '(desconhecido) %s' % (key,))
        return {'ok': True}
      if op == 'list':
        peers = list(self.members.values())
        print('List of peers sent:', [(p['ipaddr'], p['udp_port']) for p in peers])
        return {'ok': True, 'peers': peers}
      if op == 'stop':
        return {'ok': True, 'stop': True}
    return {'ok': False, 'error': 'operação desconhecida: %r' % (op,)}

  def serve(self):
    sock = netutil.listen_tcp(self.port)
    print('Group manager listening on TCP port', self.port)
    while True:
      conn, _ = sock.accept()
      with conn:
        try:
          req = netutil.recv_msg(conn)
          resp = self.handle(req)
        except Exception as e:
          resp = {'ok': False, 'error': str(e)}
        try:
          netutil.send_msg(conn, resp)
        except OSError:
          pass
      if resp.get('stop'):
        print('Stopping.')
        sock.close()
        return


if __name__ == '__main__':
  ap = argparse.ArgumentParser(description='Gerenciador de grupo: registro e descoberta dos pares.')
  ap.add_argument('--port', type=int, default=GROUPMNGR_TCP_PORT)
  GroupMngr(ap.parse_args().port).serve()
