import argparse
import os
import subprocess
import sys
import time

import netutil
from constMP import GROUPMNGR_TCP_PORT

HERE = os.path.dirname(os.path.abspath(__file__))


def main():
  ap = argparse.ArgumentParser(description='Sobe gerenciador + N pares + coordenador localmente.')
  ap.add_argument('-n', type=int, default=3, help='número de pares')
  ap.add_argument('rest', nargs=argparse.REMAINDER, help='argumentos para o comparisonServer (após --)')
  a = ap.parse_args()
  rest = a.rest[1:] if a.rest[:1] == ['--'] else a.rest
  os.makedirs(os.path.join(HERE, 'logs'), exist_ok=True)
  py = [sys.executable, '-u']
  procs = []

  def spawn(name, argv):
    log = open(os.path.join(HERE, 'logs', name + '.log'), 'w')
    procs.append(subprocess.Popen(py + argv, cwd=HERE, stdout=log, stderr=subprocess.STDOUT))

  try:
    spawn('groupmngr', ['GroupMngr.py'])
    for _ in range(50):
      try:
        netutil.request(('127.0.0.1', GROUPMNGR_TCP_PORT), {'op': 'list'}, timeout=1)
        break
      except OSError:
        time.sleep(0.1)
    for k in range(a.n):
      spawn('peer%d' % k, ['peerCommunicatorUDP.py', '--ip', '127.0.0.1', '--udp-port', str(6800 + k),
                           '--tcp-port', str(5700 + k), '--http-port', str(8000 + k)])
    for _ in range(100):
      if len(netutil.request(('127.0.0.1', GROUPMNGR_TCP_PORT), {'op': 'list'})['peers']) >= a.n:
        break
      time.sleep(0.1)
    dead = [k for k in range(a.n) if procs[1 + k].poll() is not None]
    if procs[0].poll() is not None or dead:
      for name in (['groupmngr'] if procs[0].poll() is not None else []) + ['peer%d' % k for k in dead]:
        with open(os.path.join(HERE, 'logs', name + '.log')) as f:
          last = f.read().strip().splitlines()[-1:] or ['(sem saída)']
        print('ERRO: %s não subiu: %s  (veja logs/%s.log)' % (name, last[0], name))
      return
    print('%d pares no ar. Interfaces: %s' % (a.n, '  '.join('http://127.0.0.1:%d/' % (8000 + k) for k in range(a.n))))
    subprocess.call(py + ['comparisonServer.py'] + rest, cwd=HERE)
  except KeyboardInterrupt:
    pass
  finally:
    for p in procs:
      p.terminate()
    for p in procs:
      try:
        p.wait(3)
      except subprocess.TimeoutExpired:
        p.kill()


if __name__ == '__main__':
  main()
