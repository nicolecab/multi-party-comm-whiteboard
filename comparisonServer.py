import argparse
import json
import os
import socket
import time

import netutil
import whiteboard
from constMP import GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT, N, SERVER_PORT

HERE = os.path.dirname(os.path.abspath(__file__))


class Coordinator:
  def __init__(self, args):
    self.args = args
    self.gm = (args.groupmngr, args.groupmngr_port)
    self.sock = netutil.listen_tcp(args.port)

  def peers(self):
    peers, alive = netutil.request(self.gm, {'op': 'list'})['peers'], []
    for p in peers:
      addr = (p['ipaddr'], p['tcp_port'])
      try:
        st = netutil.request(addr, {'op': 'status'}, timeout=2)['status']
      except (OSError, ValueError) as e:
        print('Aviso: par %s:%d não responde (%s); removendo do grupo.' % (p['ipaddr'], p['udp_port'], e))
        netutil.request(self.gm, {'op': 'unregister', 'ipaddr': p['ipaddr'], 'udp_port': p['udp_port']})
        continue
      if st['state'] in ('starting', 'running', 'ending'):
        print('Aviso: par %s:%d preso na sessão %s; abortando-a.' % (p['ipaddr'], p['udp_port'], st['session']))
        netutil.request(addr, {'op': 'abort', 'reason': 'sessão antiga'}, timeout=3)
      alive.append(p)
    alive.sort(key=lambda p: (tuple(int(x) if x.isdigit() else 0 for x in p['ipaddr'].split('.')), p['udp_port']))
    print('List of peers:', ['%s:%d' % (p['ipaddr'], p['udp_port']) for p in alive])
    if len(alive) < N:
      print('Aviso: %d pares disponíveis (constMP.N = %d).' % (len(alive), N))
    return alive

  def start(self, peers, cfg):
    session = int(time.time() * 1000)
    members = [{'ipaddr': p['ipaddr'], 'udp_port': p['udp_port']} for p in peers]
    for i, p in enumerate(peers):
      msg = dict(cfg, op='start', session=session, id=i, peers=members, report_port=self.args.port)
      try:
        resp = netutil.request((p['ipaddr'], p['tcp_port']), msg)
      except OSError as e:
        resp = {'ok': False, 'error': str(e)}
      print(' ', resp.get('msg') or resp)
      if not resp.get('ok'):
        print('Par %d não iniciou (%s): abortando a sessão nos demais.' % (i, resp.get('error')))
        self.broadcast_ctrl(peers[:i], 'abort')
        return None
    return session

  def broadcast_ctrl(self, peers, op):
    failed = []
    for p in peers:
      try:
        netutil.request((p['ipaddr'], p['tcp_port']), {'op': op}, timeout=3)
      except OSError as e:
        print('  par %s:%d não respondeu (%s)' % (p['ipaddr'], p['udp_port'], e))
        failed.append(p)
    return failed

  def collect(self, n, session, timeout):
    logs = {}
    self.sock.settimeout(timeout)
    try:
      while len(logs) < n:
        conn, _ = self.sock.accept()
        with conn:
          conn.settimeout(30)
          rep = netutil.recv_msg(conn)
        if rep.get('session') != session:
          continue
        logs[rep['id']] = rep
        print('Received log from peer %d (%d operations)' % (rep['id'], len(rep['log'])))
    except socket.timeout:
      missing = [i for i in range(n) if i not in logs]
      print('Timeout: só %d de %d logs chegaram; faltam os pares %s.' % (len(logs), n, missing))
    return [logs[i] for i in sorted(logs)]

  def run_session(self, cfg):
    peers = self.peers()
    if not peers:
      print('Nenhum par registrado.')
      return None
    print('Starting session: %s' % json.dumps(cfg))
    session = self.start(peers, cfg)
    if session is None:
      return None
    if cfg['mode'] == 'interactive':
      for p in peers:
        if p.get('http_port'):
          print('  peer UI: http://%s:%d/' % (p['ipaddr'], p['http_port']))
      input('Sessão interativa em andamento. Pressione Enter para encerrar... ')
      dead = self.broadcast_ctrl(peers, 'stop')
    else:
      dead = []
    if dead:
      print('Algum par não responde: a sessão não pode terminar.')
      logs = []
    else:
      print('Now, wait for the message logs from the communicating peers...')
      timeout = min(self.args.timeout, 60) if cfg['mode'] == 'interactive' else self.args.timeout
      logs = self.collect(len(peers), session, timeout)
    if len(logs) < len(peers):
      print('Abortando a sessão nos pares (a ordenação total não progride sem todos os processos).')
      for p in peers:
        try:
          r = netutil.request((p['ipaddr'], p['tcp_port']), {'op': 'abort', 'reason': 'timeout'}, timeout=3)
          if r.get('blocked_by'):
            who = ', '.join('%d (%s:%d)' % (q, peers[q]['ipaddr'], peers[q]['udp_port']) for q in r['blocked_by'])
            print('  par %s:%d esperava pelos processos %s' % (p['ipaddr'], p['udp_port'], who))
        except OSError as e:
          print('  par %s:%d não respondeu (%s)' % (p['ipaddr'], p['udp_port'], e))
    return compare(logs, cfg, session, os.path.join(self.args.out, str(session)), not self.args.no_images)

  def stop_all(self):
    print('Stopping.')
    try:
      self.broadcast_ctrl(self.peers(), 'shutdown')
      netutil.request(self.gm, {'op': 'stop'})
    except OSError as e:
      print('  ', e)
    self.sock.close()


def inversions(ref, seq):
  def unique(xs):
    seen = {}
    out = []
    for k in xs:
      seen[k] = seen.get(k, 0) + 1
      out.append((k, seen[k]))
    return out
  pos = {k: i for i, k in enumerate(unique(ref))}
  a = [pos[k] for k in unique(seq) if k in pos]

  def sort(v):
    if len(v) < 2:
      return v, 0
    m = len(v) // 2
    (l, x), (r, y) = sort(v[:m]), sort(v[m:])
    out, inv, i, j = [], x + y, 0, 0
    while i < len(l) and j < len(r):
      if l[i] <= r[j]:
        out.append(l[i]); i += 1
      else:
        out.append(r[j]); j += 1; inv += len(l) - i
    return out + l[i:] + r[j:], inv
  return sort(a)[1]


def compare(logs, cfg, session, outdir, images=True):
  n = len(logs)
  if n == 0:
    return None
  seqs = [[whiteboard.op_key(src, op) for (src, ts, op) in r['log']] for r in logs]
  L = max(len(s) for s in seqs)
  unordered = sum(1 for j in range(L) if len({s[j] if j < len(s) else None for s in seqs}) > 1)
  hashes = [r['state_hash'] for r in logs]
  inv = [inversions(seqs[0], s) for s in seqs]
  pairs = max(1, L * (L - 1) // 2)
  summary = {
    'inverted_pairs_vs_peer0': inv,
    'max_inverted_pairs_pct': round(100.0 * max(inv) / pairs, 3),
    'session': session, 'config': cfg, 'peers': n, 'peer_ids': [r['id'] for r in logs],
    'delivered': [len(s) for s in seqs],
    'unordered_rounds': unordered,
    'distinct_states': len(set(hashes)),
    'state_hashes': [h[:12] for h in hashes],
    'elapsed_s': [round(r['elapsed'], 2) for r in logs],
    'latency_ms': [r.get('latency', {}) for r in logs],
    'stats': [r['stats'] for r in logs],
  }
  print('')
  print('=== Sessão %d  |  ordenação=%s  jitter=%sms  perda=%s' % (session, cfg.get('ordering'), cfg.get('jitter_ms', 0), cfg.get('loss', 0)))
  for i, r in enumerate(logs):
    st = r['stats']
    print('  par %d: %4d entregues  estado=%s  dados=%d acks=%d (acks evitados=%d) retransm.=%d descartados(netem)=%d' % (
      r['id'], len(seqs[i]), hashes[i][:12], st.get('data_sent', 0), st.get('acks_sent', 0), st.get('acks_saved', 0),
      st.get('retransmitted', 0), st.get('netem_dropped', 0)))
  lat = [r.get('latency', {}) for r in logs if r.get('latency')]
  if lat:
    summary['latency_mean_ms'] = round(sum(x['mean'] for x in lat) / len(lat), 1)
    summary['latency_p95_ms'] = round(max(x['p95'] for x in lat), 1)
    print('Latência até a entrega das próprias operações: média %.1f ms, p95 (pior par) %.1f ms' % (
      summary['latency_mean_ms'], summary['latency_p95_ms']))
  print('Found %d unordered message rounds (de %d)' % (unordered, L))
  print('Pares de operações em ordem trocada em relação ao par 0: %s (máx. %.2f%% dos pares)' % (inv, summary['max_inverted_pairs_pct']))
  print('Estados finais distintos: %d  -> %s' % (summary['distinct_states'], 'réplicas CONSISTENTES' if summary['distinct_states'] == 1 else 'réplicas DIVERGENTES'))

  if images:
    try:
      summary.update(_images(logs, hashes, outdir))
      print('Pixels divergentes (máx. em relação ao par 0): %.2f%%  — imagens em %s' % (summary['max_pixel_diff_pct'], outdir))
    except ImportError:
      print('(Pillow não instalado: comparação de imagens desativada)')
  os.makedirs(outdir, exist_ok=True)
  with open(os.path.join(outdir, 'summary.json'), 'w') as f:
    json.dump(summary, f, indent=2)
  return summary


def _images(logs, hashes, outdir):
  from PIL import Image, ImageChops, ImageDraw, ImageFont
  try:
    font = ImageFont.load_default(size=16)
  except TypeError:
    font = ImageFont.load_default()
  os.makedirs(outdir, exist_ok=True)
  imgs = [whiteboard.render(r['ops'], scale=0.5) for r in logs]
  for i, im in enumerate(imgs):
    im.save(os.path.join(outdir, 'peer%d.png' % logs[i]['id']))
  diffs, masks = [], []
  for im in imgs:
    m = ImageChops.difference(imgs[0], im).convert('L').point(lambda v: 255 if v > 40 else 0)
    masks.append(m)
    diffs.append(100.0 * sum(m.histogram()[255:]) / (m.width * m.height))
  panels = [(im, 'par %d  estado %s' % (logs[i]['id'], hashes[i][:8])) for i, im in enumerate(imgs)]
  if max(diffs) > 0:
    union = masks[0]
    for m in masks[1:]:
      union = ImageChops.lighter(union, m)
    hl = Image.blend(imgs[0], Image.new('RGB', imgs[0].size, '#000000'), 0.6)
    hl.paste(Image.new('RGB', hl.size, '#ff2bd6'), mask=union)
    panels.append((hl, 'pixels diferentes (magenta)'))
  th = 0.6
  w, h = int(imgs[0].width * th), int(imgs[0].height * th)
  pad, lab = 12, 26
  sheet = Image.new('RGB', (pad + len(panels) * (w + pad), h + lab + 2 * pad), '#111317')
  d = ImageDraw.Draw(sheet)
  for k, (im, text) in enumerate(panels):
    x = pad + k * (w + pad)
    sheet.paste(im.resize((w, h), Image.LANCZOS), (x, pad + lab))
    d.text((x, pad + 3), text, fill='#d0d4dc', font=font)
  sheet.save(os.path.join(outdir, 'comparison.png'))
  return {'pixel_diff_pct': [round(x, 3) for x in diffs], 'max_pixel_diff_pct': round(max(diffs), 3),
          'distinct_images': len({im.tobytes() for im in imgs})}


def ask(prompt, choices, default):
  while True:
    v = input('%s [%s] (padrão %s)=> ' % (prompt, '/'.join(choices), default)).strip().lower() or default
    if v in choices:
      return v


def prompt_cfg(args):
  o = ask('Ordenação: l=total (Lamport, ACK explícito), t=total (Lamport, ACK implícito), n=nenhuma, 0=encerrar',
          ['l', 't', 'n', '0'], 'l')
  if o == '0':
    return None
  m = ask('Modo: b=bots (automático), i=interativo (navegador)', ['b', 'i'], 'i')
  cfg = base_cfg(args, {'l': 'lamport', 't': 'total', 'n': 'none'}[o], 'bots' if m == 'b' else 'interactive')
  if m == 'b':
    cfg['n_ops'] = int(input('Operações por par (padrão %d)=> ' % args.ops) or args.ops)
  cfg['jitter_ms'] = int(input('Jitter de rede emulado em ms (padrão %d)=> ' % args.jitter) or args.jitter)
  return cfg


def base_cfg(args, ordering, mode):
  return {'ordering': ordering, 'mode': mode, 'n_ops': args.ops, 'delay_ms': args.delay, 'jitter_ms': args.jitter,
          'loss': args.loss, 'seed': args.seed, 'eraser_prob': args.eraser, 'clear_prob': args.clear}


def results_table(results):
  rows = ['| ordenação | jitter (ms) | perda | pares | ops entregues | rodadas fora de ordem | pares trocados | estados finais distintos | pixels divergentes | latência média (ms) | latência p95 (ms) |',
          '|---|---|---|---|---|---|---|---|---|---|---|']
  for r in results:
    c = r['config']
    rows.append('| %s | %s | %s%% | %d | %d | %d | %.2f%% | %d | %s | %s | %s |' % (
      c['ordering'], c.get('jitter_ms', 0), round(c.get('loss', 0) * 100), r['peers'], r['delivered'][0], r['unordered_rounds'],
      r['max_inverted_pairs_pct'], r['distinct_states'],
      ('%.2f%%' % r['max_pixel_diff_pct']) if 'max_pixel_diff_pct' in r else '-',
      r.get('latency_mean_ms', '-'), r.get('latency_p95_ms', '-')))
  return '\n'.join(rows)


def main():
  ap = argparse.ArgumentParser(description='Coordenador de experimentos do whiteboard colaborativo.')
  ap.add_argument('--port', type=int, default=SERVER_PORT)
  ap.add_argument('--groupmngr', default=GROUPMNGR_ADDR)
  ap.add_argument('--groupmngr-port', type=int, default=GROUPMNGR_TCP_PORT)
  ap.add_argument('--batch', action='store_true', help='não pergunta nada: roda as sessões dos argumentos e sai')
  ap.add_argument('--ordering', choices=['lamport', 'total', 'none', 'both', 'all'], default='both',
                  help='both = none + lamport; all = none + total + lamport')
  ap.add_argument('--mode', choices=['bots', 'interactive'], default='bots')
  ap.add_argument('--ops', type=int, default=150, help='operações por par no modo bots')
  ap.add_argument('--delay', type=int, default=0, help='atraso base emulado por datagrama (ms)')
  ap.add_argument('--jitter', type=int, default=0, help='jitter emulado por datagrama (ms, uniforme)')
  ap.add_argument('--jitter-list', default=None, help='modo --batch: lista de jitters a varrer, ex.: 0,30,100,200')
  ap.add_argument('--loss', type=float, default=0.0, help='probabilidade emulada de perda de datagrama')
  ap.add_argument('--eraser', type=float, default=0.25, help='probabilidade de um traço do bot ser borracha')
  ap.add_argument('--clear', type=float, default=0.0, help='probabilidade de o bot limpar o quadro (por traço)')
  ap.add_argument('--seed', type=int, default=None)
  ap.add_argument('--runs', type=int, default=1, help='repetições de cada configuração (modo --batch)')
  ap.add_argument('--timeout', type=float, default=300)
  ap.add_argument('--out', default=os.path.join(HERE, 'results'))
  ap.add_argument('--no-images', action='store_true')
  ap.add_argument('--shutdown', action='store_true', help='no fim do --batch, encerra pares e gerenciador')
  args = ap.parse_args()

  c = Coordinator(args)
  if args.batch:
    results = []
    jitters = [int(j) for j in args.jitter_list.split(',')] if args.jitter_list else [args.jitter]
    for _ in range(args.runs):
      for j in jitters:
        for o in {'both': ['none', 'lamport'], 'all': ['none', 'total', 'lamport']}.get(args.ordering, [args.ordering]):
          cfg = base_cfg(args, o, args.mode)
          cfg['jitter_ms'] = j
          results.append(c.run_session(cfg))
    table = results_table([r for r in results if r])
    print('\nResumo:\n' + table)
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, 'summary-%d.md' % int(time.time())), 'w') as f:
      f.write(table + '\n')
    if args.shutdown:
      c.stop_all()
    return
  while True:
    cfg = prompt_cfg(args)
    if cfg is None:
      c.stop_all()
      return
    c.run_session(cfg)


if __name__ == '__main__':
  main()
