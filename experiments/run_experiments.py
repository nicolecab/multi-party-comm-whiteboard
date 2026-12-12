#!/usr/bin/env python3
"""Varredura de experimentos: consistência, latência e custo em mensagens.

Roda na instância do coordenador (a mesma do GroupMngr, ou outra que alcance os pares).
Reaproveita o Coordinator de comparisonServer.py, mas escolhe quantos pares participam de
cada sessão, de modo que um único conjunto de pares registrados serve para varrer N.

Saída: <out>/results.csv (uma linha por sessão), <out>/meta.json e <out>/<sessão>/summary.json.
Para gerar tabelas e gráficos, use experiments/analyze.py.
"""
import argparse
import copy
import csv
import json
import os
import random
import sys
import time
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

import comparisonServer as cs  # noqa: E402
from constMP import GROUPMNGR_ADDR, GROUPMNGR_TCP_PORT, SERVER_PORT  # noqa: E402

COLUMNS = [
  'timestamp', 'run', 'session', 'status', 'ordering', 'n_peers', 'n_hosts', 'ops_per_peer',
  'delay_ms', 'jitter_ms', 'loss',
  # consistência
  'consistent', 'distinct_states', 'unordered_rounds', 'unordered_pct', 'max_inverted_pairs_pct',
  'max_pixel_diff_pct', 'delivered_min', 'delivered_max',
  # latência (tempo até o processo entregar a própria operação), em ms
  'lat_mean_ms', 'lat_p50_ms', 'lat_p95_worst_ms', 'lat_max_ms', 'elapsed_s', 'throughput_ops_s',
  # custo em mensagens
  'data_msgs', 'policy_acks', 'policy_acks_saved', 'logical_msgs',
  'dg_data', 'dg_policy_ack', 'dg_transport_ack', 'dg_retx', 'dg_nack', 'dg_total',
  'dg_per_op', 'logical_per_op', 'netem_dropped', 'duplicates', 'out_of_order',
]


class SweepCoordinator(cs.Coordinator):
  """Coordinator que usa só K dos pares registrados em cada sessão."""

  def __init__(self, args):
    super().__init__(args)
    self.k = None
    self.ip_order = [x for x in (args.order_ips or '').split(',') if x]

  def peers(self):
    alive = super().peers()
    if self.k is None:
      return alive
    return spread(alive, self.k, self.ip_order)


def spread(peers, k, ip_order):
  """Escolhe k pares alternando entre os hosts (round-robin), para que aumentar N espalhe os
  pares por todas as instâncias/regiões em vez de encher a primeira. --order-ips controla a ordem."""
  by_ip = {}
  for p in peers:
    by_ip.setdefault(p['ipaddr'], []).append(p)
  for v in by_ip.values():
    v.sort(key=lambda p: p['udp_port'])
  ips = [i for i in ip_order if i in by_ip] + [i for i in by_ip if i not in ip_order]
  out = []
  while len(out) < k and any(by_ip.values()):
    for ip in ips:
      if by_ip[ip] and len(out) < k:
        out.append(by_ip[ip].pop(0))
  return out


def lat_aggregate(lats):
  lats = [x for x in lats if x]
  if not lats:
    return {}
  n = sum(x['n'] for x in lats)
  return {
    'mean': sum(x['mean'] * x['n'] for x in lats) / n if n else 0.0,
    'p50': sum(x['p50'] for x in lats) / len(lats),
    'p95': max(x['p95'] for x in lats),
    'max': max(x['max'] for x in lats),
  }


def make_row(summary, cfg, run, k, n_hosts, status):
  row = dict.fromkeys(COLUMNS, '')
  row.update(timestamp=datetime.now().isoformat(timespec='seconds'), run=run, status=status, ordering=cfg['ordering'],
             n_peers=k, n_hosts=n_hosts, ops_per_peer=cfg['n_ops'], delay_ms=cfg['delay_ms'],
             jitter_ms=cfg['jitter_ms'], loss=cfg['loss'])
  if summary is None:
    return row
  st = summary['stats']

  def tot(key):
    return sum(s.get(key, 0) for s in st)

  delivered = summary['delivered']
  row.update(session=summary['session'], distinct_states=summary['distinct_states'],
             unordered_rounds=summary['unordered_rounds'],
             unordered_pct=round(100.0 * summary['unordered_rounds'] / max(1, max(delivered)), 3),
             max_inverted_pairs_pct=summary['max_inverted_pairs_pct'],
             max_pixel_diff_pct=summary.get('max_pixel_diff_pct', ''),
             delivered_min=min(delivered), delivered_max=max(delivered))
  row['consistent'] = int(status == 'ok' and summary['distinct_states'] == 1 and min(delivered) == max(delivered))
  la = lat_aggregate(summary.get('latency_ms', []))
  if la:
    row.update(lat_mean_ms=round(la['mean'], 2), lat_p50_ms=round(la['p50'], 2),
               lat_p95_worst_ms=round(la['p95'], 2), lat_max_ms=round(la['max'], 2))
  el = max(summary['elapsed_s']) if summary['elapsed_s'] else 0
  row.update(elapsed_s=el, throughput_ops_s=round(max(delivered) / el, 2) if el else '')
  data, packs = tot('data_sent'), tot('acks_sent')
  dests = k - 1
  dg_data, dg_policy = data * dests, packs * dests
  dg_tack = tot('acks')
  dg_retx = tot('retransmitted') + tot('nack_retransmitted')
  dg_nack = tot('nacks_sent')
  total = tot('datagrams') + dg_tack + dg_retx + dg_nack
  row.update(data_msgs=data, policy_acks=packs, policy_acks_saved=tot('acks_saved'), logical_msgs=data + packs,
             dg_data=dg_data, dg_policy_ack=dg_policy, dg_transport_ack=dg_tack, dg_retx=dg_retx, dg_nack=dg_nack,
             dg_total=total, dg_per_op=round(total / data, 3) if data else '',
             logical_per_op=round((data + packs) / data, 3) if data else '',
             netem_dropped=tot('netem_dropped'), duplicates=tot('duplicates'), out_of_order=tot('out_of_order'))
  return row


def parse_list(s, cast):
  return [cast(x) for x in str(s).split(',') if x != '']


def main():
  ap = argparse.ArgumentParser(description='Varredura de experimentos do whiteboard (consistência, latência, mensagens).')
  ap.add_argument('--groupmngr', default=GROUPMNGR_ADDR)
  ap.add_argument('--groupmngr-port', type=int, default=GROUPMNGR_TCP_PORT)
  ap.add_argument('--port', type=int, default=SERVER_PORT, help='porta TCP em que este coordenador recebe os logs')
  ap.add_argument('--n-list', default='2,3,4,6,8', help='números de pares a varrer, ex.: 2,3,4,6,8')
  ap.add_argument('--orderings', default='none,total,lamport',
                  help='políticas a comparar (nomes de ordering.POLICIES; inclui as que vocês criarem na Parte 4)')
  ap.add_argument('--runs', type=int, default=5, help='repetições de cada configuração')
  ap.add_argument('--ops', type=int, default=100, help='operações por par')
  ap.add_argument('--delay', type=int, default=0, help='atraso emulado no app (ms). Na nuvem: 0 (a latência é real)')
  ap.add_argument('--jitter-list', default='0', help='jitters emulados no app (ms). Na nuvem: 0')
  ap.add_argument('--loss-list', default='0', help='probabilidades de perda de datagrama (emulada no app), ex.: 0,0.02,0.05')
  ap.add_argument('--eraser', type=float, default=0.25)
  ap.add_argument('--clear', type=float, default=0.03, help='prob. de "Limpar" por traço (deixa a ordem importar mais)')
  ap.add_argument('--seed', type=int, default=None, help='semente base; a rodada r usa seed+r')
  ap.add_argument('--order-ips', default='', help='ordem dos hosts para escolher pares, ex.: IP_us1,IP_sa1,IP_eu1')
  ap.add_argument('--timeout', type=float, default=300)
  ap.add_argument('--pause', type=float, default=2.0, help='pausa entre sessões (s)')
  ap.add_argument('--warmup', type=int, default=1, help='sessões descartadas antes de medir')
  ap.add_argument('--images', action='store_true', help='gera imagens/pixels divergentes (exige Pillow; mais lento)')
  ap.add_argument('--out', default=None, help='pasta de saída (padrão: experiments/results/<data-hora>)')
  ap.add_argument('--label', default='', help='anotação livre salva no meta.json (ex.: "3 regiões, t3.small")')
  ap.add_argument('--check', action='store_true', help='só lista os pares registrados e sai')
  args = ap.parse_args()

  args.out = args.out or os.path.join(HERE, 'results', datetime.now().strftime('%Y%m%d-%H%M%S'))
  args.no_images = not args.images
  args.ordering, args.mode, args.jitter, args.loss = None, 'bots', 0, 0.0
  coord = SweepCoordinator(args)

  if args.check:
    alive = coord.peers()
    hosts = {}
    for p in alive:
      hosts.setdefault(p['ipaddr'], []).append(p['udp_port'])
    print('\n%d pares vivos em %d hosts:' % (len(alive), len(hosts)))
    for ip, ports in hosts.items():
      print('  %-16s %d pares (portas UDP %s)' % (ip, len(ports), ports))
    coord.sock.close()
    return

  n_list, orderings = parse_list(args.n_list, int), parse_list(args.orderings, str)
  jitters, losses = parse_list(args.jitter_list, int), parse_list(args.loss_list, float)
  os.makedirs(args.out, exist_ok=True)
  csv_path = os.path.join(args.out, 'results.csv')
  total = args.runs * len(n_list) * len(jitters) * len(losses) * len(orderings)
  print('Plano: %d sessões (%d rodadas x N=%s x jitter=%s x perda=%s x %s). Saída: %s' % (
    total, args.runs, n_list, jitters, losses, orderings, args.out))

  available = coord.peers()
  if len(available) < max(n_list):
    print('ERRO: só %d pares registrados, mas --n-list pede até %d. Suba mais pares (start_peers.sh).' % (len(available), max(n_list)))
    coord.sock.close()
    return
  with open(os.path.join(args.out, 'meta.json'), 'w') as f:
    json.dump({'args': vars(args), 'peers': available, 'started': datetime.now().isoformat()}, f, indent=2)

  def one(k, ordering, jitter, loss, run, record):
    coord.k = k
    a = copy.copy(args)
    a.jitter, a.loss = jitter, loss
    a.seed = None if args.seed is None else args.seed + run
    cfg = cs.base_cfg(a, ordering, 'bots')
    cfg['n_ops'] = args.ops
    peers = coord.peers()
    if len(peers) < k:
      print('  pulando: só %d pares disponíveis' % len(peers))
      return None
    n_hosts = len({p['ipaddr'] for p in peers})
    summary = coord.run_session(cfg)
    status = 'ok' if summary and summary['peers'] == k else ('incomplete' if summary else 'failed')
    row = make_row(summary, cfg, run, k, n_hosts, status)
    if record:
      new = not os.path.exists(csv_path)
      with open(csv_path, 'a', newline='') as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS)
        if new:
          w.writeheader()
        w.writerow(row)
    time.sleep(args.pause)
    return row

  try:
    for _ in range(args.warmup):
      print('\n[aquecimento] sessão descartada...')
      one(min(n_list), 'lamport', jitters[0], 0.0, 0, record=False)
    i, t0 = 0, time.time()
    for run in range(1, args.runs + 1):
      for k in n_list:
        for loss in losses:
          for jitter in jitters:
            order = orderings[:]
            random.shuffle(order)  # evita viés de ordem/horário entre políticas
            for ordering in order:
              i += 1
              eta = (time.time() - t0) / max(1, i - 1) * (total - i + 1) if i > 1 else 0
              print('\n##### [%d/%d] rodada %d  N=%d  %s  jitter=%dms  perda=%g   (ETA ~%d min)' % (
                i, total, run, k, ordering, jitter, loss, eta / 60))
              r = one(k, ordering, jitter, loss, run, record=True)
              if r:
                print('>>> status=%s consistente=%s estados=%s lat=%sms dg/op=%s' % (
                  r['status'], r['consistent'], r['distinct_states'], r['lat_mean_ms'], r['dg_per_op']))
  except KeyboardInterrupt:
    print('\nInterrompido: o CSV parcial foi mantido em', csv_path)
  finally:
    coord.sock.close()
  print('\nPronto. Resultados em', csv_path)
  print('Próximo passo: python experiments/analyze.py', args.out)


if __name__ == '__main__':
  main()
