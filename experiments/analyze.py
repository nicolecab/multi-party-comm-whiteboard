#!/usr/bin/env python3
"""Gera tabelas (Markdown/CSV) e gráficos a partir dos results.csv de run_experiments.py.

Uso:
    pip install pandas matplotlib numpy
    python experiments/analyze.py experiments/results/<pasta>            # uma ou mais pastas/CSVs
    python experiments/analyze.py pastaA pastaB --out experiments/results/analise

Saída (em <out>/): tables.md, aggregated.csv, findings.txt e figs/*.png
"""
import argparse
import glob
import os

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.ticker import FuncFormatter  # noqa: E402

LABELS = {'none': 'sem ordenação (none)', 'total': 'total, ACK implícito (total)',
          'lamport': 'total, ACK explícito (lamport)'}
COLORS = {'none': '#d62728', 'total': '#1f77b4', 'lamport': '#ff7f0e'}
MARKERS = {'none': 'o', 'total': 's', 'lamport': '^'}
EXTRA_COLORS = ['#2ca02c', '#9467bd', '#8c564b', '#e377c2']
COMP = [('dg_data', 'dados', '#4c72b0'), ('dg_policy_ack', 'ACKs da ordenação', '#dd8452'),
        ('dg_transport_ack', 'ACKs do transporte', '#55a868'), ('dg_retx', 'reenvios', '#c44e52'),
        ('dg_nack', 'NACKs', '#8172b3')]
METRICS = ['distinct_states', 'unordered_pct', 'max_inverted_pairs_pct', 'max_pixel_diff_pct', 'lat_mean_ms',
           'lat_p50_ms', 'lat_p95_worst_ms', 'lat_max_ms', 'elapsed_s', 'throughput_ops_s', 'dg_per_op',
           'logical_per_op', 'dgop_data', 'dgop_policy_ack', 'dgop_transport_ack', 'dgop_retx', 'dgop_nack',
           'dgop_extra', 'acks_saved_pct']
SCEN = ['delay_ms', 'jitter_ms', 'loss']


def color(o, _extra={}):
  if o in COLORS:
    return COLORS[o]
  return _extra.setdefault(o, EXTRA_COLORS[len(_extra) % len(EXTRA_COLORS)])


def label(o):
  return LABELS.get(o, o)


def load(inputs):
  files = []
  for p in inputs:
    files += [os.path.join(p, 'results.csv')] if os.path.isdir(p) else glob.glob(p)
  if not files:
    raise SystemExit('nenhum results.csv encontrado em %s' % inputs)
  dfs = []
  for f in files:
    d = pd.read_csv(f)
    d['source'] = os.path.basename(os.path.dirname(os.path.abspath(f)))
    dfs.append(d)
  return pd.concat(dfs, ignore_index=True)


def prepare(df):
  for c, _, _ in COMP:
    df['dgop_' + c[3:]] = df[c] / df['data_msgs']
  df['dgop_extra'] = df['dgop_retx'] + df['dgop_nack']
  den = df['policy_acks'] + df['policy_acks_saved']
  df['acks_saved_pct'] = np.where(den > 0, 100.0 * df['policy_acks_saved'] / den.replace(0, np.nan), np.nan)
  return df


def aggregate(ok):
  g = ok.groupby(SCEN + ['ordering', 'n_peers'])
  out = g.agg(runs=('run', 'count'), consistent_runs=('consistent', 'sum')).reset_index()
  for m in METRICS:
    if m in ok:
      a = g[m].agg(['mean', 'std']).reset_index().rename(columns={'mean': m + '_mean', 'std': m + '_std'})
      out = out.merge(a, on=SCEN + ['ordering', 'n_peers'])
  return out.fillna({c: 0.0 for c in out.columns if c.endswith('_std')})


def order_list(agg):
  known = [o for o in ('none', 'total', 'lamport') if o in set(agg['ordering'])]
  return known + sorted(set(agg['ordering']) - set(known))


def scen_title(sc):
  return 'atraso %g ms, jitter %g ms, perda %g%%' % (sc[0], sc[1], round(sc[2] * 100, 2))


def scen_tag(sc):
  return 'd%g_j%g_l%g' % (sc[0], sc[1], round(sc[2] * 100, 2))


def fmt(m, s, nd=1):
  if pd.isna(m):
    return '-'
  return ('%.*f ± %.*f' % (nd, m, nd, s)) if s and not pd.isna(s) else ('%.*f' % (nd, m))


def theory(o, k):
  k = np.asarray(k, dtype=float)
  if o == 'none':
    return 2 * (k - 1)
  if o == 'lamport':
    return 2 * (k ** 2 - 1)
  return None


def loglog_slope(x, y):
  x, y = np.asarray(x, float), np.asarray(y, float)
  ok = (x > 0) & (y > 0)
  if ok.sum() < 3:
    return None
  return float(np.polyfit(np.log(x[ok]), np.log(y[ok]), 1)[0])


def line(ax, a, orderings, ycol, ylabel, logy=False):
  for o in orderings:
    s = a[a.ordering == o].sort_values('n_peers')
    if s.empty:
      continue
    ax.errorbar(s.n_peers, s[ycol + '_mean'], yerr=s[ycol + '_std'], label=label(o), color=color(o),
                marker=MARKERS.get(o, 'D'), capsize=3, lw=1.8)
  ax.set_xlabel('número de pares (N)')
  ax.set_ylabel(ylabel)
  ax.grid(alpha=.3)
  if logy:
    ax.set_yscale('log')
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: '%g' % v))
    ax.yaxis.set_minor_formatter(FuncFormatter(lambda v, _: '%g' % v if v in (2, 5, 20, 50, 200, 500) else ''))
  ns = sorted(a.n_peers.unique())
  ax.set_xticks(ns)


def fig_consistency(a, orderings, sc, figdir):
  fig, ax = plt.subplots(2, 2, figsize=(11, 8))
  for o in orderings:
    s = a[a.ordering == o].sort_values('n_peers')
    ax[0, 0].plot(s.n_peers, 100.0 * s.consistent_runs / s.runs, color=color(o), marker=MARKERS.get(o, 'D'), lw=1.8,
                  label=label(o))
  ax[0, 0].set_ylim(-5, 105)
  ax[0, 0].set_ylabel('sessões com réplicas idênticas (%)')
  ax[0, 0].set_title('(a) consistência final das réplicas')
  line(ax[0, 1], a, orderings, 'distinct_states', 'estados finais distintos')
  ns = sorted(a.n_peers.unique())
  ax[0, 1].plot(ns, ns, ls=':', color='gray', label='pior caso (1 estado por réplica)')
  ax[0, 1].set_title('(b) estados finais distintos (1 = consistente)')
  line(ax[1, 0], a, orderings, 'unordered_pct', 'posições com entrega divergente (%)')
  ax[1, 0].set_title('(c) "rodadas fora de ordem" (% das posições)')
  line(ax[1, 1], a, orderings, 'max_inverted_pairs_pct', 'pares de operações trocados (%)')
  ax[1, 1].set_title('(d) pares trocados vs. par 0 (Kendall tau)')
  for x in ax.flat:
    x.set_xticks(ns)
    x.set_xlabel('número de pares (N)')
    x.grid(alpha=.3)
  ax[0, 0].legend(fontsize=8, loc='lower right')
  fig.suptitle('Consistência — ' + scen_title(sc) + '  (média ± dp entre rodadas)')
  fig.tight_layout()
  p = os.path.join(figdir, 'fig1_consistencia_%s.png' % scen_tag(sc))
  fig.savefig(p, dpi=160)
  plt.close(fig)
  return p


def fig_latency(a, orderings, sc, figdir):
  has_none = 'none' in orderings and len(orderings) > 1
  logy = has_none and a['lat_mean_ms_mean'].min() < 1 and a['lat_mean_ms_mean'].max() > 10
  rows = 2 if logy else 1
  fig, ax = plt.subplots(rows, 2, figsize=(11, 4.4 * rows), squeeze=False)
  sfx = ' (escala log)' if logy else ''
  line(ax[0, 0], a, orderings, 'lat_mean_ms', 'latência média (ms)', logy)
  ax[0, 0].set_title('latência média' + sfx)
  line(ax[0, 1], a, orderings, 'lat_p95_worst_ms', 'latência p95 do pior par (ms)', logy)
  ax[0, 1].set_title('latência p95 (pior par)' + sfx)
  ax[0, 0].legend(fontsize=8)
  if rows == 2:
    ordered = [o for o in orderings if o != 'none']
    line(ax[1, 0], a, ordered, 'lat_mean_ms', 'latência média (ms)')
    ax[1, 0].set_title('latência média, só políticas ordenadas (escala linear)')
    line(ax[1, 1], a, ordered, 'lat_p95_worst_ms', 'latência p95 do pior par (ms)')
    ax[1, 1].set_title('latência p95, só políticas ordenadas (escala linear)')
    for x in ax[1]:
      x.set_ylim(bottom=0)
  fig.suptitle('Latência até a entrega da própria operação — ' + scen_title(sc) + '  (média ± dp)')
  fig.tight_layout()
  p = os.path.join(figdir, 'fig2_latencia_%s.png' % scen_tag(sc))
  fig.savefig(p, dpi=160)
  plt.close(fig)
  return p


def fig_messages(a, orderings, sc, figdir):
  fig, ax = plt.subplots(1, 2, figsize=(13, 4.8), gridspec_kw={'width_ratios': [1, 1.4]})
  line(ax[0], a, orderings, 'dg_per_op', 'datagramas por operação (escala log)', logy=True)
  ns = np.array(sorted(a.n_peers.unique()))
  for o in ('none', 'lamport'):
    t = theory(o, ns)
    if o in orderings and t is not None:
      ax[0].plot(ns, t, ls='--', color=color(o), alpha=.5,
                 label='teoria sem perda: ' + ('2(N−1)' if o == 'none' else '2(N²−1)'))
  ax[0].set_title('(a) custo total em datagramas')
  ax[0].legend(fontsize=7)
  pos, labels, groups = [], [], []
  bottoms = {}
  x = 0
  for n in ns:
    start = x
    for o in orderings:
      s = a[(a.ordering == o) & (a.n_peers == n)]
      if s.empty:
        continue
      b = 0.0
      for col, name, c in COMP:
        v = float(s['dgop_' + col[3:] + '_mean'].iloc[0])
        ax[1].bar(x, v, bottom=b, color=c, label=name if (n == ns[0] and o == orderings[0]) else None, width=.8)
        b += v
      pos.append(x)
      labels.append(o)
      bottoms[x] = b
      x += 1
    groups.append((n, (start + x - 1) / 2))
    x += 1
  ax[1].set_xticks(pos)
  ax[1].set_xticklabels(labels, rotation=60, ha='right', fontsize=8)
  top = max(bottoms.values()) if bottoms else 1
  for n, cx in groups:
    ax[1].text(cx, top * 1.03, 'N=%d' % n, ha='center', fontsize=9, fontweight='bold')
  ax[1].set_ylim(0, top * 1.12)
  ax[1].set_ylabel('datagramas por operação')
  ax[1].set_title('(b) composição do custo')
  ax[1].legend(fontsize=8, loc='upper left', bbox_to_anchor=(0.0, 0.93))
  ax[1].grid(axis='y', alpha=.3)
  fig.suptitle('Custo em mensagens — ' + scen_title(sc))
  fig.tight_layout()
  p = os.path.join(figdir, 'fig3_mensagens_%s.png' % scen_tag(sc))
  fig.savefig(p, dpi=160)
  plt.close(fig)
  return p


def fig_loss(agg, orderings, delay, jitter, figdir):
  sub = agg[(agg.delay_ms == delay) & (agg.jitter_ms == jitter)]
  n = sub.n_peers.max()
  sub = sub[sub.n_peers == n]
  fig, ax = plt.subplots(1, 3, figsize=(14, 4.2))
  for o in orderings:
    s = sub[sub.ordering == o].sort_values('loss')
    if s.empty:
      continue
    xs = 100 * s.loss
    ax[0].plot(xs, 100.0 * s.consistent_runs / s.runs, color=color(o), marker=MARKERS.get(o, 'D'), label=label(o))
    ax[1].errorbar(xs, s.lat_mean_ms_mean, yerr=s.lat_mean_ms_std, color=color(o), marker=MARKERS.get(o, 'D'),
                   capsize=3, label=label(o))
    ax[2].errorbar(xs, s.dg_per_op_mean, yerr=s.dg_per_op_std, color=color(o), marker=MARKERS.get(o, 'D'), capsize=3,
                   label=label(o))
  ax[0].set_ylim(-5, 105)
  ax[0].set_ylabel('sessões consistentes (%)')
  ax[1].set_ylabel('latência média (ms)')
  ax[2].set_ylabel('datagramas por operação')
  if 'none' in orderings and agg['lat_mean_ms_mean'].min() < 1:
    ax[1].set_yscale('log')
  for x in ax:
    x.set_xlabel('perda de datagramas (%)')
    x.grid(alpha=.3)
  ax[0].legend(fontsize=8)
  fig.suptitle('Efeito da perda de datagramas — N=%d, atraso %g ms, jitter %g ms' % (n, delay, jitter))
  fig.tight_layout()
  p = os.path.join(figdir, 'fig4_perda_d%g_j%g.png' % (delay, jitter))
  fig.savefig(p, dpi=160)
  plt.close(fig)
  return p


def tables(agg, orderings):
  md = []
  for sc, a in agg.groupby(SCEN):
    md.append('### Cenário: %s\n' % scen_title(sc))
    md.append('| ordenação | N | rodadas | sessões consistentes | estados distintos | posições divergentes (%) | '
              'pares trocados (%) | latência média (ms) | latência p95 (ms) | datagramas/op | ACKs de ordenação/op | '
              'reenvios+NACK/op |')
    md.append('|---|---|---|---|---|---|---|---|---|---|---|---|')
    for n in sorted(a.n_peers.unique()):
      for o in orderings:
        s = a[(a.ordering == o) & (a.n_peers == n)]
        if s.empty:
          continue
        r = s.iloc[0]
        md.append('| %s | %d | %d | %d/%d | %s | %s | %s | %s | %s | %s | %s | %s |' % (
          o, n, r.runs, r.consistent_runs, r.runs, fmt(r.distinct_states_mean, r.distinct_states_std, 2),
          fmt(r.unordered_pct_mean, r.unordered_pct_std, 1), fmt(r.max_inverted_pairs_pct_mean, r.max_inverted_pairs_pct_std, 2),
          fmt(r.lat_mean_ms_mean, r.lat_mean_ms_std, 1), fmt(r.lat_p95_worst_ms_mean, r.lat_p95_worst_ms_std, 1),
          fmt(r.dg_per_op_mean, r.dg_per_op_std, 1), fmt(r.dgop_policy_ack_mean, r.dgop_policy_ack_std, 1),
          fmt(r.dgop_extra_mean, r.dgop_extra_std, 1)))
    md.append('')
    if {'none', 'total', 'lamport'} & set(orderings) and 'none' in orderings:
      md.append('Custo relativo à ausência de ordenação (razão de datagramas/op e acréscimo de latência média):\n')
      md.append('| N | ' + ' | '.join('%s: msgs (×) | %s: latência (+ms)' % (o, o) for o in orderings if o != 'none') + ' |')
      md.append('|---|' + '---|---|' * (len(orderings) - 1))
      for n in sorted(a.n_peers.unique()):
        base = a[(a.ordering == 'none') & (a.n_peers == n)]
        if base.empty:
          continue
        cells = []
        for o in orderings:
          if o == 'none':
            continue
          s = a[(a.ordering == o) & (a.n_peers == n)]
          if s.empty:
            cells += ['-', '-']
          else:
            cells += ['%.1f×' % (s.dg_per_op_mean.iloc[0] / base.dg_per_op_mean.iloc[0]),
                      '+%.1f' % (s.lat_mean_ms_mean.iloc[0] - base.lat_mean_ms_mean.iloc[0])]
        md.append('| %d | %s |' % (n, ' | '.join(cells)))
      md.append('')
    if 'total' in orderings:
      md.append('Economia de ACKs do modo `total` (ACKs implícitos):\n')
      md.append('| N | ACKs evitados (%) | ACKs enviados/op (total) | ACKs enviados/op (lamport) |')
      md.append('|---|---|---|---|')
      for n in sorted(a.n_peers.unique()):
        t = a[(a.ordering == 'total') & (a.n_peers == n)]
        if t.empty:
          continue
        l = a[(a.ordering == 'lamport') & (a.n_peers == n)]
        md.append('| %d | %s | %.2f | %s |' % (n, fmt(t.acks_saved_pct_mean.iloc[0], t.acks_saved_pct_std.iloc[0], 1),
                                              t.dgop_policy_ack_mean.iloc[0] / max(1, n - 1),
                                              ('%.2f' % (l.dgop_policy_ack_mean.iloc[0] / max(1, n - 1))) if not l.empty else '-'))
      md.append('')
  return '\n'.join(md)


def findings(df, ok, agg, orderings):
  out = []
  bad = df[df.status != 'ok']
  out.append('Sessões: %d no total, %d válidas, %d incompletas/falhas (excluídas das médias).' % (len(df), len(ok), len(bad)))
  for o in orderings:
    s = ok[ok.ordering == o]
    if s.empty:
      continue
    out.append('- %s: %d/%d sessões com réplicas idênticas (%.0f%%).' % (label(o), s.consistent.sum(), len(s), 100 * s.consistent.mean()))
  for sc, a in agg.groupby(SCEN):
    out.append('\n[%s]' % scen_title(sc))
    for o in orderings:
      s = a[a.ordering == o].sort_values('n_peers')
      if len(s) < 2:
        continue
      sl = loglog_slope(s.n_peers, s.dg_per_op_mean)
      first, last = s.iloc[0], s.iloc[-1]
      msg = '- %s: datagramas/op de %.1f (N=%d) para %.1f (N=%d)' % (label(o), first.dg_per_op_mean, first.n_peers, last.dg_per_op_mean, last.n_peers)
      if sl is not None:
        msg += '; expoente ajustado em log-log ≈ %.2f (1 = linear, 2 = quadrático)' % sl
      msg += '; latência média %.1f ms → %.1f ms.' % (first.lat_mean_ms_mean, last.lat_mean_ms_mean)
      out.append(msg)
    if {'lamport', 'total'} <= set(a.ordering):
      n = a.n_peers.max()
      l = a[(a.ordering == 'lamport') & (a.n_peers == n)]
      t = a[(a.ordering == 'total') & (a.n_peers == n)]
      if not l.empty and not t.empty:
        out.append('- Em N=%d, `total` usa %.0f%% dos datagramas de `lamport` (%.1f vs %.1f por operação).' % (
          n, 100 * t.dg_per_op_mean.iloc[0] / l.dg_per_op_mean.iloc[0], t.dg_per_op_mean.iloc[0], l.dg_per_op_mean.iloc[0]))
  return '\n'.join(out)


def main():
  ap = argparse.ArgumentParser(description='Tabelas e gráficos dos experimentos.')
  ap.add_argument('inputs', nargs='+', help='pastas com results.csv (ou arquivos CSV)')
  ap.add_argument('--out', default=None, help='pasta de saída (padrão: <primeira pasta>/analysis)')
  args = ap.parse_args()
  df = prepare(load(args.inputs))
  out = args.out or os.path.join(args.inputs[0] if os.path.isdir(args.inputs[0]) else os.path.dirname(args.inputs[0]), 'analysis')
  figdir = os.path.join(out, 'figs')
  os.makedirs(figdir, exist_ok=True)
  ok = df[df.status == 'ok']
  if ok.empty:
    raise SystemExit('nenhuma sessão válida (status=ok) nos dados')
  agg = aggregate(ok)
  orderings = order_list(agg)
  agg.to_csv(os.path.join(out, 'aggregated.csv'), index=False)
  files = []
  for sc, a in agg.groupby(SCEN):
    files += [fig_consistency(a, orderings, sc, figdir), fig_latency(a, orderings, sc, figdir),
              fig_messages(a, orderings, sc, figdir)]
  for (d, j), g in agg.groupby(['delay_ms', 'jitter_ms']):
    if g['loss'].nunique() > 1:
      files.append(fig_loss(agg, orderings, d, j, figdir))
  md = tables(agg, orderings)
  with open(os.path.join(out, 'tables.md'), 'w') as f:
    f.write(md + '\n')
  fi = findings(df, ok, agg, orderings)
  with open(os.path.join(out, 'findings.txt'), 'w') as f:
    f.write(fi + '\n')
  print(fi + '\n')
  print(md)
  print('\nFiguras:\n  ' + '\n  '.join(files))
  print('Arquivos em', out)


if __name__ == '__main__':
  main()
