# Avaliação experimental (Parte 3) — guia de execução na AWS

Objetivo: **medir consistência e latência variando o número de pares (N), comparar o custo em mensagens
das políticas de ordenação e gerar gráficos**. Nada do código existente foi alterado: os scripts desta
pasta reaproveitam o `Coordinator` de `comparisonServer.py`.

| Arquivo | Onde roda | Para quê |
|---|---|---|
| `start_peers.sh` / `stop_peers.sh` | cada instância de pares | sobe/para vários pares por instância (portas distintas) |
| `run_experiments.py` | instância do coordenador | varre N × política × perda × rodadas → `results.csv` |
| `analyze.py` | seu notebook (ou qualquer lugar com Python) | `results.csv` → tabelas Markdown + gráficos PNG |

## 0. O que será medido

| Pergunta | Métrica (coluna do CSV) | Como é obtida |
|---|---|---|
| As réplicas ficaram iguais? | `consistent`, `distinct_states` | hash do estado final de cada réplica, comparado pelo coordenador |
| Quão fora de ordem foi a entrega? | `unordered_pct`, `max_inverted_pairs_pct` | compara as sequências entregues com a do par 0 |
| Quanto custa em latência? | `lat_mean_ms`, `lat_p95_worst_ms` | tempo entre o par enviar uma operação e entregá-la a si mesmo (relógio monotônico **local**, não precisa sincronizar relógios entre instâncias) |
| Quanto custa em mensagens? | `dg_per_op` e `dg_*` | datagramas UDP por operação, separados em dados, ACKs da ordenação, ACKs do transporte, reenvios e NACKs |

Variáveis: **N** (2, 3, 4, 6, 8), **política** (`none`, `total`, `lamport`), **perda** (0, 2%, 5%, 10%) e
**rodadas** (≥ 5 repetições de cada combinação, em ordem embaralhada para não enviesar por horário).

Contas que servem de "gabarito" para os gráficos (sem perda; cada datagrama recebido gera 1 ACK de transporte):

- `none`: 1 multicast por operação → (N−1) datagramas + (N−1) ACKs = **2(N−1)** por operação.
- `lamport`: 1 dado + N ACKs de ordenação, cada um para N−1 destinos → (N+1)(N−1) = N²−1, vezes 2 com o ACK do transporte = **2(N²−1)**.
- `total`: fica entre os dois, porque omite ACKs quando o processo já mandou algo mais novo (ACK implícito); quanto mais gente desenhando ao mesmo tempo, mais ACKs economizados.

## 1. Infraestrutura

1. Crie instâncias (sugestão: `t3.small`, 2 vCPU) em **regiões diferentes** (ex.: `sa-east-1`, `us-east-1`, `eu-west-1`),
   com **IP público** (Elastic IP na instância do coordenador, para o IP não mudar se ela for reiniciada).
2. Uma instância será o **coordenador** (GroupMngr + `run_experiments.py`). Pode ser uma pequena e extra, ou uma das de pares.
3. Para chegar a N = 8 sem 8 instâncias, rode **2 pares por instância** (o script faz isso). Evite mais de ~2 pares por vCPU,
   senão a medida de latência passa a medir CPU, não rede. Confira com `top` durante um teste.
4. *Security groups* (origem: os IPs públicos das suas instâncias, ou `0.0.0.0/0` se for só para o experimento):

   | Instância | Entrada |
   |---|---|
   | coordenador | TCP **5680** (GroupMngr) e TCP **5678** (devolução dos logs) |
   | pares | UDP **6800–6819** (dados) e TCP **5700–5719** (controle) |

   **Se o seu SG só permite 5678–5680** (restrição do ambiente): nas instâncias de pares use
   `TCP_BASE=5678 UDP_BASE=5678 experiments/start_peers.sh <IP-COORD> 3` (até 3 pares por instância: TCP 5678–5680 e
   **UDP 5678–5680, que também precisam estar liberados**). Não coloque pares na instância do coordenador, que já usa TCP 5678 e 5680.

   (a porta HTTP 8000+ só é necessária se quiserem abrir o quadro no navegador.)
5. (Opcional, útil para a discussão) libere ICMP e meça o RTT entre as regiões: `ping -c 20 <ip-do-outro-par>`.
   Anote os RTTs: eles são o "gabarito" da latência (uma entrega custa ≈ 1 ida e volta ao par mais distante).

## 2. Código nas instâncias

Em **todas** as instâncias (Ubuntu: `apt`; Amazon Linux: `dnf`):

```bash
sudo apt-get update && sudo apt-get install -y git tmux python3     # Amazon Linux: sudo dnf install -y git tmux
git clone <URL-DO-REPOSITORIO> && cd <repositorio>                  # depois de dar push na pasta experiments/
```

Use **`tmux`** em todas as sessões SSH: se a conexão do navegador cair, o experimento continua rodando
(`tmux new -s exp`; para voltar: `tmux attach -t exp`).

Só o coordenador precisa de `pip install pillow` e **apenas** se quiser comparação de imagens (`--images`).
`matplotlib/pandas` são necessários só onde rodar `analyze.py`.

## 3. Subir o ambiente

**Coordenador** (terminal 1, dentro do `tmux`):

```bash
python3 GroupMngr.py
```

**Cada instância de pares** (`<IP-COORD>` = IP público do coordenador; 2 pares por instância):

```bash
experiments/start_peers.sh <IP-COORD> 2          # anuncia o IP público (obrigatório entre regiões)
tail -n 2 logs/peer0.log                         # deve mostrar "Registered with group manager ..."
```

Para parar: `experiments/stop_peers.sh`.

**Verificação** (coordenador, terminal 2):

```bash
python3 experiments/run_experiments.py --check
# esperado: "8 pares vivos em 4 hosts" (ou o total que você subiu)
```

**Teste de fumaça** (1 minuto; confirma rede, portas e devolução dos logs):

```bash
python3 experiments/run_experiments.py --n-list 2,4 --runs 1 --ops 30 --warmup 0 --out experiments/results/fumaca
```

Cada sessão deve terminar com `status=ok`. Se aparecer "Timeout: só X de Y logs", veja a seção de problemas abaixo.

## 4. Experimentos

Em ambos: `--delay 0 --jitter-list 0` (padrão) — **na nuvem a latência e o jitter são reais**, não emulados.
Use `--seed` para que os bots desenhem o mesmo conteúdo em todas as políticas (a rodada *r* usa `seed + r`).

### Experimento A — variar o número de pares (rede real, sem perda)

```bash
python3 experiments/run_experiments.py \
  --n-list 2,3,4,6,8 --orderings none,total,lamport --runs 5 --ops 100 --clear 0.03 --seed 42 \
  --order-ips <IP-regiao1>,<IP-regiao2>,<IP-regiao3>,<IP-regiao4> \
  --label "A: sem perda, 4 instancias em 3 regioes" \
  --out experiments/results/expA
```

`--order-ips` define a ordem dos hosts na escolha dos pares: com N crescente os pares são **espalhados em
round-robin** entre as instâncias (N=2 → dois hosts diferentes; N=8 → todos). Duração: ≈ 75 sessões × 10–15 s ≈ 15–20 min.

### Experimento B — efeito da perda de datagramas (N fixo)

```bash
python3 experiments/run_experiments.py \
  --n-list 6 --orderings none,total,lamport --loss-list 0,0.02,0.05,0.10 --runs 5 --ops 100 --seed 42 \
  --order-ips <mesma-ordem-do-A> --label "B: N=6, perda emulada" --out experiments/results/expB
```

A perda é emulada no aplicativo (descarta datagramas antes de enviá-los), por cima da rede real; exercita o
protocolo de NACK/retransmissão e mostra o custo da ordenação quando a rede é ruim.

### (Opcional) Experimento C — geografia

Repita o A só com pares de **uma** região (rode `stop_peers.sh` nas demais; o coordenador remove sozinho os pares
que não respondem) e compare a latência com a do A. Mostra o argumento de "escalabilidade geográfica" do enunciado.

## 5. Trazer os resultados e gerar os gráficos

```bash
# no seu notebook (se tiver chave SSH):
scp -r -i chave.pem ubuntu@<IP-COORD>:~/<repositorio>/experiments/results/expA ./experiments/results/
scp -r -i chave.pem ubuntu@<IP-COORD>:~/<repositorio>/experiments/results/expB ./experiments/results/
# sem scp (terminal do navegador): `cat experiments/results/expA/results.csv` e cole num arquivo local de mesmo nome.

pip install pandas matplotlib numpy
python experiments/analyze.py experiments/results/expA                       # tabelas + fig1..fig3
python experiments/analyze.py experiments/results/expB                       # + fig4 (efeito da perda)
```

Saída em `<pasta>/analysis/`: `tables.md` (cole no README), `findings.txt` (resumo numérico),
`aggregated.csv` e `figs/*.png`:

| Figura | Mostra |
|---|---|
| `fig1_consistencia_*` | % de sessões com réplicas idênticas, nº de estados distintos, posições divergentes e pares trocados × N |
| `fig2_latencia_*` | latência média e p95 × N (log com `none`; linear só com as políticas ordenadas) |
| `fig3_mensagens_*` | datagramas/operação × N com as curvas teóricas, e a composição do custo (dados, ACKs, reenvios, NACKs) |
| `fig4_perda_*` | consistência, latência e custo × % de perda |

Versione `results.csv`, `meta.json` e `analysis/` (são pequenos); as subpastas por sessão (`summary.json`) são opcionais.

## 6. Como interpretar (roteiro para o README)

1. **Consistência.** Esperado: `total` e `lamport` com 100% das sessões idênticas em todo N e perda; `none` divergindo na
   maioria das sessões, com mais divergência quanto maior N. Ressalvas honestas: (i) `none` pode dar réplicas iguais por acaso
   quando as operações comutam (daí `--clear 0.03` e borracha, que tornam a ordem relevante); (ii) **zero divergências em *n* sessões
   não prova a corretude** — com *n* = 60 o limite superior de 95% para a taxa de falha é ≈ 3/*n* = 5% (regra dos três).
   A prova vem do argumento do algoritmo e de `tests/test_ordering.py`; os experimentos são a evidência empírica complementar.
2. **Latência.** Esperado: `none` ≈ 0 (entrega a si mesmo na hora) e as políticas ordenadas ≈ uma ida e volta ao par mais
   distante, crescendo com N porque a entrega espera o **mais lento** de N−1 pares. Compare com os RTTs medidos no passo 1.5.
   **Cuidado:** a métrica é o tempo até a *própria* entrega, então `none` parece "grátis" porque não espera ninguém; o que ele
   perde é a convergência (veja a consistência). Diga isso na análise.
3. **Mensagens.** Esperado: `none` ~ linear em N, `lamport` ~ quadrático (expoente ajustado ≈ 2 em `findings.txt`), `total` abaixo
   de `lamport`; a diferença é a economia de ACKs implícitos (tabela "Economia de ACKs"). Reenvios e NACKs crescem com a perda (`fig4`).
4. **Conclusão para a Parte 4.** O custo O(N²) e a espera pelo par mais lento são a motivação de um mecanismo mais leve.
5. **Limitações para citar:** rede e CPU compartilhadas (instâncias burstable), poucas rodadas, 1 carga de trabalho (bots),
   perda emulada no app (não no kernel), latência medida só até a entrega local.

### Se a Parte 4 criar uma nova política

Registre-a em `ordering.POLICIES` e rode com `--orderings none,total,lamport,<nome>`: o coordenador repassa o nome
no `cfg` e `analyze.py` a inclui automaticamente em todas as tabelas e gráficos (cor e legenda próprias).

## 7. Problemas comuns

| Sintoma | Causa provável |
|---|---|
| `--check` mostra menos pares que o esperado | par não registrou (veja `logs/peerK.log`), ou *security group* do **coordenador** sem TCP 5680 |
| `par ... não responde; removendo do grupo` | porta TCP de controle do par bloqueada no *security group* (confirme com `nc -zv -w3 <ip> <porta>` a partir do coordenador), ou o par caiu |
| `Timeout: só X de Y logs` | TCP **5678** do coordenador fechado para os pares, ou um par ficou bloqueado (o coordenador imprime "esperava pelos processos ..."); a sessão é abortada e marcada `incomplete` |
| Sessões demoram muito / latência estranha | CPU saturada (`top`), muitos pares por vCPU, créditos de CPU esgotados |
| Pares da **mesma** instância não se enxergam | UDP para o próprio IP público pode não voltar; teste o fumaça e, se falhar, use 1 par por instância ou `start_peers.sh <IP-COORD> 2 local` quando todas estiverem na mesma VPC/região |
| IP do coordenador mudou | use Elastic IP; refaça `start_peers.sh` com o IP novo |
