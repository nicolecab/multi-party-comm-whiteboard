### Cenário: atraso 0 ms, jitter 0 ms, perda 0%

| ordenação | N | rodadas | sessões consistentes | estados distintos | posições divergentes (%) | pares trocados (%) | latência média (ms) | latência p95 (ms) | datagramas/op | ACKs de ordenação/op | reenvios+NACK/op |
|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 2 | 5 | 3/5 | 1.40 ± 0.55 | 1.6 ± 1.3 | 0.01 ± 0.01 | 0.1 ± 0.0 | 0.2 ± 0.0 | 2.0 | 0.0 | 0.0 |
| total | 2 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 1.0 ± 0.6 | 2.0 ± 2.4 | 4.0 ± 0.0 | 1.0 ± 0.0 | 0.0 |
| lamport | 2 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 0.8 ± 0.0 | 0.9 ± 0.0 | 6.0 | 2.0 | 0.0 |
| none | 3 | 5 | 3/5 | 1.80 ± 1.10 | 2.9 ± 1.3 | 0.01 ± 0.00 | 0.2 ± 0.0 | 0.2 ± 0.1 | 4.0 | 0.0 | 0.0 |
| total | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 1.0 ± 0.6 | 3.6 ± 5.9 | 11.8 ± 0.1 | 3.9 ± 0.0 | 0.0 |
| lamport | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 0.8 ± 0.1 | 1.3 ± 0.5 | 16.0 | 6.0 | 0.0 |

Custo relativo à ausência de ordenação (razão de datagramas/op e acréscimo de latência média):

| N | total: msgs (×) | total: latência (+ms) | lamport: msgs (×) | lamport: latência (+ms) |
|---|---|---|---|---|
| 2 | 2.0× | +0.9 | 3.0× | +0.6 |
| 3 | 2.9× | +0.9 | 4.0× | +0.7 |

Economia de ACKs do modo `total` (ACKs implícitos):

| N | ACKs evitados (%) | ACKs enviados/op (total) | ACKs enviados/op (lamport) |
|---|---|---|---|
| 2 | 1.6 ± 1.0 | 0.98 | 2.00 |
| 3 | 3.0 ± 0.7 | 1.94 | 3.00 |

