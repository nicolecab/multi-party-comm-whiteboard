### Cenário: atraso 0 ms, jitter 0 ms, perda 0%

| ordenação | N | rodadas | sessões consistentes | estados distintos | posições divergentes (%) | pares trocados (%) | latência média (ms) | latência p95 (ms) | datagramas/op | ACKs de ordenação/op | reenvios+NACK/op |
|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 3 | 5 | 2/5 | 1.80 ± 0.84 | 4.1 ± 1.3 | 0.01 ± 0.00 | 0.1 | 0.2 ± 0.0 | 4.0 | 0.0 | 0.0 |
| total | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 0.8 ± 0.0 | 1.0 ± 0.1 | 11.8 ± 0.0 | 3.9 ± 0.0 | 0.0 ± 0.0 |
| lamport | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 1.5 ± 1.6 | 7.9 ± 15.4 | 16.0 | 6.0 | 0.0 |

Custo relativo à ausência de ordenação (razão de datagramas/op e acréscimo de latência média):

| N | total: msgs (×) | total: latência (+ms) | lamport: msgs (×) | lamport: latência (+ms) |
|---|---|---|---|---|
| 3 | 2.9× | +0.6 | 4.0× | +1.4 |

Economia de ACKs do modo `total` (ACKs implícitos):

| N | ACKs evitados (%) | ACKs enviados/op (total) | ACKs enviados/op (lamport) |
|---|---|---|---|
| 3 | 2.5 ± 0.4 | 1.95 | 3.00 |

### Cenário: atraso 0 ms, jitter 0 ms, perda 2%

| ordenação | N | rodadas | sessões consistentes | estados distintos | posições divergentes (%) | pares trocados (%) | latência média (ms) | latência p95 (ms) | datagramas/op | ACKs de ordenação/op | reenvios+NACK/op |
|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 3 | 5 | 1/5 | 2.20 ± 0.84 | 17.4 ± 3.1 | 0.07 ± 0.03 | 0.2 ± 0.1 | 0.5 ± 0.4 | 4.1 ± 0.0 | 0.0 | 0.1 ± 0.0 |
| total | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 5.2 ± 1.9 | 79.6 ± 49.7 | 11.8 ± 0.2 | 3.8 ± 0.1 | 0.2 ± 0.0 |
| lamport | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 10.2 ± 3.9 | 144.9 ± 49.7 | 16.3 ± 0.0 | 6.0 | 0.3 ± 0.0 |

Custo relativo à ausência de ordenação (razão de datagramas/op e acréscimo de latência média):

| N | total: msgs (×) | total: latência (+ms) | lamport: msgs (×) | lamport: latência (+ms) |
|---|---|---|---|---|
| 3 | 2.9× | +5.0 | 4.0× | +10.0 |

Economia de ACKs do modo `total` (ACKs implícitos):

| N | ACKs evitados (%) | ACKs enviados/op (total) | ACKs enviados/op (lamport) |
|---|---|---|---|
| 3 | 5.6 ± 2.1 | 1.89 | 3.00 |

### Cenário: atraso 0 ms, jitter 0 ms, perda 5%

| ordenação | N | rodadas | sessões consistentes | estados distintos | posições divergentes (%) | pares trocados (%) | latência média (ms) | latência p95 (ms) | datagramas/op | ACKs de ordenação/op | reenvios+NACK/op |
|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 3 | 5 | 1/5 | 2.60 ± 0.89 | 36.2 ± 6.8 | 0.22 ± 0.08 | 0.2 ± 0.2 | 0.6 ± 0.9 | 4.2 ± 0.0 | 0.0 | 0.2 ± 0.0 |
| total | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 28.3 ± 10.0 | 205.3 ± 49.3 | 11.5 ± 0.2 | 3.5 ± 0.1 | 0.6 ± 0.0 |
| lamport | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 30.6 ± 6.3 | 222.8 ± 24.9 | 16.9 ± 0.1 | 6.0 | 0.8 ± 0.1 |

Custo relativo à ausência de ordenação (razão de datagramas/op e acréscimo de latência média):

| N | total: msgs (×) | total: latência (+ms) | lamport: msgs (×) | lamport: latência (+ms) |
|---|---|---|---|---|
| 3 | 2.7× | +28.1 | 4.0× | +30.4 |

Economia de ACKs do modo `total` (ACKs implícitos):

| N | ACKs evitados (%) | ACKs enviados/op (total) | ACKs enviados/op (lamport) |
|---|---|---|---|
| 3 | 13.7 ± 2.6 | 1.73 | 3.00 |

### Cenário: atraso 0 ms, jitter 0 ms, perda 10%

| ordenação | N | rodadas | sessões consistentes | estados distintos | posições divergentes (%) | pares trocados (%) | latência média (ms) | latência p95 (ms) | datagramas/op | ACKs de ordenação/op | reenvios+NACK/op |
|---|---|---|---|---|---|---|---|---|---|---|---|
| none | 3 | 5 | 0/5 | 3.00 | 63.3 ± 6.5 | 0.63 ± 0.12 | 0.3 ± 0.3 | 1.8 ± 3.7 | 4.4 ± 0.1 | 0.0 | 0.4 ± 0.1 |
| total | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 77.9 ± 12.6 | 282.6 ± 22.9 | 10.4 ± 0.3 | 2.7 ± 0.2 | 1.0 ± 0.1 |
| lamport | 3 | 5 | 5/5 | 1.00 | 0.0 | 0.00 | 100.9 ± 16.8 | 308.9 ± 33.2 | 17.9 ± 0.2 | 6.0 | 1.8 ± 0.1 |

Custo relativo à ausência de ordenação (razão de datagramas/op e acréscimo de latência média):

| N | total: msgs (×) | total: latência (+ms) | lamport: msgs (×) | lamport: latência (+ms) |
|---|---|---|---|---|
| 3 | 2.3× | +77.6 | 4.0× | +100.6 |

Economia de ACKs do modo `total` (ACKs implícitos):

| N | ACKs evitados (%) | ACKs enviados/op (total) | ACKs enviados/op (lamport) |
|---|---|---|---|
| 3 | 33.4 ± 4.7 | 1.33 | 3.00 |

