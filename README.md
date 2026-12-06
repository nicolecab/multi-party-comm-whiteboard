# Whiteboard colaborativo sobre multicast com ordenação total

Este trabalho parte do *template* **MPComm** (comunicação multiparte por UDP, sem coordenação) e dá significado às mensagens: os processos mantêm, cada um, uma **réplica de um quadro branco (whiteboard) compartilhado**, e as mensagens multicast levam as **operações de desenho** (trechos de traço, borracha, limpar). Várias pessoas desenham ao mesmo tempo, cada uma na interface web do seu processo, e todos os quadros precisam terminar iguais.

Isso só funciona se **todas as réplicas aplicarem as operações na mesma ordem**. Por isso o sistema implementa um **multicast totalmente ordenado com relógios lógicos de Lamport**, sobre uma camada de **canais confiáveis e FIFO sobre UDP**. Um coordenador de experimentos compara as réplicas ao fim de cada sessão e mostra o que acontece com e sem ordenação.

![Interface web de um processo](docs/img/ui.png)

---

## Sumário

1. [Por que a ordem das mensagens é crítica num whiteboard](#1-por-que-a-ordem-das-mensagens-é-crítica-num-whiteboard)
2. [Arquitetura](#2-arquitetura)
3. [Protocolos](#3-protocolos)
4. [Ciclo de uma sessão](#4-ciclo-de-uma-sessão)
5. [O que mudou em relação aos códigos base](#5-o-que-mudou-em-relação-aos-códigos-base)
6. [Como executar](#6-como-executar)
7. [Experimentos e resultados](#7-experimentos-e-resultados) · [Rede real em Docker](#71-rede-real-entre-contêineres-em-duas-regiões) · [Testes automatizados](#73-testes-automatizados)
8. [Limitações e trabalhos futuros](#8-limitações-e-trabalhos-futuros)
9. [Referências](#9-referências)

---

## 1. Por que a ordem das mensagens é crítica num whiteboard

O quadro é desenhado em camadas: cada operação pinta por cima do que já existe. Logo, **operações concorrentes não comutam**:

| Situação | Ordem A | Ordem B |
|---|---|---|
| Traço azul e borracha (traço na cor do fundo) no mesmo lugar | azul, depois borracha → **buraco** no azul | borracha, depois azul → azul **intacto** |
| Dois traços que se cruzam | o vermelho fica **por cima** | o amarelo fica **por cima** |
| Um traço e um "Limpar" | o traço **some** | o traço **fica** no quadro limpo |

Se cada processo aplica as mensagens na ordem em que elas chegaram pela rede, e a latência varia (como numa rede geograficamente distribuída), cada réplica passa por uma sequência diferente de estados e **os quadros divergem para sempre** — não há mensagem posterior que os reconcilie.

Experimento real com 4 processos desenhando automaticamente e limpando o quadro de vez em quando, sem ordenação: o traço laranja chegou **depois** da última limpeza nos processos 2 e 3 e **antes** dela nos processos 0 e 1, onde foi apagado; o traço roxo foi cortado pela limpeza num ponto diferente em cada réplica.

![Sem ordenação: um traço sobrevive à limpeza em algumas réplicas](docs/img/bots-clear-none.png)

Mesma carga (mesmos traços), com ordenação total: todas as réplicas idênticas (mesmo resumo de estado).

![Com ordenação total: réplicas idênticas](docs/img/bots-clear-total.png)

Por isso o whiteboard é um bom exemplo de **máquina de estados replicada**: o estado é uma função determinística da *sequência* de operações. Mesmas operações na mesma ordem ⇒ mesmo quadro.

---

## 2. Arquitetura

```mermaid
flowchart LR
  B(["navegador"])
  subgraph P["Processo par i"]
    direction TB
    W["webui.py<br/>HTTP + SSE"]
    O["ordering.py<br/>ordenação total (Lamport)"]
    T["transport.py<br/>canais confiáveis e FIFO"]
    A["whiteboard.py<br/>réplica do quadro"]
    W -->|"operação do usuário"| O
    O <--> T
    O -->|"entrega na ordem total"| A
    A -->|"operação entregue"| W
  end
  B <-->|"POST /op<br/>GET /events"| W
  T <-->|"UDP: dados e ACKs"| X["outros pares<br/>(mesma estrutura)"]
  subgraph S["Instância dos servidores"]
    GM["GroupMngr.py<br/>gerenciador de grupo"]
    CS["comparisonServer.py<br/>coordenador + comparação"]
  end
  P -.->|"registro"| GM
  CS -.->|"lista de pares"| GM
  CS <-.->|"controle (início, fim, abortar)<br/>e logs de entrega"| P
```

Cada processo par é organizado em **camadas**, cada uma com uma responsabilidade:

| Camada | Arquivo | Oferece para a camada de cima | Supõe da camada de baixo |
|---|---|---|---|
| Interface | [`webui.py`](webui.py), [`static/`](static/) | página do whiteboard; ponte navegador ↔ processo | — |
| Aplicação | [`whiteboard.py`](whiteboard.py) | réplica do quadro: valida e aplica operações | entrega na mesma ordem em todos |
| Ordenação | [`ordering.py`](ordering.py) | multicast **totalmente ordenado** (ou sem ordenação, para comparar) | canais confiáveis e FIFO |
| Transporte | [`transport.py`](transport.py) | canais ponto a ponto **confiáveis e FIFO** | UDP (pode perder, duplicar, reordenar) |

Os demais arquivos:

| Arquivo | Papel |
|---|---|
| [`peerCommunicatorUDP.py`](peerCommunicatorUDP.py) | o processo par: monta as camadas, registra-se no grupo, atende o coordenador, roda os "bots" |
| [`GroupMngr.py`](GroupMngr.py) | gerenciador de grupo (registro e descoberta de pares) |
| [`comparisonServer.py`](comparisonServer.py) | coordenador: inicia sessões, coleta os logs e compara as réplicas (ordem, estado, imagem) |
| [`constMP.py`](constMP.py) | configuração (endereços e portas; sobrescrevível por variáveis `MPC_*`) |
| [`netutil.py`](netutil.py) | mensagens TCP em JSON com *framing* |
| [`run_local.py`](run_local.py) | sobe tudo numa máquina só |
| [`docker/`](docker/) | imagem e `compose.yml` com cinco pares em duas "regiões" (latência emulada pelo kernel) |
| [`tests/`](tests/) | testes automatizados (seção 7.3) |
| [`docs/`](docs/) | figuras deste documento e tabela completa da varredura de jitter |
| [`legacy/paint.js`](legacy/paint.js) | código original do whiteboard (componente A-Frame), mantido para referência |

**O navegador não participa do protocolo de grupo.** Ele envia as operações do usuário ao seu processo local e desenha no quadro "oficial" apenas o que o processo **entregou**. Assim, o que a pessoa vê é exatamente a réplica do seu processo.

---

## 3. Protocolos

### 3.1 Transporte: canais confiáveis e FIFO sobre UDP ([`transport.py`](transport.py))

O algoritmo de ordenação total pressupõe que toda mensagem chega, uma única vez, e na ordem em que foi enviada por cada origem. O UDP não garante nada disso, então cada par (origem → destino) tem um canal com:

- **número de sequência** por destino (1, 2, 3, …) em cada datagrama de dados;
- **entrega em ordem**: mensagens adiantadas ficam num buffer até a lacuna ser preenchida; duplicatas são descartadas;
- **ACK cumulativo** ("recebi tudo até *q*") a cada datagrama recebido (inclusive duplicatas, caso o ACK anterior tenha se perdido);
- **retransmissão** do que não foi confirmado após um *timeout* (RTO), ajustado ao atraso configurado; a partir da 3ª tentativa o timeout dobra a cada vez (até 3 s), para que um destino que morreu não receba uma enxurrada de pacotes.

Todo datagrama carrega o **número da sessão**. Pacotes de uma sessão que este processo ainda não iniciou (outro par recebeu o sinal de início antes) ficam guardados e são processados no início; pacotes de sessões antigas são descartados. Isso substitui o *handshake* do template, que tinha uma condição de corrida (mensagens de dados podiam chegar antes do fim do handshake e ser interpretadas como controle).

Formato (JSON):

```text
dados: {"s": sessão, "f": id_origem, "k": "D", "q": seq, "b": corpo}
ack:   {"s": sessão, "f": id_origem, "k": "A", "a": maior_seq_recebido_em_ordem}
```

**Emulação de rede.** Para reproduzir numa máquina só o que acontece com processos em regiões diferentes da nuvem, a classe `NetEm` pode atrasar cada datagrama de saída (atraso base + *jitter* uniforme) e descartar uma fração deles. Com *jitter*, mensagens de origens diferentes chegam em ordens diferentes em cada destino.

### 3.2 Ordenação total com relógios de Lamport ([`ordering.py`](ordering.py))

Algoritmo de multicast totalmente ordenado (Tanenbaum & van Steen, §6.2), sobre os canais da camada anterior:

1. Cada processo *i* mantém um relógio lógico *Lᵢ*.
2. **Envio**: *Lᵢ ← Lᵢ + 1*; a mensagem recebe o carimbo *(Lᵢ, i)* e vai para todos os processos, inclusive o próprio.
3. **Recepção** de qualquer mensagem com carimbo *t*: *Lᵢ ← max(Lᵢ, t) + 1*. Mensagens de dados entram numa **fila de espera** (*hold-back queue*) ordenada pelo carimbo *(L, id)*; o id do processo desempata, então a ordem é **total**.
4. Ao receber dados, o processo envia um **ACK** carimbado para todos.
5. **Entrega**: a mensagem *m* no topo da fila é entregue à aplicação quando, de **cada** outro processo *q*, já chegou alguma mensagem (dados ou ACK) com carimbo **maior** que o de *m*.

Por que a regra 5 é segura: os canais são FIFO e os carimbos de cada processo crescem; se já chegou de *q* algo com carimbo maior que o de *m*, nada que *q* enviar depois pode ter carimbo menor. Logo nenhuma mensagem que deveria vir antes de *m* ainda está a caminho, e todos os processos entregam *m* na mesma posição.

**Otimização implementada (ACK implícito).** O ACK do passo 4 só é enviado se o processo ainda não mandou para o grupo nenhuma mensagem com carimbo maior que o da mensagem recebida — se já mandou, essa mensagem anterior cumpre o papel de ACK. Quando várias pessoas desenham ao mesmo tempo, os próprios traços servem de confirmação: nos experimentos, cerca de **85% dos ACKs foram evitados** (ex.: 64 ACKs enviados contra 389 evitados num processo).

Exemplo com dois processos enviando ao mesmo tempo (carimbos *(L, id)*; o processo 2 só confirma):

```mermaid
sequenceDiagram
  participant P0
  participant P1
  participant P2
  Note over P0: L=1 · envia A (1,0)
  Note over P1: L=1 · envia B (1,1)
  P0->>P1: A (1,0)
  P0->>P2: A (1,0)
  P1->>P0: B (1,1)
  P1->>P2: B (1,1)
  Note over P1: recebe A: B (1,1) já enviado é maior → ACK implícito, nada a enviar
  Note over P2: recebe A: ainda não enviou nada → ACK (3,2)
  P2->>P0: ACK (3,2)
  P2->>P1: ACK (3,2)
  Note over P2: recebe B: ACK (3,2) já enviado é maior → nada a enviar
  Note over P0: recebe B: só enviou (1,0) < (1,1) → ACK (3,0)
  P0->>P1: ACK (3,0)
  P0->>P2: ACK (3,0)
  Note over P0,P2: A (1,0) é entregue quando há de P1 e de P2 algo maior que (1,0)<br/>B (1,1) só quando chega de P0 algo maior que (1,1), ou seja, o ACK (3,0)<br/>Resultado: todos entregam A e depois B
```

O modo `none` (classe `NoOrdering`) entrega cada mensagem assim que chega — é o comportamento do template, mantido para comparação. Ele ainda usa os canais FIFO confiáveis, de modo que a única diferença medida nos experimentos é a ordenação.

### 3.3 Aplicação: o whiteboard como máquina de estados replicada ([`whiteboard.py`](whiteboard.py))

Operações (mesmo formato do `paint.js` original, simplificado):

```text
{t:'s', id, c, w, o, p}   trecho de traço: id do traço, cor '#rrggbb', largura (px),
                          o = índice do 1º número do trecho no traço, p = [x,y,x,y,…] em 0..1
{t:'c'}                   limpar o quadro
{t:'end'}                 (controle) este processo terminou de enviar nesta sessão
```

- O **estado** do quadro é a sequência de trechos entregues desde a última limpeza, aplicados em ordem. Cada trecho continua do último ponto do seu traço; se alguém limpar o quadro no meio do traço de outra pessoa, o restante do traço continua sendo desenhado no quadro limpo.
- Cada réplica mantém um **resumo encadeado** do estado, *hₖ = SHA-256(hₖ₋₁ ‖ opₖ)*, reiniciado a cada "Limpar". Réplicas com o mesmo resumo têm o mesmo quadro. A interface mostra os 12 primeiros dígitos no campo **Estado**: abra dois processos lado a lado e compare.
- Toda operação recebida (da interface ou da rede) é **validada** (tipos, faixas, tamanhos) antes de ser difundida ou aplicada.

**Prévia local × quadro oficial.** Esperar a ordenação para mostrar o próprio traço deixaria a interface "presa" por uma ida e volta na rede. Então o cliente desenha o traço local imediatamente numa camada de **prévia semitransparente**, e cada trecho passa para o **quadro oficial** quando volta entregue pelo multicast — possivelmente por baixo de um traço de outra pessoa que foi ordenado depois. O cabeçalho mostra quantas mensagens estão na fila de espera e quantos trechos seus ainda não foram entregues.

![Prévia: o traço laranja ainda está semitransparente](docs/img/ui-preview.png)

---

## 4. Ciclo de uma sessão

```mermaid
sequenceDiagram
  autonumber
  participant P as Pares (0..N-1)
  participant GM as GroupMngr
  participant CS as comparisonServer
  P->>GM: register (ip, portas UDP/TCP/HTTP)
  CS->>GM: list
  GM-->>CS: pares registrados
  CS->>P: start (sessão, id, membros, ordenação, modo, rede emulada)
  Note over P: multicast das operações<br/>(pessoas no navegador ou bots)
  alt modo interativo
    CS->>P: stop (quando o operador tecla Enter)
  else modo bots
    Note over P: cada bot para após n operações
  end
  Note over P: cada par difunde o marcador end (também ordenado)
  Note over P: ao entregar o 'end' de todos os N pares,<br/>todas as operações já foram entregues (FIFO)
  P->>CS: log de entrega + estado final
  Note over CS: compara ordem, resumos e imagens<br/>salva results/(sessão)/
```

A lista de membros vai **na própria mensagem de início**, então todos os processos têm a mesma visão do grupo durante a sessão (no template, cada par consultava o gerenciador por conta própria e podia obter listas diferentes).

O fim de sessão também é resolvido pelo protocolo: o marcador `end` é uma mensagem como as outras; como os canais são FIFO, quando um processo entrega o `end` de todos os *N* processos ele já entregou tudo o que cada um enviou. Isso substitui as mensagens `(-1,-1)` do template, que podiam se perder ou chegar antes das últimas mensagens de dados.

**Se um processo falha.** Com ordenação total, um processo que cai bloqueia a entrega em todos os outros (falta a confirmação dele). A interface mostra isso no campo *Na fila de espera* ("esperando o processo 2"). O coordenador percebe — o processo não responde ao fim da sessão, ou os logs não chegam dentro do prazo (`--timeout`) — e manda `abort` aos demais, que descartam a sessão e param de retransmitir para o processo morto. Antes de cada sessão, o coordenador consulta todos os pares registrados: os que não respondem saem do grupo, e os que ficaram presos numa sessão antiga (por exemplo, porque o coordenador anterior caiu) são abortados.

---

## 5. O que mudou em relação aos códigos base

**Template MPComm**

- Mensagens com significado (operações de um whiteboard) e processos com papel definido (réplicas de uma máquina de estados).
- Arquitetura em camadas (transporte → ordenação → aplicação → interface), em vez de um único script com variáveis globais.
- Entrega confiável e FIFO sobre UDP (sequência, ACK cumulativo, retransmissão); o template supunha que nenhuma mensagem se perdia.
- Ordenação total com relógios de Lamport, com ACK implícito para reduzir tráfego; o modo sem ordenação continua disponível.
- `pickle` substituído por **JSON** (desserializar `pickle` vindo da rede permite execução remota de código) e mensagens TCP com **framing** (o template fazia um único `recv(32768)`, o que truncava logs grandes).
- O mesmo socket UDP envia e recebe, então a porta de origem é a porta registrada.
- `GroupMngr`: identifica pares por (IP, porta), permitindo vários pares numa mesma máquina; não duplica registros; implementa `unregister` (chamado na saída do par); responde a toda requisição, inclusive inválidas.
- Sessões numeradas, lista de membros enviada no início, fim de sessão por marcador ordenado; sem espera ocupada (`while handShakeCount < N: pass`).
- `comparisonServer`: corrigidos os limites da comparação (`range(1, N-1)` deixava o último par de fora; `range(0, N_MSGS-1)` comparava só as mensagens de um par e ignorava a última). Novas métricas: pares de operações em ordem trocada (distância de Kendall tau), número de estados finais distintos, pixels divergentes e latência; imagens e resumo JSON por sessão.
- Emulação de atraso/jitter/perda para experimentos numa máquina só; modo em lote com varredura de jitter; ambiente Docker com duas "regiões" e latência emulada pelo kernel.
- Recuperação de falhas: operação `abort`, verificação dos pares antes de cada sessão, recuo exponencial nas retransmissões e diagnóstico de qual processo está bloqueando a entrega.
- Sem dependências externas (o template usava `requests` só para descobrir o IP público; agora é `urllib`). Pillow é opcional (só para as imagens da comparação).

**`paint.js`**

- Portado de um componente A-Frame (canvas como textura de um quiosque 3D, com *raycasting*) para um canvas 2D comum, mantendo ferramentas, cores, tamanhos, layout da barra e a confirmação em dois cliques do "Limpar".
- A rede própria (`Net.broadcast`) foi trocada pelo processo local; o cliente não sincroniza mais diretamente com outros clientes.
- O "Limpar" deixou de usar versões (`clearV`, "vence a maior"), um remendo para a falta de ordem; agora é uma operação como as outras, que vale na posição em que for ordenada.
- A sincronização de quem entra (`t:'y'`) e o limite de memória com descarte (`trim`) deixaram de ser necessários: ao conectar, o navegador recebe do seu processo o estado atual da réplica.
- O desenho é **determinístico**: no original, o desenho incremental (trecho a trecho, na ordem de chegada) e o redesenho completo (traço a traço) podiam produzir imagens diferentes; agora ambos seguem a ordem de entrega dos trechos.
- Prévia local semitransparente separada do quadro oficial; *Pointer Events* (mouse, toque e caneta); fila de envio com um POST por vez, para preservar a ordem das operações de cada usuário.

---

## 6. Como executar

Requisitos: **Python 3.8+** (testado do 3.8 ao 3.14). Opcional: `pip install pillow` para as imagens de comparação.

### 6.1 Tudo numa máquina (recomendado para começar)

```bash
python run_local.py -n 3
```

Sobe o gerenciador de grupo, 3 pares e o coordenador interativo. Os pares atendem em `http://127.0.0.1:8000/`, `:8001/` e `:8002/` — abra cada um numa janela. No coordenador:

```text
Ordenação: t=total (Lamport), n=nenhuma, 0=encerrar [t/n/0] (padrão t)=> t
Modo: b=bots (automático), i=interativo (navegador) [b/i] (padrão i)=> i
Jitter de rede emulado em ms (padrão 0)=> 100
...
Sessão interativa em andamento. Pressione Enter para encerrar...
```

Desenhe nas janelas e, ao terminar, tecle Enter: o coordenador recebe os logs e diz se as réplicas ficaram consistentes. Repita com `n` para ver o quadro divergir, e responda `0` para encerrar tudo. Os processos são numerados pela ordem de endereço e porta (o de `:8000` é o processo 0).

Experimento automático (sem navegador), comparando os dois modos e varrendo o jitter:

```bash
python run_local.py -n 4 -- --batch --ops 150 --jitter-list 0,30,100,200
python run_local.py -n 4 -- --batch --ordering total --jitter 100 --loss 0.15   # com perda de pacotes
```

Opções úteis do coordenador (`python comparisonServer.py --help`): `--ordering total|none|both`, `--mode bots|interactive`, `--ops`, `--delay`, `--jitter`, `--jitter-list`, `--loss`, `--eraser`, `--clear`, `--seed`, `--runs`. Resultados (imagens e `summary.json`) em `results/<sessão>/`; logs dos processos em `logs/`.

### 6.2 Numa rede local (vários computadores)

Num computador, rode `python GroupMngr.py` e `python comparisonServer.py`. Em cada um dos outros:

```bash
export MPC_GROUPMNGR_ADDR=<ip-do-primeiro-computador>
python peerCommunicatorUDP.py --ip local
```

`--ip local` registra o IP da interface de rede que leva ao gerenciador. A interface de cada processo fica em `http://<ip-do-computador>:8000/`.

### 6.3 Em contêineres

O ambiente Docker com duas "regiões" está descrito na seção 7.1.

### 6.4 Na nuvem (distribuição geográfica real)

1. Crie uma instância para os servidores (de preferência com IP fixo) e várias para os pares, em **regiões diferentes** (ex.: 3 em `us-east-1` e 2 em `us-west-2`).
2. Libere no *security group*: TCP 5678 e 5680 na instância dos servidores; UDP 6789, TCP 5679 e TCP 8000 nas instâncias dos pares.
3. Em cada instância de par, aponte para a instância dos servidores (editando `GROUPMNGR_ADDR` em `constMP.py` ou por variável de ambiente; os pares devolvem os logs ao endereço de onde veio o sinal de início, então o do coordenador não precisa ser configurado):

   ```bash
   export MPC_GROUPMNGR_ADDR=<ip-dos-servidores>
   ```

4. Na instância dos servidores: `python GroupMngr.py` e, em outro terminal, `python comparisonServer.py`.
5. Em cada instância de par: `python peerCommunicatorUDP.py` (o IP público é descoberto automaticamente; use `--ip` para fixar, ou `--ip local` numa rede local, onde vale o IP da interface).
6. Abra `http://<ip-público-do-par>:8000/` no navegador. Na nuvem, use jitter emulado 0: a variação de latência agora é real.

---

## 7. Experimentos e resultados

Configuração: 4 pares numa mesma máquina, 150 operações por par (≈ 600 entregas por réplica), intervalos aleatórios de 10–100 ms entre operações (como no template), 25% dos traços com borracha, 3% de chance de "Limpar" por traço; jitter emulado uniforme em [0, J] por datagrama.

| ordenação | jitter J (ms) | rodadas fora de ordem | pares trocados | estados finais distintos | pixels divergentes | latência média (ms) | latência p95 (ms) |
|---|---|---|---|---|---|---|---|
| nenhuma | 0 | 20 | 0,00% | **3** | 0,00% | 0,2 | 0,3 |
| **total** | 0 | 0 | 0,00% | **1** | 0,00% | 0,5 | 0,7 |
| nenhuma | 30 | 542 | 0,19% | **4** | 0,24% | 0,1 | 0,3 |
| **total** | 30 | 0 | 0,00% | **1** | 0,00% | 36,2 | 53,6 |
| nenhuma | 100 | 596 | 0,60% | **4** | 0,85% | 0,2 | 0,3 |
| **total** | 100 | 0 | 0,00% | **1** | 0,00% | 103,0 | 158,4 |
| nenhuma | 200 | 600 | 1,19% | **4** | 0,68% | 0,1 | 0,2 |
| **total** | 200 | 0 | 0,00% | **1** | 0,00% | 193,8 | 281,6 |

Com perda de datagramas a ordenação total também mantém as réplicas idênticas:

| cenário | pares | entregas por réplica | retransmissões por processo | estados finais distintos | latência média / p95 (ms) |
|---|---|---|---|---|---|
| 15% de perda, jitter 100 ms | 4 | 604 | 287 a 539 | **1** | 470 / 2.073 |
| 10% de perda, jitter 100 ms (carga) | 8 | 2.408 | 1.182 a 1.610 | **1** | 426 / 827 |

Com perda, a latência sobe bastante: cada operação precisa chegar a todos e ser confirmada por todos, e como os canais são FIFO, um datagrama perdido segura os seguintes daquela origem até ser retransmitido (*head-of-line blocking*). Quanto mais processos, maior a chance de alguma perda no caminho de cada entrega.

Métricas:

- **rodadas fora de ordem**: posições da sequência de entrega em que algum processo entregou uma operação diferente dos outros (a métrica do template, corrigida);
- **pares trocados**: fração dos pares de operações que um processo entregou em ordem invertida em relação ao processo 0 (distância de Kendall tau) — menos sensível a deslocamentos que a métrica anterior;
- **estados finais distintos**: quantos resumos de estado diferentes as réplicas têm no fim;
- **pixels divergentes**: maior fração de pixels diferentes entre a imagem final de um processo e a do processo 0;
- **latência**: tempo entre um processo enviar uma operação e entregá-la a si mesmo (é o tempo que o traço fica em "prévia" na interface).

Leitura dos resultados:

- **Sem ordenação, as réplicas divergem em todas as configurações — até com jitter 0** (3 ou 4 estados finais diferentes entre 4 réplicas). Cada processo entrega as próprias operações imediatamente e as dos outros só depois da rede, então cada um vê uma ordem diferente. Nem toda diferença de ordem vira diferença de pixel (traços que não se tocam comutam), mas basta uma borracha ou um "Limpar" no lugar errado.
- **Com ordenação total, as réplicas são idênticas em todas as configurações**, inclusive com perda de pacotes.
- **O custo é latência**: uma operação só é entregue depois que chegou a todos e todos responderam, cerca de uma ida e volta ao processo mais distante (≈ J com jitter uniforme). A prévia local esconde esse atraso de quem desenha.

### 7.1 Rede real entre contêineres, em duas "regiões"

Para tirar a emulação de dentro do aplicativo, o arquivo [`docker/compose.yml`](docker/compose.yml) sobe cada processo num contêiner com **IP próprio**, e cada par aplica atraso, jitter e perda **no kernel** (`tc netem`) na sua interface de rede. Pacotes atrasados de forma independente também chegam fora de ordem, como numa rede de verdade.

- região A, 3 pares: 5 ms ± 2 ms por datagrama de saída;
- região B, 2 pares: 60 ms ± 30 ms e 2% de perda.

```bash
docker compose -f docker/compose.yml up -d --build
docker compose -f docker/compose.yml run --rm -u "$(id -u):$(id -g)" coordinator --batch --ops 150 --clear 0.03
docker compose -f docker/compose.yml down
```

Duas rodadas de cada (150 operações por par, 755 entregas por réplica, sem nenhuma emulação no aplicativo):

| ordenação | rodada | estados finais distintos (5 réplicas) | rodadas fora de ordem | pares trocados | pixels divergentes | retransmissões (região A / B) | latência média / p95 (ms) |
|---|---|---|---|---|---|---|---|
| nenhuma | 1 | **4** | 749 | 0,61% | 0,93% | 0 / 18–30 | 0,2 / 0,3 |
| nenhuma | 2 | **5** | 751 | 0,57% | 0,56% | 0 / 26–40 | 0,2 / 0,3 |
| **total** | 1 | **1** | 0 | 0,00% | 0,00% | 0–2 / 160–170 | 135 / 331 |
| **total** | 2 | **1** | 0 | 0,00% | 0,00% | 0 / 134–154 | 128 / 332 |

Na primeira rodada sem ordenação, dois pares da região A terminaram iguais: entre eles a latência é baixa e as operações costumam chegar na mesma ordem. A divergência aparece entre regiões, exatamente o problema de escalabilidade geográfica que o template queria mostrar. As retransmissões aparecem só onde há perda (região B).

![Docker, sem ordenação: 5 réplicas, 4 estados](docs/img/docker-none.png)

### 7.2 Imagens

Imagens finais com jitter de 200 ms (o último painel destaca em magenta os pixels em que alguma réplica difere da do processo 0):

![Sem ordenação, jitter 200 ms](docs/img/bots-j200-none.png)
![Com ordenação total, jitter 200 ms](docs/img/bots-j200-total.png)

O mesmo, com pessoas (simuladas com Playwright) desenhando em três navegadores ao mesmo tempo:

![Navegadores sem ordenação](docs/img/browser-none.png)
![Navegadores com ordenação total](docs/img/browser-total.png)

### 7.3 Testes automatizados

A pasta [`tests/`](tests/) tem 38 testes (`unittest`, sem dependências; os de navegador precisam do Playwright e são pulados se ele não estiver instalado):

```bash
python -m unittest discover -s tests -v                    # ~40 s
WB_BROWSER=firefox python -m unittest tests.test_e2e_browser   # chromium (padrão), firefox ou webkit
```

| Arquivo | O que verifica |
|---|---|
| [`test_ordering.py`](tests/test_ordering.py) | o algoritmo de Lamport numa **rede simulada** que sorteia a intercalação de envios e recepções (300 sementes, 2 a 6 processos): **acordo**, **ordem total**, **FIFO**, **causalidade** (o que um processo entregou antes de enviar *m* vem antes de *m* para todos) e **vivacidade** (nada fica preso na fila); que os ACKs implícitos economizam mensagens; e, como controle, que sem ordenação as ordens divergem |
| [`test_transport.py`](tests/test_transport.py) | sockets UDP reais com **30% de perda** e jitter: cada mensagem chega uma vez e em ordem; mensagens que chegam antes do início da sessão ficam guardadas; pacotes de sessões antigas, duplicatas e lixo são ignorados; envio por várias threads |
| [`test_whiteboard.py`](tests/test_whiteboard.py) | validação (30 entradas malformadas + 5.000 aleatórias), determinismo da réplica, efeito da ordem e do "Limpar" no estado, continuidade de traços em trechos, efeito visual da ordem da borracha, bots reproduzíveis, métrica de pares trocados |
| [`test_integration.py`](tests/test_integration.py) | gerenciador + 4 pares como processos reais: bots com 15% de perda e **um par recebendo o início 1,5 s depois**; 4 "usuários" enviando pela interface HTTP em paralelo com um "Limpar" no meio (incluindo os eventos SSE recebidos pela interface); navegador que reconecta recebe exatamente o estado da réplica; entradas malformadas em todas as portas (HTTP, UDP, TCP de controle, gerenciador); sessões consecutivas |
| [`test_failures.py`](tests/test_failures.py) | **falha de processo** (`kill -9` no meio da sessão): os outros não quebram, param de entregar e apontam quem os bloqueia; ninguém termina a sessão; abortar libera os pares e para as retransmissões; o coordenador descarta o par morto na sessão seguinte, aborta a sessão quando um par morre no meio dela e destrava pares presos numa sessão deixada por um coordenador que caiu |
| [`test_e2e_browser.py`](tests/test_e2e_browser.py) | 4 navegadores reais: desenho bloqueado fora de sessão; três pessoas desenhando enquanto outra **recarrega a página**; **"Limpar" no meio do traço de outra pessoa**; "Limpar" exige confirmação; celular de 390 px com **toque** (só Chromium). Em todos, os quadros têm de ser idênticos pixel a pixel. Passam em **Chromium, Firefox e WebKit** (motor do Safari) |

Além da suíte:

- **Versões do Python**: a suíte passa no 3.8, 3.9, 3.10, 3.11, 3.12, 3.13 e 3.14 (contêineres `python:3.x-slim`).
- **Carga**: 8 pares, 300 operações cada, jitter de 100 ms e 10% de perda: 2.408 entregas idênticas em todas as réplicas.
- **Sessão longa**: 4 pares com 2.500 operações cada (≈ 2,5 min de desenho contínuo, sem limpar), com um navegador aberto o tempo todo: 10.004 entregas idênticas; latência estável (35 ms de média com jitter de 30 ms); memória de cada par crescendo de forma linear, ≈ 1 MB a cada 1.000 operações (o log da sessão fica em memória); recarregar a página com o quadro cheio redesenha tudo em 0,9 s.

Para conferir que os testes detectam erros de verdade, foram injetados bugs no algoritmo de ordenação (entregar sem esperar confirmações, desempatar pela ordem de chegada em vez do id, não enviar ACKs): os três foram detectados.

Problemas encontrados pelos testes e corrigidos:

- **Traço atravessando um "Limpar".** Se uma pessoa limpava o quadro enquanto outra estava no meio de um traço, a réplica descartava o resto do traço (parecia uma lacuna), mas a interface o desenhava: a tela deixava de corresponder à réplica e mudava ao recarregar a página. Agora o traço continua no quadro limpo, e o processo só repassa à interface o que a réplica aplicou.
- **Timeout de retransmissão** igual ao dobro do maior RTT possível; reduzido ao RTT máximo + 50 ms, o que cortou pela metade a latência com perda de pacotes (de 784 para 418 ms no teste de carga com 8 pares).
- **Falha de processo deixava o sistema travado**: os pares sobreviventes ficavam presos numa sessão que nunca terminava (recusando a próxima), retransmitiam para o processo morto sem parar, e o coordenador quebrava ao tentar contatá-lo. Agora o sistema se recupera como descrito na seção 4.
- **Prévia que nunca sumia**: quando uma sessão era abortada, os trechos que a pessoa tinha desenhado e que nunca seriam entregues ficavam na tela; agora são descartados.

---

## 8. Limitações e trabalhos futuros

- **Grupo fixo por sessão.** Os membros são definidos no início; processos não entram nem saem durante uma sessão. Um navegador pode desconectar e reconectar à vontade (recebe o estado do seu processo), mas um *processo* novo só participa da próxima sessão.
- **Sem tolerância a falhas de processo.** A regra de entrega espera uma mensagem de *todos* os processos; se um deles cai, os outros param de entregar. O sistema detecta e se recupera (a interface mostra quem está bloqueando, o coordenador aborta a sessão e a próxima começa sem o processo morto), mas a sessão em andamento se perde. Continuar a sessão sem o processo exigiria detecção de falhas e troca de visão do grupo (*view-synchronous multicast*), fora do escopo deste trabalho.
- **Custo de mensagens.** No pior caso cada operação gera *N* ACKs para *N* destinos (O(N²) datagramas). Alternativas: um **sequenciador** central (menos mensagens, mas ponto único de falha), ou agrupar várias operações por mensagem.
- **Estado só em memória.** O quadro some quando a sessão termina, e a memória cresce com a sessão (≈ 1 MB a cada 1.000 operações); seria simples salvar o log de operações ou um *snapshot* periódico.
- **Barra de ferramentas pequena no celular.** A barra é desenhada dentro do canvas (como no `paint.js` original) e encolhe junto com ele: em telas estreitas os botões ficam com ≈ 20 px. Funciona, mas o ideal seria uma barra em HTML.
- **Não testado na nuvem.** Os experimentos usaram uma máquina só e contêineres com latência emulada pelo kernel; os passos para a nuvem estão na seção 6.4.
- **Sem segurança.** Não há autenticação nem criptografia; qualquer um que alcance as portas pode desenhar ou injetar datagramas (que, no entanto, são validados).

---

## 9. Referências

- A. S. Tanenbaum, M. van Steen. *Distributed Systems*, 3ª/4ª ed. — §6.2 (relógios lógicos de Lamport e multicast totalmente ordenado).
- L. Lamport. *Time, Clocks, and the Ordering of Events in a Distributed System.* Communications of the ACM, 21(7), 1978.
- F. B. Schneider. *Implementing Fault-Tolerant Services Using the State Machine Approach: A Tutorial.* ACM Computing Surveys, 22(4), 1990.
