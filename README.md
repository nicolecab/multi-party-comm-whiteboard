# Whiteboard colaborativo sobre multicast com ordenação total

Este trabalho parte do *template* **MPComm** (comunicação multiparte por UDP, sem coordenação) e dá significado às mensagens: os processos mantêm, cada um, uma **réplica de um quadro branco (whiteboard) compartilhado**, e as mensagens multicast levam as **operações de desenho** (trechos de traço, borracha, limpar). Várias pessoas desenham ao mesmo tempo, cada uma na interface web do seu processo, e todos os quadros precisam terminar iguais.

Isso só funciona se **todas as réplicas aplicarem as operações na mesma ordem**. Por isso o sistema implementa um **multicast totalmente ordenado com relógios lógicos de Lamport**, em duas variantes (ACK explícito, a padrão, e ACK implícito), sobre uma camada de **multicast confiável e FIFO sobre UDP** com buffer de histórico, ACKs e NACKs. Um coordenador de experimentos compara as réplicas ao fim de cada sessão e mostra o que acontece com e sem ordenação.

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
8. [Garantias de consistência](#8-garantias-de-consistência)
9. [Limitações e trabalhos futuros](#9-limitações-e-trabalhos-futuros)
10. [Referências](#10-referências)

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
    T["transport.py<br/>multicast confiável e FIFO"]
    A["whiteboard.py<br/>réplica do quadro"]
    W -->|"operação do usuário"| O
    O <--> T
    O -->|"entrega na ordem total"| A
    A -->|"operação entregue"| W
  end
  B <-->|"POST /op<br/>GET /events"| W
  T <-->|"UDP: dados, ACKs e NACKs"| X["outros pares<br/>(mesma estrutura)"]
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
| Ordenação | [`ordering.py`](ordering.py) | multicast **totalmente ordenado** (ou sem ordenação, para comparar) | multicast confiável e FIFO |
| Transporte | [`transport.py`](transport.py) | multicast **confiável e FIFO** para o grupo | UDP (pode perder, duplicar, reordenar) |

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

### 3.1 Transporte: multicast confiável e FIFO sobre UDP ([`transport.py`](transport.py))

O algoritmo de ordenação total pressupõe que toda mensagem enviada ao grupo chega a cada membro uma única vez e na ordem em que foi enviada por cada origem. O UDP não garante nada disso. Havia duas formas de obter essa base: abrir conexões TCP ponto a ponto entre todos os membros, ou construir uma camada de tratamento de mensagens (*message-handling*) sobre um multicast não confiável. Este trabalho usa a segunda. Ela mantém o UDP do template e a emulação de perda e atraso (descrita no fim desta seção), e deixa visíveis os mecanismos (sequência, buffer de histórico, ACK, NACK) que o TCP esconderia.

O multicast é emulado: o mesmo datagrama é enviado a cada membro do grupo, e cada cópia pode se perder ou atrasar de forma independente (IP multicast não costuma estar disponível entre regiões da nuvem nem entre contêineres). A camada separa o **recebimento** da **entrega** à camada de cima:

- **Número de sequência por remetente.** Cada mensagem multicast recebe o próximo número da sequência do remetente (1, 2, 3, …), o mesmo para todos os destinos.
- **Buffer de histórico.** O remetente guarda cada mensagem até receber o ACK de **todos** os destinatários; só então ela é descartada.
- **ACK cumulativo.** A cada datagrama de dados, o receptor responde ao remetente "recebi tudo até *q*" (inclusive para duplicatas, caso o ACK anterior tenha se perdido).
- **NACK em lacunas.** Se chega um número maior que o esperado, o receptor percebe que perdeu mensagens e envia ao remetente um **NACK** com os números que faltam; o remetente as reenvia a partir do buffer de histórico, só para quem pediu. O NACK é repetido enquanto a lacuna persistir.
- **Entrega FIFO.** Mensagens que chegam adiantadas ficam retidas até as anteriores do mesmo remetente chegarem: se P1 enviou m1 e depois m2 e P3 recebeu m2 primeiro, m2 só é entregue depois de m1. Duplicatas são descartadas.
- **Retransmissão por timeout**, como reserva: se a *última* mensagem de um remetente se perde, não há mensagem posterior para revelar a lacuna, então o remetente a reenvia a quem ainda não confirmou depois de um *timeout* (RTO) ajustado ao atraso configurado. A partir da 3ª tentativa o timeout dobra a cada vez (até 3 s), para que um destino que morreu não receba uma enxurrada de pacotes.

Todo datagrama carrega o **número da sessão**. Pacotes de uma sessão que este processo ainda não iniciou (outro par recebeu o sinal de início antes) ficam guardados e são processados no início; pacotes de sessões antigas são descartados. Isso substitui o *handshake* do template, que tinha uma condição de corrida (mensagens de dados podiam chegar antes do fim do handshake e ser interpretadas como controle).

Formato (JSON):

```text
dados: {"s": sessão, "f": id_origem, "k": "D", "q": seq, "b": corpo}
ack:   {"s": sessão, "f": id_origem, "k": "A", "a": maior_seq_recebido_em_ordem}
nack:  {"s": sessão, "f": id_origem, "k": "N", "m": [seqs_que_faltam]}
```

Canais confiáveis e FIFO só garantem a entrega se o **remetente não cair** no meio de um multicast. Se ele cai depois de a mensagem chegar a apenas parte do grupo, nenhum mecanismo desta camada a faz chegar aos demais. A seção 4 descreve o que acontece nesse caso, e a seção 8, o que seria preciso para tratá-lo.

**Emulação de rede.** Para reproduzir numa máquina só o que acontece com processos em regiões diferentes da nuvem, a classe `NetEm` pode atrasar cada datagrama de saída (atraso base + *jitter* uniforme) e descartar uma fração deles. Com *jitter*, mensagens de origens diferentes chegam em ordens diferentes em cada destino.

### 3.2 Ordenação total com relógios de Lamport e ACK explícito ([`ordering.py`](ordering.py), classe `LamportOrdering`, modo `lamport`)

Algoritmo de multicast totalmente ordenado (Tanenbaum & van Steen, §6.2), sobre o multicast confiável e FIFO da camada anterior. É o modo padrão.

1. **Envio com timestamp.** O processo *Pᵢ* incrementa seu relógio lógico (*Lᵢ ← Lᵢ + 1*) e envia a mensagem *mᵢ* em multicast para todos os processos, **inclusive para si mesmo**, com o timestamp *(Lᵢ, i)*. O id do processo desempata timestamps iguais, então a ordem é **total**.
2. **Enfileiramento ordenado e ACK.** Ao receber uma mensagem com timestamp *t*, o processo *Pⱼ* ajusta o relógio pela regra de Lamport (*Lⱼ ← max(Lⱼ, t) + 1*) e a insere na sua fila local *queue_j*, ordenada por timestamp. Se for uma mensagem de dados, *Pⱼ* incrementa o relógio e envia em multicast um **ACK** para todos os demais processos (e também o insere na própria fila). Pelas regras de Lamport, o timestamp do ACK é sempre maior que o da mensagem confirmada. Todo processo confirma toda mensagem de dados, inclusive as próprias.
3. **Condição de entrega.** *Pⱼ* só remove *mᵢ* da fila e a entrega à aplicação quando, ao mesmo tempo:
   - (a) *mᵢ* está no topo da fila: é a mensagem de dados de menor timestamp; ACKs não são entregues à aplicação.
   - (b) para **cada** processo *Pₖ* do grupo, inclusive o próprio *Pⱼ* e o remetente *Pᵢ*, existe na fila uma mensagem de *Pₖ* (ACK ou dados) com timestamp **maior** que o de *mᵢ*.

Por que a condição (b) é segura: os canais são FIFO e os timestamps de cada processo crescem. Se já chegou de *Pₖ* algo com timestamp maior que o de *mᵢ*, nada que *Pₖ* enviar depois pode ter timestamp menor. Logo nenhuma mensagem que deveria vir antes de *mᵢ* ainda está a caminho, e todos os processos entregam *mᵢ* na mesma posição. E a condição sempre acaba satisfeita (vivacidade): cada processo *Pₖ* confirma *mᵢ* com um ACK de timestamp maior.

**Limpeza da fila.** Os ACKs ficam na fila como evidência para a condição (b), mas não podem se acumular para sempre. Um ACK só é removido quando já existe na fila uma mensagem **mais nova do mesmo processo**, que o substitui como evidência. Remover simplesmente os ACKs que chegam ao topo da fila parece inofensivo, mas não é. O ACK de *Pₖ* para *mᵢ* pode chegar antes da própria *mᵢ*, porque vem por outro canal. Se ele for descartado nesse intervalo, *mᵢ* nunca mais encontra evidência de *Pₖ* e fica presa na fila. Os testes encontraram exatamente essa falha (seção 7.3). Com a regra adotada, sobra na fila no máximo um ACK por processo.

Exemplo com dois processos: P0 envia *m* (timestamps *(L, id)*).

```mermaid
sequenceDiagram
  participant P0
  participant P1
  Note over P0: L=1 · envia m (1,0) a todos, inclusive a si
  P0->>P1: m (1,0)
  Note over P0: recebe a própria m: L=2, fila [m]<br/>L=3 · envia ACK (3,0)
  Note over P1: recebe m: L=2, fila [m]<br/>L=3 · envia ACK (3,1)
  P0->>P1: ACK (3,0)
  P1->>P0: ACK (3,1)
  Note over P0: fila [m (1,0), ACK (3,0), ACK (3,1)]<br/>m no topo; de P0 e de P1 há algo > (1,0) → entrega m
  Note over P1: fila [m (1,0), ACK (3,1), ACK (3,0)] → entrega m
```

### 3.3 Variante com ACK implícito (classe `TotalOrdering`, modo `total`)

Mesmo algoritmo, com duas diferenças. Primeiro, a evidência da condição (b) fica guardada só como "maior timestamp já recebido de cada processo", em vez de os ACKs ficarem na fila. Segundo, o ACK do passo 2 é omitido quando dispensável:

**ACK implícito.** O ACK só é enviado se o processo ainda não mandou para o grupo nenhuma mensagem com timestamp maior que o da mensagem recebida — se já mandou, essa mensagem anterior cumpre o papel de ACK. Quando várias pessoas desenham ao mesmo tempo, os próprios traços servem de confirmação: nos experimentos, cerca de **85% dos ACKs foram evitados** (ex.: 64 ACKs enviados contra 389 evitados num processo).

Exemplo com dois processos enviando ao mesmo tempo (timestamps *(L, id)*; o processo 2 só confirma):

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

Os dois modos produzem uma ordem total; o explícito segue o algoritmo ao pé da letra, e o implícito troca menos mensagens.

O modo `none` (classe `NoOrdering`) entrega cada mensagem assim que chega — é o comportamento do template, mantido para comparação. Ele ainda usa o multicast confiável e FIFO, de modo que a única diferença medida nos experimentos é a ordenação.

### 3.4 Aplicação: o whiteboard como máquina de estados replicada ([`whiteboard.py`](whiteboard.py))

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

**Se o remetente cai no meio de um multicast.** A mensagem pode ter chegado a só parte do grupo. Mesmo assim, a ordem total não é violada: nenhum processo entrega uma mensagem sem uma evidência posterior de **todos** os processos, inclusive do remetente que caiu, e quem não recebeu a mensagem também não confirma as seguintes dele. O pior que pode acontecer é um processo ter entregado algumas mensagens a mais que outro antes de todos pararem: as sequências entregues são sempre **prefixos** umas das outras (verificado nos testes, seção 7.3). Para que a sessão *continuasse* sem o processo morto, com todos entregando as mesmas mensagens, seria preciso sincronia virtual (seção 8).

---

## 5. O que mudou em relação aos códigos base

**Template MPComm**

- Mensagens com significado (operações de um whiteboard) e processos com papel definido (réplicas de uma máquina de estados).
- Arquitetura em camadas (transporte → ordenação → aplicação → interface), em vez de um único script com variáveis globais.
- Multicast confiável e FIFO sobre UDP (sequência por remetente, buffer de histórico até o ACK de todos, NACK em lacunas, retransmissão por timeout); o template supunha que nenhuma mensagem se perdia.
- Ordenação total com relógios de Lamport em duas variantes: ACK explícito (todo processo confirma toda mensagem, e os ACKs ficam na fila) e ACK implícito (menos tráfego). O modo sem ordenação continua disponível.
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
Ordenação: l=total (Lamport, ACK explícito), t=total (Lamport, ACK implícito), n=nenhuma, 0=encerrar [l/t/n/0] (padrão l)=> l
Modo: b=bots (automático), i=interativo (navegador) [b/i] (padrão i)=> i
Jitter de rede emulado em ms (padrão 0)=> 100
...
Sessão interativa em andamento. Pressione Enter para encerrar...
```

Desenhe nas janelas e, ao terminar, tecle Enter: o coordenador recebe os logs e diz se as réplicas ficaram consistentes. Repita com `n` para ver o quadro divergir, e responda `0` para encerrar tudo. Os processos são numerados pela ordem de endereço e porta (o de `:8000` é o processo 0).

Experimento automático (sem navegador), comparando os modos e varrendo o jitter:

```bash
python run_local.py -n 4 -- --batch --ops 150 --jitter-list 0,30,100,200                  # nenhuma × lamport
python run_local.py -n 4 -- --batch --ordering all --ops 150 --jitter-list 0,30,100,200   # nenhuma × total × lamport
python run_local.py -n 4 -- --batch --ordering lamport --jitter 100 --loss 0.15           # com perda de pacotes
```

Opções úteis do coordenador (`python comparisonServer.py --help`): `--ordering lamport|total|none|both|all` (`both` = nenhuma e lamport; `all` = as três), `--mode bots|interactive`, `--ops`, `--delay`, `--jitter`, `--jitter-list`, `--loss`, `--eraser`, `--clear`, `--seed`, `--runs`. Resultados (imagens e `summary.json`) em `results/<sessão>/`; logs dos processos em `logs/`.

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

Configuração: 4 pares numa mesma máquina, os três modos de ordenação, 150 operações por par (≈ 600 entregas por réplica), intervalos aleatórios de 10–100 ms entre operações (como no template), 25% dos traços com borracha, 3% de chance de "Limpar" por traço; jitter emulado uniforme em [0, J] por datagrama.

| ordenação | jitter J (ms) | rodadas fora de ordem | pares trocados | estados finais distintos | pixels divergentes | latência média (ms) | latência p95 (ms) |
|---|---|---|---|---|---|---|---|
| nenhuma | 0 | 23 | 0,00% | **4** | 0,00% | 0,2 | 0,3 |
| **total** | 0 | 0 | 0,00% | **1** | 0,00% | 0,5 | 0,7 |
| **lamport** | 0 | 0 | 0,00% | **1** | 0,00% | 0,4 | 0,6 |
| nenhuma | 30 | 534 | 0,18% | **4** | 0,03% | 0,1 | 0,2 |
| **total** | 30 | 0 | 0,00% | **1** | 0,00% | 34,9 | 53,5 |
| **lamport** | 30 | 0 | 0,00% | **1** | 0,00% | 33,0 | 51,1 |
| nenhuma | 100 | 600 | 0,59% | **4** | 0,50% | 0,2 | 0,3 |
| **total** | 100 | 0 | 0,00% | **1** | 0,00% | 100,8 | 156,8 |
| **lamport** | 100 | 0 | 0,00% | **1** | 0,00% | 91,6 | 131,3 |
| nenhuma | 200 | 594 | 1,18% | **4** | 0,64% | 0,1 | 0,1 |
| **total** | 200 | 0 | 0,00% | **1** | 0,00% | 191,3 | 296,1 |
| **lamport** | 200 | 0 | 0,00% | **1** | 0,00% | 180,1 | 236,7 |

Com perda de datagramas, a ordenação total (modo `lamport`) também mantém as réplicas idênticas. A maior parte das recuperações é feita por NACK:

| cenário | pares | entregas por réplica | reenvios por NACK, por processo | reenvios por timeout, por processo | estados finais distintos | latência média / p95 (ms) |
|---|---|---|---|---|---|---|
| 15% de perda, jitter 100 ms | 4 | 604 | 1.143 a 1.240 | 595 a 823 | **1** | 299 / 559 |
| 10% de perda, jitter 100 ms (carga) | 8 | 2.408 | 11.546 a 11.740 | 3.926 a 4.689 | **1** | 325 / 557 |

Com perda, a latência sobe: cada operação precisa chegar a todos e ser confirmada por todos, e como a entrega é FIFO, um datagrama perdido segura os seguintes daquela origem até ser reenviado (*head-of-line blocking*). Quanto mais processos, maior a chance de alguma perda no caminho de cada entrega. O NACK encurta essa espera: o receptor pede a mensagem que falta assim que percebe a lacuna, sem esperar o timeout do remetente.

Métricas:

- **rodadas fora de ordem**: posições da sequência de entrega em que algum processo entregou uma operação diferente dos outros (a métrica do template, corrigida);
- **pares trocados**: fração dos pares de operações que um processo entregou em ordem invertida em relação ao processo 0 (distância de Kendall tau) — menos sensível a deslocamentos que a métrica anterior;
- **estados finais distintos**: quantos resumos de estado diferentes as réplicas têm no fim;
- **pixels divergentes**: maior fração de pixels diferentes entre a imagem final de um processo e a do processo 0;
- **latência**: tempo entre um processo enviar uma operação e entregá-la a si mesmo (é o tempo que o traço fica em "prévia" na interface).

Leitura dos resultados:

- **Sem ordenação, as réplicas divergem em todas as configurações — até com jitter 0** (4 estados finais diferentes entre 4 réplicas). Cada processo entrega as próprias operações imediatamente e as dos outros só depois da rede, então cada um vê uma ordem diferente. Nem toda diferença de ordem vira diferença de pixel (traços que não se tocam comutam), mas basta uma borracha ou um "Limpar" no lugar errado.
- **Com ordenação total, nos dois modos (`lamport` e `total`), as réplicas são idênticas em todas as configurações**, inclusive com perda de pacotes.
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

| ordenação | rodada | estados finais distintos (5 réplicas) | rodadas fora de ordem | pares trocados | pixels divergentes | reenvios por NACK (região A / B) | reenvios por timeout (região A / B) | latência média / p95 (ms) |
|---|---|---|---|---|---|---|---|---|
| nenhuma | 1 | **5** | 751 | 0,36% | 0,36% | 0–2 / 50–58 | 0 / 0–1 | 0,1 / 0,2 |
| nenhuma | 2 | **5** | 743 | 0,35% | 0,30% | 0–2 / 40–59 | 0 / 3–5 | 0,1 / 0,2 |
| **total** | 1 | **1** | 0 | 0,00% | 0,00% | 6–11 / 509–527 | 0 / 5–8 | 86 / 180 |
| **total** | 2 | **1** | 0 | 0,00% | 0,00% | 6–11 / 523–525 | 0 / 0–5 | 84 / 171 |
| **lamport** | 1 | **1** | 0 | 0,00% | 0,00% | 265–271 / 1.684–1.718 | 0 / 3–53 | 92 / 255 |
| **lamport** | 2 | **1** | 0 | 0,00% | 0,00% | 248–262 / 1.726–1.741 | 0 / 17–19 | 91 / 178 |

Sem ordenação, as 5 réplicas terminaram com 5 estados diferentes nas duas rodadas. A divergência é maior entre regiões, exatamente o problema de escalabilidade geográfica que o template queria mostrar. Os reenvios se concentram na região B, onde há perda. Na região A também há alguns, embora lá não se perca nada: com jitter, os datagramas chegam fora de ordem, e o receptor pede por NACK uma mensagem que só estava atrasada. O reenvio é inútil, mas inofensivo, porque a cópia que chegar depois é descartada como duplicata. O modo `lamport` envia muito mais mensagens (todos os ACKs), então tem mais lacunas desse tipo.

![Docker, sem ordenação: 5 réplicas, 5 estados](docs/img/docker-none.png)

### 7.2 Imagens

Imagens finais com jitter de 200 ms (o último painel destaca em magenta os pixels em que alguma réplica difere da do processo 0):

![Sem ordenação, jitter 200 ms](docs/img/bots-j200-none.png)
![Com ordenação total, jitter 200 ms](docs/img/bots-j200-total.png)

O mesmo, com pessoas (simuladas com Playwright) desenhando em três navegadores ao mesmo tempo:

![Navegadores sem ordenação](docs/img/browser-none.png)
![Navegadores com ordenação total](docs/img/browser-total.png)

### 7.3 Testes automatizados

A pasta [`tests/`](tests/) tem 51 testes (`unittest`, sem dependências; os de navegador precisam do Playwright e são pulados se ele não estiver instalado):

```bash
python -m unittest discover -s tests -v                    # ~40 s
WB_BROWSER=firefox python -m unittest tests.test_e2e_browser   # chromium (padrão), firefox ou webkit
```

| Arquivo | O que verifica |
|---|---|
| [`test_ordering.py`](tests/test_ordering.py) | as duas variantes de Lamport numa **rede simulada** que sorteia a intercalação de envios e recepções (300 sementes, 2 a 6 processos): **acordo**, **ordem total**, **FIFO**, **causalidade** (o que um processo entregou antes de enviar *m* vem antes de *m* para todos), **vivacidade** (nada fica preso na fila) e entrega em ordem crescente de timestamp. Para o modo `lamport`, um **oráculo da especificação** confere as condições (a) e (b) da seção 3.2 contra a fila do processo **a cada entrega** (mais de 10 mil entregas); outros testes verificam que cada processo confirma cada mensagem exatamente uma vez e com timestamp maior, que um ACK que chega antes da mensagem que confirma não se perde, que a fila não cresce sem limite e que mensagens malformadas são ignoradas. **Queda do remetente no meio de um multicast** (a mensagem chega a só parte do grupo; 300 cenários): as sequências entregues pelos sobreviventes são sempre prefixos umas das outras (em 140 dos 300 cenários, eles param em pontos diferentes). E ainda: que os ACKs implícitos economizam mensagens e, como controle, que sem ordenação as ordens divergem |
| [`test_transport.py`](tests/test_transport.py) | sockets UDP reais com **30% de perda** e jitter: cada mensagem chega uma vez e em ordem, e a recuperação usa NACKs; uma lacuna gera NACK com os números que faltam, repetido enquanto ela persistir, e as mensagens seguintes ficam retidas; o remetente responde ao NACK a partir do buffer de histórico e só esvazia o buffer com o ACK de **todos** os membros; perda da última mensagem recuperada por timeout; mensagens que chegam antes do início da sessão ficam guardadas; pacotes de sessões antigas, duplicatas e lixo são ignorados; envio por várias threads; abortar para as retransmissões |
| [`test_whiteboard.py`](tests/test_whiteboard.py) | validação (30 entradas malformadas + 5.000 aleatórias), determinismo da réplica, efeito da ordem e do "Limpar" no estado, continuidade de traços em trechos, efeito visual da ordem da borracha, bots reproduzíveis, métrica de pares trocados |
| [`test_integration.py`](tests/test_integration.py) | gerenciador + 4 pares como processos reais: bots com 15% de perda e **um par recebendo o início 1,5 s depois** (com recuperação por NACK e N ACKs por mensagem); 4 "usuários" enviando pela interface HTTP em paralelo com um "Limpar" no meio (incluindo os eventos SSE recebidos pela interface); navegador que reconecta recebe exatamente o estado da réplica; entradas malformadas em todas as portas (HTTP, UDP, TCP de controle, gerenciador); sessões consecutivas alternando os três modos |
| [`test_failures.py`](tests/test_failures.py) | **falha de processo** (`kill -9` no meio da sessão): os outros não quebram, param de entregar e apontam quem os bloqueia; ninguém termina a sessão; abortar libera os pares e para as retransmissões; o coordenador descarta o par morto na sessão seguinte, aborta a sessão quando um par morre no meio dela e destrava pares presos numa sessão deixada por um coordenador que caiu |
| [`test_e2e_browser.py`](tests/test_e2e_browser.py) | 4 navegadores reais: desenho bloqueado fora de sessão; três pessoas desenhando enquanto outra **recarrega a página**; **"Limpar" no meio do traço de outra pessoa**; "Limpar" exige confirmação; celular de 390 px com **toque** (só Chromium). Em todos, os quadros têm de ser idênticos pixel a pixel. Passam em **Chromium, Firefox e WebKit** (motor do Safari) |

Além da suíte:

- **Versões do Python**: a suíte passa no 3.8, 3.9, 3.10, 3.11, 3.12, 3.13 e 3.14 (contêineres `python:3.x-slim`).
- **Carga**: 8 pares, 300 operações cada, jitter de 100 ms e 10% de perda: 2.408 entregas idênticas em todas as réplicas. Com o modo `lamport`, também 8 pares com 20% de perda e jitter de 200 ms (duas rodadas): 808 entregas idênticas.
- **Sessão longa**: 4 pares com 2.500 operações cada (≈ 2,5 min de desenho contínuo, sem limpar), com um navegador aberto o tempo todo: 10.004 entregas idênticas; latência estável (35 ms de média com jitter de 30 ms); memória de cada par crescendo de forma linear, ≈ 1 MB a cada 1.000 operações (o log da sessão fica em memória); recarregar a página com o quadro cheio redesenha tudo em 0,9 s.

Para conferir que os testes detectam erros de verdade, foram injetados bugs no algoritmo de ordenação. Na variante com ACK implícito (entregar sem esperar confirmações, desempatar pela ordem de chegada em vez do id, não enviar ACKs), os três foram detectados. Na variante com ACK explícito, cinco bugs foram detectados: descartar todo ACK que chega ao topo da fila; não confirmar as próprias mensagens; não aplicar a regra de recepção de Lamport; entregar sem a condição (b); aceitar timestamp igual em vez de maior na condição (b). Duas outras alterações não mudam o comportamento, e os testes corretamente não as acusam: ignorar a evidência do próprio processo, que sempre existe porque ele confirma tudo o que recebe; e não incrementar o relógio ao enviar o ACK, que continua tendo timestamp maior.

Problemas encontrados pelos testes e corrigidos:

- **ACK que ultrapassa a mensagem** (modo `lamport`). A primeira versão descartava os ACKs que chegavam ao topo da fila. Numa das 300 sementes, o ACK de P2 para *m* chegou a P1 antes de *m* (vindo por outro canal) e foi descartado; *m* ficou presa para sempre. Agora um ACK só sai da fila quando há uma mensagem mais nova do mesmo processo (seção 3.2).

- **Traço atravessando um "Limpar".** Se uma pessoa limpava o quadro enquanto outra estava no meio de um traço, a réplica descartava o resto do traço (parecia uma lacuna), mas a interface o desenhava: a tela deixava de corresponder à réplica e mudava ao recarregar a página. Agora o traço continua no quadro limpo, e o processo só repassa à interface o que a réplica aplicou.
- **Timeout de retransmissão** igual ao dobro do maior RTT possível; reduzido ao RTT máximo + 50 ms, o que cortou pela metade a latência com perda de pacotes (de 784 para 418 ms no teste de carga com 8 pares).
- **Falha de processo deixava o sistema travado**: os pares sobreviventes ficavam presos numa sessão que nunca terminava (recusando a próxima), retransmitiam para o processo morto sem parar, e o coordenador quebrava ao tentar contatá-lo. Agora o sistema se recupera como descrito na seção 4.
- **Prévia que nunca sumia**: quando uma sessão era abortada, os trechos que a pessoa tinha desenhado e que nunca seriam entregues ficavam na tela; agora são descartados.

## 7.4. Avaliação experimental

Foram realizados dois experimentos, com cinco rodadas por configuração. O primeiro compara os mecanismos sem perda de mensagens, variando o número de pares entre 2 e 3. O segundo mantém 3 pares e varia a taxa de perda entre 0%, 2%, 5% e 10%.

### Experimento A — Número de pares

**Consistência**

![Consistência](experiments/results/expA/analysis/figs/fig1_consistencia_d0_j0_l0.png)

**Latência**

![Latência](experiments/results/expA/analysis/figs/fig2_latencia_d0_j0_l0.png)

**Custo em mensagens**

![Mensagens](experiments/results/expA/analysis/figs/fig3_mensagens_d0_j0_l0.png)

Sem ordenação, apenas 60% das sessões terminaram com réplicas consistentes. Os mecanismos `total` e `lamport` atingiram 100% tanto com 2 quanto com 3 pares. Essa garantia teve custo: em relação à ausência de ordenação, `total` utilizou aproximadamente 2 a 2,9 vezes mais mensagens, enquanto `lamport` utilizou 3 a 4 vezes mais. A latência média aumentou menos de 1 ms nos dois mecanismos.

### Experimento B — Perda de mensagens

**Consistência, latência e mensagens por taxa de perda**

| Taxa de perda | Consistência | Latência | Mensagens |
|---|---|---|---|
| 0% | ![Consistência 0%](experiments/results/expB/analysis/figs/fig1_consistencia_d0_j0_l0.png) | ![Latência 0%](experiments/results/expB/analysis/figs/fig2_latencia_d0_j0_l0.png) | ![Mensagens 0%](experiments/results/expB/analysis/figs/fig3_mensagens_d0_j0_l0.png) |
| 2% | ![Consistência 2%](experiments/results/expB/analysis/figs/fig1_consistencia_d0_j0_l2.png) | ![Latência 2%](experiments/results/expB/analysis/figs/fig2_latencia_d0_j0_l2.png) | ![Mensagens 2%](experiments/results/expB/analysis/figs/fig3_mensagens_d0_j0_l2.png) |
| 5% | ![Consistência 5%](experiments/results/expB/analysis/figs/fig1_consistencia_d0_j0_l5.png) | ![Latência 5%](experiments/results/expB/analysis/figs/fig2_latencia_d0_j0_l5.png) | ![Mensagens 5%](experiments/results/expB/analysis/figs/fig3_mensagens_d0_j0_l5.png) |
| 10% | ![Consistência 10%](experiments/results/expB/analysis/figs/fig1_consistencia_d0_j0_l10.png) | ![Latência 10%](experiments/results/expB/analysis/figs/fig2_latencia_d0_j0_l10.png) | ![Mensagens 10%](experiments/results/expB/analysis/figs/fig3_mensagens_d0_j0_l10.png) |

![Efeito da perda](experiments/results/expB/analysis/figs/fig4_perda_d0_j0.png)

Com o aumento da perda, a consistência do mecanismo sem ordenação caiu de 40% para 0%, enquanto `total` e `lamport` mantiveram 100% em todas as configurações. Em contrapartida, a latência dos mecanismos ordenados aumentou significativamente, chegando a aproximadamente 78 ms no `total` e 101 ms no `lamport`, com perda de 10%. O mecanismo `total` também apresentou menor custo em mensagens: utilizou entre 58% e 74% dos datagramas de `lamport`, dependendo da taxa de perda.

---

## 8. Garantias de consistência
 
Esta seção reúne o que a implementação garante, em que condições e o que fica de fora. Os dados da seção 7 são evidência de que a implementação cumpre a garantia, porém a garantia vem do algoritmo.
 
### 8.1 O que é garantido
 
Numa sessão sem falhas de processo e nos modos `lamport` e `total`:
 
- **Acordo e ordem total.** Todas as réplicas entregam o mesmo conjunto de operações, e duas operações quaisquer são entregues na mesma ordem relativa em todas elas.
- **Causalidade.** Se um processo entregou *m* antes de enviar *m′*, então *m* vem antes de *m′* em todas as réplicas.
- **Mesmo estado.** O quadro é uma função determinística da sequência entregue: réplicas que entregaram a mesma sequência têm o mesmo resumo de estado e a mesma imagem. Durante a sessão, a sequência entregue por um processo é sempre prefixo da entregue por outro: as réplicas podem estar em pontos diferentes da mesma história, mas nunca em histórias diferentes.
 
Como a garantia é obtida:
 
1. A posição de cada operação, o par *(L, id)*, é fixada no envio e viaja com a mensagem. Os pares são todos distintos, então existe uma única ordem possível.
2. Cada processo só entrega a mensagem de menor chave da fila, e só depois de ter visto, de todos os outros processos, algo com chave maior (condição (b)). Como os canais são FIFO, nenhuma mensagem de chave menor pode chegar depois. Logo, cada processo entrega em ordem crescente de chave.
3. O transporte entrega toda mensagem a todos os processos, então as sequências entregues têm os mesmos elementos, na mesma ordem.
4. Como a réplica é determinística, a mesma sequência produz o mesmo estado.
 
Isto é consistência entre réplicas, não fidelidade ao tempo real. A ordem total respeita a causalidade, mas não a ordem em que as pessoas de fato desenharam: de duas operações concorrentes, ganha a de menor *(L, id)*, e todos concordam com isso. A garantia vale também só para o quadro oficial: a prévia local é provisória e pode mudar de posição quando a operação é entregue.
 
### 8.2 Por que o transporte FIFO, sozinho, não basta
 
O FIFO só ordena mensagens **do mesmo remetente**. Entre remetentes diferentes não há ordem, e cada destino pode ver as mensagens intercaladas de um jeito. No exemplo, cada canal carrega uma única mensagem, então é FIFO trivialmente, e mesmo assim P2 e P3 aplicam *A* e *B* em ordens opostas:
 
```mermaid
sequenceDiagram
  participant P0
  participant P1
  participant P2
  participant P3
  Note over P0,P1: P0 envia A e P1 envia B, ao mesmo tempo
  P0->>P2: A
  P1->>P3: B
  P0->>P3: A
  P1->>P2: B
  Note over P2: recebe A, B → aplica A e depois B
  Note over P3: recebe B, A → aplica B e depois A
```
 
As operações do quadro não comutam, então as réplicas divergem. O modo `none` mostra isso na prática: usa exatamente o mesmo transporte confiável e FIFO e, mesmo assim, termina com um estado diferente por réplica em todas as configurações. Com a ordenação total, P2 e P3 esperam a evidência dos demais e entregam as duas operações na ordem dos timestamps (por exemplo, *A* (1, 0) antes de *B* (1, 1)).
 
A ordem global vem da camada de ordenação; o FIFO é o que torna segura a sua condição de entrega. Cada camada contribui com uma parte:
 
| Propriedade | Camada | Papel na ordem total |
|---|---|---|
| Toda mensagem chega a todos, uma vez | transporte | todas as réplicas têm as mesmas mensagens para ordenar |
| Mensagens do mesmo remetente chegam na ordem de envio | transporte | torna a condição (b) segura: algo de *Pₖ* com timestamp maior só chega depois de tudo o que *Pₖ* enviou antes |
| Posição global *(L, id)* de cada mensagem | ordenação | define uma única ordem para todos |
| Condição de entrega (b) | ordenação | detecta que nenhuma mensagem anterior está a caminho |
| Estado = função da sequência entregue | aplicação | mesma sequência ⇒ mesmo quadro |
 
### 8.3 Condições necessárias
 
- **Transporte confiável e FIFO**, inclusive para os ACKs da ordenação, que seguem na mesma sequência por remetente que os dados. Sem isso, ter visto algo de *Pₖ* com timestamp maior não implicaria que as mensagens anteriores de *Pₖ* já chegaram.
- **Timestamps crescentes por processo, na ordem de envio.** Em [`ordering.py`](ordering.py), o relógio é atualizado e a mensagem é entregue ao transporte sob o mesmo *lock*, então a ordem dos timestamps e a ordem de envio coincidem.
- **Grupo fixo e igual para todos.** A lista de membros vai na mensagem de início, e a regra de entrega espera evidência dos *N* processos.
- **Processos ativos até o fim da sessão.** Esta condição é de **vivacidade**: se um processo para de responder, a ordem não é violada, mas ninguém mais entrega.
- **Réplica determinística, atualizada só por operações entregues.** O quadro só muda com operações entregues, na ordem de entrega, e a validação dá o mesmo resultado em todas as réplicas.
- **Não são necessários** relógios físicos sincronizados nem um limite para o atraso da rede: os timestamps são lógicos, e perda ou atraso afetam a latência, não a ordem.
 
### 8.4 O que não é coberto
 
O que as limitações encontradas significam para a garantia:
 
- **Queda de um processo.** A entrega bloqueia nos demais e a sessão se perde. A ordem não é violada, mas não há garantia de que a sessão termine com as réplicas completas.
- **Queda do remetente no meio de um multicast.** A mensagem pode ter chegado a só parte do grupo. As sequências entregues continuam sendo prefixos umas das outras, mas podem parar em pontos diferentes, ou seja, sem acordo sobre o conjunto de mensagens. Isso exigiria sincronia virtual.
- **Rede particionada ou processo inalcançável por muito tempo.** Para a regra de entrega, equivale a uma queda: a entrega para, e o transporte segue retransmitindo (com *timeout* limitado a 3 s) até a comunicação voltar. Esse cenário não foi testado.
- **Entrada ou saída de processos durante a sessão.** O grupo é fixo.
- **Processos maliciosos ou com defeito arbitrário.** A validação confere o formato das mensagens, não a honestidade dos timestamps; um processo que os falsifique pode violar a ordem. Não há autenticação.
 
### 8.5 Como interpretar os resultados
 
- **O que os dados sustentam.** Em todas as configurações com ordenação total (tabelas de jitter e perda, Docker e testes de carga), as réplicas terminaram com um único estado final, e o modo `none`, com a mesma carga e o mesmo transporte, divergiu em todas. É esse contraste que permite atribuir a consistência à ordenação, e não a uma rede ou carga favoráveis.
- **O que não provam.** Execuções finitas não demonstram a garantia, como discutido na seção 8.1. Os testes de [`test_ordering.py`](tests/test_ordering.py) (300 sementes, com oráculo das condições (a) e (b)) conferem a implementação contra esse argumento em intercalações variadas, e os experimentos mostram que o conjunto funciona com atraso, jitter e perda.
- **Qual critério vale como consistência.** "Estados finais distintos" compara o resumo encadeado da sequência entregue, que é mais estrito que a imagem: duas réplicas podem ter pixels iguais com sequências diferentes (modo `none` com jitter 0: 4 estados, 0% de pixels divergentes). Por isso consistência, aqui, é mesmo resumo e mesma ordem de entrega; "pixels divergentes" mede só o efeito visível.
- **Escopo.** As tabelas usam 4 pares numa máquina; o Docker, 5 contêineres em duas regiões; a carga, 8 pares. Todos com a carga sintética de bots. Falhas de processo só foram exercitadas nos testes automatizados, não nas tabelas. O texto da seção 7 atribui as perdas de 15–20% ao modo `lamport`; para o `total`, a perda documentada é a de 2% da região B no Docker. Nada foi medido em nuvem real.
 
---

## 9. Limitações e trabalhos futuros

- **Grupo fixo por sessão.** Os membros são definidos no início; processos não entram nem saem durante uma sessão. Um navegador pode desconectar e reconectar à vontade (recebe o estado do seu processo), mas um *processo* novo só participa da próxima sessão.
- **Sem tolerância a falhas de processo.** A regra de entrega espera uma mensagem de *todos* os processos; se um deles cai, os outros param de entregar. O sistema detecta e se recupera (a interface mostra quem está bloqueando, o coordenador aborta a sessão e a próxima começa sem o processo morto), mas a sessão em andamento se perde. A ordem nunca é violada (seção 4), mas, se o remetente cai no meio de um multicast, alguns processos podem ter entregado mensagens que outros não receberam. Continuar a sessão sem o processo, com todos entregando as mesmas mensagens, exige **sincronia virtual** (multicast atômico): detectar a falha e trocar a visão do grupo. Antes da troca, os receptores encaminham entre si as mensagens ainda instáveis, que guardam em buffer, e só entregam as que já se tornaram estáveis (recebidas por todos os membros que não falharam). O buffer de histórico e os ACKs cumulativos do transporte já dão a informação de estabilidade, mas a troca de visão não foi implementada.
- **Custo de mensagens.** No modo `lamport`, cada operação gera *N* ACKs, cada um enviado a *N − 1* destinos (O(N²) datagramas, além dos ACKs e NACKs do transporte); o modo `total` evita boa parte deles quando há tráfego concorrente. Alternativas: um **sequenciador** central (menos mensagens, mas ponto único de falha), ou agrupar várias operações por mensagem.
- **Estado só em memória.** O quadro some quando a sessão termina, e a memória cresce com a sessão (≈ 1 MB a cada 1.000 operações); seria simples salvar o log de operações ou um *snapshot* periódico.
- **Barra de ferramentas pequena no celular.** A barra é desenhada dentro do canvas (como no `paint.js` original) e encolhe junto com ele: em telas estreitas os botões ficam com ≈ 20 px. Funciona, mas o ideal seria uma barra em HTML.
- **Não testado na nuvem.** Os experimentos usaram uma máquina só e contêineres com latência emulada pelo kernel; os passos para a nuvem estão na seção 6.4.
- **Sem segurança.** Não há autenticação nem criptografia; qualquer um que alcance as portas pode desenhar ou injetar datagramas (que, no entanto, são validados).

---

## 10. Referências

- A. S. Tanenbaum, M. van Steen. *Distributed Systems*, 3ª/4ª ed. — §6.2 (relógios lógicos de Lamport e multicast totalmente ordenado).
- L. Lamport. *Time, Clocks, and the Ordering of Events in a Distributed System.* Communications of the ACM, 21(7), 1978.
- F. B. Schneider. *Implementing Fault-Tolerant Services Using the State Machine Approach: A Tutorial.* ACM Computing Surveys, 22(4), 1990.
