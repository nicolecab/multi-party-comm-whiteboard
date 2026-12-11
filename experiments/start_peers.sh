#!/usr/bin/env bash
# Sobe vários pares nesta instância, em portas distintas.
# Uso: experiments/start_peers.sh <ip-do-GroupMngr> <qtd-de-pares> [ip-a-anunciar]
#   ip-a-anunciar: 'public' (padrão; use entre regiões), 'local' (IP privado; só dentro da mesma VPC/região)
#                  ou um IP explícito.
# Portas do par k (k = 0,1,2...): UDP 6800+k, TCP de controle 5700+k, HTTP 8000+k.
set -euo pipefail
GM="${1:?uso: $0 <ip-do-GroupMngr> <qtd-de-pares> [public|local|IP]}"
COUNT="${2:?uso: $0 <ip-do-GroupMngr> <qtd-de-pares> [public|local|IP]}"
ADV="${3:-public}"
cd "$(dirname "$0")/.."
mkdir -p logs
for k in $(seq 0 $((COUNT - 1))); do
  nohup python3 -u peerCommunicatorUDP.py --ip "$ADV" --groupmngr "$GM" \
    --udp-port $((6800 + k)) --tcp-port $((5700 + k)) --http-port $((8000 + k)) \
    > "logs/peer$k.log" 2>&1 &
  echo $! > "logs/peer$k.pid"
done
sleep 2
echo "$COUNT par(es) iniciado(s). Veja: tail -n 3 logs/peer*.log"
