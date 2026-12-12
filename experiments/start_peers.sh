#!/usr/bin/env bash
# Sobe vários pares nesta instância, em portas distintas.
# Uso: [TCP_BASE=5700] [UDP_BASE=6800] [HTTP_BASE=8000] experiments/start_peers.sh <ip-do-GroupMngr> <qtd-de-pares> [ip-a-anunciar]
#   ip-a-anunciar: 'public' (padrão; use entre regiões), 'local' (IP privado; só dentro da mesma VPC/região)
#                  ou um IP explícito.
# O par k (k = 0,1,2...) usa: UDP UDP_BASE+k, TCP de controle TCP_BASE+k, HTTP HTTP_BASE+k.
# Security group restrito a 5678-5680? Use:  TCP_BASE=5678 UDP_BASE=5678 experiments/start_peers.sh <IP-COORD> 2
set -euo pipefail
GM="${1:?uso: $0 <ip-do-GroupMngr> <qtd-de-pares> [public|local|IP]}"
COUNT="${2:?uso: $0 <ip-do-GroupMngr> <qtd-de-pares> [public|local|IP]}"
ADV="${3:-public}"
TCP_BASE="${TCP_BASE:-5700}"; UDP_BASE="${UDP_BASE:-6800}"; HTTP_BASE="${HTTP_BASE:-8000}"
cd "$(dirname "$0")/.."
mkdir -p logs
for k in $(seq 0 $((COUNT - 1))); do
  nohup python3 -u peerCommunicatorUDP.py --ip "$ADV" --groupmngr "$GM" \
    --udp-port $((UDP_BASE + k)) --tcp-port $((TCP_BASE + k)) --http-port $((HTTP_BASE + k)) \
    > "logs/peer$k.log" 2>&1 &
  echo $! > "logs/peer$k.pid"
  echo "par $k: UDP $((UDP_BASE + k)), TCP $((TCP_BASE + k))"
done
sleep 2
echo "$COUNT par(es) iniciado(s). Veja: tail -n 2 logs/peer*.log"
