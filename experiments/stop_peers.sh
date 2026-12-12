#!/usr/bin/env bash
# Para os pares iniciados por start_peers.sh nesta instância.
cd "$(dirname "$0")/.."
for f in logs/peer*.pid; do
  [ -f "$f" ] && kill "$(cat "$f")" 2>/dev/null && echo "parado $(cat "$f")"
  rm -f "$f"
done
