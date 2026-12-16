#!/usr/bin/env bash
# Exercita a API na réplica 1. Acompanhe os data planes com `make logs`.
set -euo pipefail
API="${API:-http://localhost:8081}/v1/namespaces"

req() {
  echo "→ $1 $2 ${3:-}"
  curl -sS -X "$1" "$API/$2" ${3:+-H 'Content-Type: application/json' -d "$3"}
  echo
}

req POST checkout/toggles '{"key":"new-cart","type":"bool","value":true,"description":"Novo carrinho"}'
req POST checkout/toggles '{"key":"max-items","type":"number","value":50}'
req POST checkout/toggles '{"key":"theme","type":"json","value":{"color":"dark","beta":["a","b"]}}'
req POST payments/toggles '{"key":"provider","type":"string","value":"acme"}'
req PUT checkout/toggles/new-cart '{"type":"bool","value":false,"description":"Novo carrinho"}'
req DELETE checkout/toggles/max-items
sleep 3 # as sessões são publicadas a cada 2s
req GET checkout/clients
