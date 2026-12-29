#!/usr/bin/env bash
# Smoke tests — Render URL aur API key pass karo:
#   ./test.sh https://allindiadb-api.onrender.com <API_KEY>
set -u
BASE="${1:-http://127.0.0.1:8000}"
KEY="${2:-$(grep '^API_KEY=' .env 2>/dev/null | cut -d= -f2-)}"

hit () {
  local label="$1" path="$2"
  local meta
  meta=$(curl -s -o /tmp/_smoke_body.json -m 120 -w 'http=%{http_code} t=%{time_total}s' \
              -H "X-API-Key: $KEY" "$BASE$path")
  printf '\n=== %s  [%s]\n' "$label" "$meta"
  python3 -c "
import json,sys
try:
    d=json.load(open('/tmp/_smoke_body.json'))
except Exception:
    print(open('/tmp/_smoke_body.json','rb').read()[:300].decode('utf-8','replace'))
    sys.exit()
print('  status =', d.get('status'), '| count =', d.get('count'), '|', (d.get('message') or '')[:70])
" 2>/dev/null || head -c 300 /tmp/_smoke_body.json
  echo
}

printf 'health: '
curl -s -m 60 "$BASE/health" | head -c 300; echo
printf 'ping:   '
curl -s -m 30 "$BASE/ping" | head -c 100; echo

hit "demo (public, fictional rows)" "/demo/lookup?number=9876543210"
hit "lookup (phone)"                "/db/lookup?number=9876543210"
hit "lookup-alt"                    "/db/lookup-alt?number=9876543210"
hit "lookup-alt-only"               "/db/lookup-alt-only?number=9876543210"
hit "lookup-id"                     "/db/lookup-id?id=385116433690"
hit "lookup-aadhar-records"         "/db/lookup-aadhar-records?aadhar=385116433690"
hit "lookup-full"                   "/db/lookup-full?number=9876543210"
hit "lookup-email"                  "/db/lookup-email?email=devjroy@gmail.com"
hit "lookup-all"                    "/db/lookup-all?value=9876543210"
hit "db/status"                     "/db/status"
hit "db/monitor"                    "/db/monitor"

printf '\n=== auth (must be 401) ===\n'
curl -s -o /dev/null -m 30 -w 'no key   -> %{http_code}\n'  "$BASE/db/lookup?number=9876543210"
curl -s -o /dev/null -m 30 -w 'bad key  -> %{http_code}\n' -H "X-API-Key: nope" "$BASE/db/lookup?number=9876543210"
echo
