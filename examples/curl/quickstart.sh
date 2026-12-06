#!/bin/sh
# TickerAll Node quickstart over HTTP (curl).
#
# Gets a node grant, checks the node's health, opens a session for one MT5 account, reads
# the account, its positions and the latest quote, and closes the session. With
# DEMO_TRADE=1, on a demo account, it also opens and closes a 0.01-lot position.
#
# Required: TICKERALL_API_KEY MT5_LOGIN MT5_PASSWORD MT5_SERVER
# Optional: NODE_URL (default http://127.0.0.1:8080) SYMBOL (EURUSD)
#           TICKERALL_API_URL (https://api.tickerall.com) DEMO_TRADE=1
#           MT5_HOST, MT5_PORT (443): pin one trade server; without them the node finds the
#           server's addresses from MT5_SERVER
set -eu

API_URL=${TICKERALL_API_URL:-https://api.tickerall.com}
NODE_URL=${NODE_URL:-http://127.0.0.1:8080}
SYMBOL=${SYMBOL:-EURUSD}
: "${TICKERALL_API_KEY:?required}" "${MT5_LOGIN:?required}" "${MT5_PASSWORD:?required}"
: "${MT5_SERVER:?required}"

# One JSON string or number field from stdin (enough for these flat replies; use jq in real code).
field() { sed -n "s/.*\"$1\":[[:space:]]*\"\{0,1\}\([^\",}]*\).*/\1/p" | head -n 1; }
# JSON string escaping for values put into request bodies.
json_str() { printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'; }

# 1. A node grant from the TickerAll API, scoped to this one account (valid up to 300 s).
ACCOUNT_REF="$(printf '%s' "$MT5_SERVER" | tr '[:upper:]' '[:lower:]')/$MT5_LOGIN"
GRANT=$(curl -fsS -X POST "$API_URL/v1/node/grant" \
  -H "Authorization: Bearer $TICKERALL_API_KEY" -H 'Content-Type: application/json' \
  -d "{\"accountRefs\":[\"$(json_str "$ACCOUNT_REF")\"],\"ttlSeconds\":300}" | field token)
[ -n "$GRANT" ] || { echo "no grant returned" >&2; exit 1; }
node() { curl -fsS -H "Authorization: Bearer $GRANT" -H 'Content-Type: application/json' "$@"; }

# 2. Health (no grant needed).
echo "health: $(curl -fsS "$NODE_URL/healthz")"

# 3. Open a session. Do not retry this automatically: a failure is often a wrong password,
#    and brokers count repeated failed logins.
#    The body goes in on stdin so the password never shows up in the process list.
#    host/port go in only when MT5_HOST is set; otherwise the node resolves the server name.
ENDPOINT=
[ -z "${MT5_HOST:-}" ] || ENDPOINT=$(printf ',"host":"%s","port":%s' "$(json_str "$MT5_HOST")" "${MT5_PORT:-443}")
SESSION=$(printf '{"account":%s,"password":"%s","server":"%s"%s}' \
  "$MT5_LOGIN" "$(json_str "$MT5_PASSWORD")" "$(json_str "$MT5_SERVER")" "$ENDPOINT" \
  | node -X POST "$NODE_URL/v1/sessions" --data-binary @- --max-time 60 | field session_id)
[ -n "$SESSION" ] || { echo "the session did not open" >&2; exit 1; }
echo "session: $SESSION"
trap 'node -X DELETE "$NODE_URL/v1/sessions/$SESSION" >/dev/null && echo "session closed"' EXIT

# 4. Account, positions, a quote.
echo "session info: $(node "$NODE_URL/v1/sessions/$SESSION")"
echo "positions: $(node "$NODE_URL/v1/sessions/$SESSION/positions")"
echo "subscribe: $(node -X POST "$NODE_URL/v1/sessions/$SESSION/subscribe" -d "{\"symbol\":\"$SYMBOL\"}")"
sleep 2
echo "ticks: $(node "$NODE_URL/v1/sessions/$SESSION/ticks")"

# 5. DEMO ACCOUNTS ONLY: open 0.01 lot and close it again.
if [ "${DEMO_TRADE:-}" = 1 ]; then
  TYPE=$(node "$NODE_URL/v1/sessions/$SESSION" | field account_type)
  if [ "$TYPE" != Demo ]; then
    echo "demo trade skipped: the broker reports this account as '$TYPE', not 'Demo'"
    exit 0
  fi
  OPEN=$(node -X POST "$NODE_URL/v1/sessions/$SESSION/trades/open" --max-time 30 \
    -d "{\"symbol\":\"$SYMBOL\",\"buy\":true,\"volume\":0.01}")
  echo "open: $OPEN"
  TICKET=$(printf '%s' "$OPEN" | field position_ticket)
  case "$TICKET" in
    ''|null) ;;
    *) echo "close: $(node -X POST "$NODE_URL/v1/sessions/$SESSION/trades/close" --max-time 30 \
         -d "{\"ticket\":$TICKET}")" ;;
  esac
fi
