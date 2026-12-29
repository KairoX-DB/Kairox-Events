#!/usr/bin/env bash
# Start the image without Cassandra: it must report healthy and take an event.
#   scripts/check-image.sh <image> [expected version]
set -euo pipefail
name=kairox-events-check-$$ token=$(openssl rand -hex 24)
trap 'docker rm -fv "$name" >/dev/null' EXIT
docker run -d --name "$name" -e KAIROX_EVENTS_TOKEN="$token" -e KAIROX_EVENTS_LISTEN=0.0.0.0:8094 \
  -e KAIROX_EVENTS_CASSANDRA=127.0.0.1:1 -p 127.0.0.1::8094 "$1" >/dev/null
timeout 60 sh -c 'until [ "$(docker inspect -f "{{.State.Health.Status}}" '"$name"')" = healthy ]; do sleep 1; done' \
  || { docker logs "$name"; echo "not healthy"; exit 1; }
url=http://$(docker port "$name" 8094)
answer=$(curl -sS --noproxy 127.0.0.1 -w ' %{http_code}' -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
  -d '{"stream":"check","events":[{"time":"2026-01-01T00:00:00Z","message":"hello"}]}' "$url/events")
[ "$answer" = '{"saved":1,"waiting":true} 202' ] || { docker logs "$name"; echo "unexpected answer: $answer"; exit 1; }
status=$(curl -sS --noproxy 127.0.0.1 -H "Authorization: Bearer $token" "$url/status")
echo "$status"
[ -z "${2:-}" ] || grep -qF "\"version\":\"$2\"" <<< "$status" || { echo "not version $2"; exit 1; }
