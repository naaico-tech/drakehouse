#!/bin/sh
# Graceful shutdown test on the running Compose stack (`make drain-test`): stops quack-1 while
# statements run on both Quack servers (gateway/smoke/drain_test.py), then starts it again. Passes if
# no statement failed, quack-1 drained and exited cleanly, and the gateway took it out of rotation
# while it shut down and back in once it was up.
set -u
compose=${COMPOSE:-docker compose --project-directory deploy/compose -f deploy/compose/docker-compose.yml}
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
out=$(mktemp)
trap 'rm -f "$out"' EXIT
fails=0
check() {
  if [ "$2" = ok ]; then echo "PASS  $1"; else echo "FAIL  $1: $2"; fails=$((fails + 1)); fi
}

$compose build -q gateway-smoke
$compose run --rm -T gateway-smoke python -u /drain_test.py > "$out" 2>&1 &
client=$!
until grep -q '^running$' "$out"; do
  kill -0 "$client" 2> /dev/null || break
  sleep 0.2
done
start=$(date +%s)
$compose stop quack-1 2> /dev/null
echo "quack-1 stopped after $(($(date +%s) - start)) s"
wait "$client"
client_exit=$?
cat "$out"
check "no statement failed while quack-1 shut down" "$([ "$client_exit" = 0 ] && echo ok || echo "exit $client_exit")"
log=$($compose logs --no-log-prefix --since "$since" quack-1)
check "quack-1 drained" "$(echo "$log" | grep -q 'quack server draining' && echo ok || echo 'no draining line in its log')"
check "and finished its statements before exiting" \
  "$(echo "$log" | grep -q 'statements still running' && echo 'it stopped with statements running' || echo ok)"
code=$($compose ps -a --format '{{.ExitCode}}' quack-1)
check "and exited cleanly" "$([ "$code" = 0 ] && echo ok || echo "exit code $code")"
gw() { $compose logs --no-log-prefix --since "$since" gateway; }
check "the gateway took it out of rotation as it shut down" \
  "$(gw | grep -q 'quack:quack-1:9494 out of rotation: it is shutting down' && echo ok || echo 'not in its log')"

$compose up -d --wait quack-1 2> /dev/null
back=no
for _ in $(seq 30); do
  if gw | grep -q 'quack:quack-1:9494 back in rotation'; then back=ok; break; fi
  sleep 1
done
check "and back in once it was up again" "$([ "$back" = ok ] && echo ok || echo 'not within 30 s')"
exit "$fails"
