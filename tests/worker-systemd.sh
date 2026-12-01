#!/bin/sh
# Disposable CI host only: an actual systemd worker, TLS sync and credential sandbox.
set -eu
bundle=$1
fixture=$2
ca=/run/kladit-agent-ci-ca.pem
before=$(sha256sum /etc/kladit-agent/policy.json /etc/kladit-agent/token)
# Simulate an earlier installed uninstaller retained by a binary-only update.
python3 - <<'LEGACY'
from pathlib import Path
p = Path('/usr/local/lib/kladit-agent/uninstall.sh')
s = p.read_text()
start = s.index('if [ -e /etc/systemd/system/kladit-worker.service ]')
end = s.index('systemctl disable --now kladit-agent.timer', start)
p.write_text(s[:start] + s[end:])
LEGACY
legacy_helper=$(sha256sum /usr/local/lib/kladit-agent/uninstall.sh)
# Activation must not overlap a shared-binary update or removal, even in check mode.
(
    exec 9</usr/local/lib/kladit-agent
    flock -n 9
    if output=$(sh "$bundle/scripts/worker-install.sh" --allow-docker-worker --check 9<&- 2>&1); then exit 1; fi
    printf '%s\n' "$output" | grep -q 'Agent maintenance already running'
    test ! -e /etc/kladit-agent/worker-policy.json
    test ! -e /etc/systemd/system/kladit-worker.service
    ! getent passwd kladit-worker >/dev/null
)
sh "$bundle/scripts/worker-install.sh" --allow-docker-worker --check
test "$legacy_helper" = "$(sha256sum /usr/local/lib/kladit-agent/uninstall.sh)"
install -d /etc/systemd/system/kladit-worker.service.d
printf '[Service]\nEnvironment=SSL_CERT_FILE=%s\n' "$ca" > /etc/systemd/system/kladit-worker.service.d/ci.conf
sh "$bundle/scripts/worker-install.sh" --allow-docker-worker
cmp "$bundle/scripts/uninstall.sh" /usr/local/lib/kladit-agent/uninstall.sh
for cycle in 1 2; do
    rm -f "$fixture/worker-generation"
    systemctl restart kladit-worker.service
    attempt=0
    while [ ! -s "$fixture/worker-generation" ] && [ "$attempt" -lt 100 ]; do
        sleep 0.1
        attempt=$((attempt + 1))
    done
    if [ ! -s "$fixture/worker-generation" ]; then
        journalctl -u kladit-worker.service -n 30 --no-pager
        exit 1
    fi
    systemctl is-active --quiet kladit-worker.service
    if [ "$cycle" = 1 ]; then
        generation=$(cat "$fixture/worker-generation")
    else
        test "$generation" = "$(cat "$fixture/worker-generation")"
    fi
    test "$(stat -c %a /var/lib/kladit-worker)" = 700
    test "$(stat -c %a /var/lib/kladit-worker/state.json)" = 600
    test "$(stat -c %a /run/kladit-worker/token)" = 600
    test "$(systemctl show kladit-worker.service -p SupplementaryGroups --value)" = docker
    if systemctl show kladit-agent.service -p SupplementaryGroups --value | grep -qw docker; then exit 1; fi
done
# Existing binary lifecycle must refuse before stopping the metrics timer or losing state.
if worker_update_result=$(sh "$bundle/scripts/update.sh" 2>&1); then exit 1; fi
printf '%s\n' "$worker_update_result" | grep -q 'Worker profile installed'
if worker_remove_result=$(sh /usr/local/lib/kladit-agent/uninstall.sh --confirm --purge 2>&1); then exit 1; fi
printf '%s\n' "$worker_remove_result" | grep -q 'Worker profile installed'
systemctl is-active --quiet kladit-agent.timer
test "$before" = "$(sha256sum /etc/kladit-agent/policy.json /etc/kladit-agent/token)"
# Drain using the real unit/credential sandbox. Local permissions remain intact.
cat > /etc/systemd/system/kladit-worker.service.d/drain.conf <<'UNIT'
[Service]
ExecStart=
ExecStart=/usr/local/lib/kladit-agent/kladit-agent worker --token-file /run/kladit-worker/token --drain
UNIT
systemctl daemon-reload
systemctl restart kladit-worker.service
attempt=0
while systemctl is-active --quiet kladit-worker.service && [ "$attempt" -lt 100 ]; do sleep 0.1; attempt=$((attempt + 1)); done
[ "$(systemctl show kladit-worker.service -p ExecMainStatus --value)" = 0 ]
! systemctl is-active --quiet kladit-worker.service
state_before=$(sha256sum /var/lib/kladit-worker/state.json)
install -o kladit-worker -g kladit-worker -m 0600 /dev/null /var/lib/kladit-worker/retained-result
# Exercise a real version transition while the worker remains drained.
install -m 0755 "$fixture/old-worker" /usr/local/lib/kladit-agent/kladit-agent
sh "$bundle/scripts/update.sh"
cmp "$bundle/scripts/uninstall.sh" /usr/local/lib/kladit-agent/uninstall.sh
cmp "$bundle/scripts/worker-maintenance.sh" /usr/local/lib/kladit-agent/worker-maintenance.sh
test "$state_before" = "$(sha256sum /var/lib/kladit-worker/state.json)"
systemctl is-active --quiet kladit-agent.timer
sh /usr/local/lib/kladit-agent/uninstall.sh --confirm --purge
test -f /var/lib/kladit-worker/state.json
test -f /var/lib/kladit-worker/retained-result
test -f /etc/kladit-agent/worker-policy.json
getent passwd kladit-worker >/dev/null
test ! -e /usr/local/lib/kladit-agent
test ! -e /etc/systemd/system/kladit-worker.service
# Ownership evidence permits cleanup only on this disposable CI host.
python3 - "$generation" <<'VERIFY_WORKER_STATE'
import json,sys
from pathlib import Path
state=json.loads(Path('/var/lib/kladit-worker/state.json').read_text())
assert state['generation']==sys.argv[1] and state['current'] is None and state['drain']=='complete'
VERIFY_WORKER_STATE
rm -f /etc/systemd/system/kladit-worker.service.d/ci.conf /etc/systemd/system/kladit-worker.service.d/drain.conf /etc/kladit-agent/worker-policy.json
rmdir /etc/systemd/system/kladit-worker.service.d
rmdir /etc/kladit-agent
rm -rf /var/lib/kladit-worker
userdel kladit-worker
systemctl daemon-reload
# Restore metrics for the existing update matrix, preserving its custom override.
sh "$bundle/scripts/install.sh" --allow-metrics --config "$fixture/connection.json" --token-file "$fixture/token"
