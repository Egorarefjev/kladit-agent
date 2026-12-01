#!/bin/sh
set -eu
PATH=/usr/sbin:/usr/bin:/sbin:/bin
export PATH
if [ "$#" -lt 1 ] || [ "$#" -gt 2 ] || [ "$1" != --confirm ] || { [ "$#" -eq 2 ] && [ "$2" != --purge ]; }; then
    printf '%s\n' 'Usage: sudo sh /usr/local/lib/kladit-agent/uninstall.sh --confirm [--purge]' >&2
    exit 2
fi
[ "$(id -u)" -eq 0 ] || { printf '%s\n' 'Root is required.' >&2; exit 1; }
fail() { printf '%s\n' "$*" >&2; exit 1; }
for command in flock stat systemctl; do command -v "$command" >/dev/null || fail "Missing command: $command"; done
[ -d /usr/local/lib/kladit-agent ] && [ ! -L /usr/local/lib/kladit-agent ] && [ "$(stat -c %u /usr/local/lib/kladit-agent)" -eq 0 ] && [ "$(stat -c %a /usr/local/lib/kladit-agent)" = 755 ] || fail 'Not a managed installation.'
exec 9</usr/local/lib/kladit-agent
flock -n 9 || fail 'Agent maintenance already running.'
worker_profile=false
worker_unit=false
if [ -e /etc/systemd/system/kladit-worker.service ] || [ -L /etc/systemd/system/kladit-worker.service ] || [ -e /var/lib/kladit-worker ] || [ -L /var/lib/kladit-worker ]; then
    helper=/usr/local/lib/kladit-agent/worker-maintenance.sh
    [ -f "$helper" ] && [ ! -L "$helper" ] && [ "$(stat -c %u "$helper")" -eq 0 ] && [ "$(stat -c %a "$helper")" = 755 ] || fail 'Worker profile installed; update lifecycle helpers before uninstalling.'
    binary=/usr/local/lib/kladit-agent/kladit-agent
    [ -f "$binary" ] && [ ! -L "$binary" ] && [ "$(stat -c %u "$binary")" -eq 0 ] && [ "$(stat -c %a "$binary")" = 755 ] || fail 'Worker profile installed; unsafe agent binary.'
    . "$helper"
    worker_maintenance_check /usr/local/lib/kladit-agent/kladit-agent
fi
if [ "$worker_unit" = true ]; then systemctl disable --now kladit-worker.service; rm -f /etc/systemd/system/kladit-worker.service; fi
systemctl disable --now kladit-agent.timer
systemctl stop kladit-agent.service
rm -f /etc/systemd/system/kladit-agent.timer /etc/systemd/system/kladit-agent.service
if [ -d /etc/systemd/system/kladit-agent.service.d ]; then
    rm -f /etc/systemd/system/kladit-agent.service.d/connection.conf
    rmdir --ignore-fail-on-non-empty /etc/systemd/system/kladit-agent.service.d
fi
rm -f /usr/local/lib/kladit-agent/kladit-agent /usr/local/lib/kladit-agent/uninstall.sh /usr/local/lib/kladit-agent/worker-maintenance.sh /etc/kladit-agent/token
rmdir /usr/local/lib/kladit-agent
systemctl daemon-reload
if [ "${2:-}" = --purge ]; then
    rm -f /etc/kladit-agent/policy.json /etc/kladit-agent/connection.json
    rmdir --ignore-fail-on-non-empty /etc/kladit-agent
    printf '%s\n' 'Agent and configuration removed. Journal logs preserved.'
else
    printf '%s\n' 'Agent and local token removed. Policy, connection config and journal logs preserved.'
fi

if [ "$worker_profile" = true ]; then
    printf '%s\n' 'Worker journal, results, policy, overrides and UID retained; reinstall requires reconciliation.'
fi
