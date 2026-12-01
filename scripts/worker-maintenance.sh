#!/bin/sh
# Sourced by root lifecycle scripts under the shared binary-directory lock (FD 9).
# FD 8 remains open/locked in the caller through replacement/removal; never unlock it here.
worker_maintenance_check() {
    worker_profile=false
    worker_unit=false
    worker_state=/var/lib/kladit-worker
    worker_service=/etc/systemd/system/kladit-worker.service
    if [ ! -e "$worker_service" ] && [ ! -L "$worker_service" ] && [ ! -e "$worker_state" ] && [ ! -L "$worker_state" ]; then return; fi
    worker_profile=true
    if [ -e "$worker_service" ] || [ -L "$worker_service" ]; then
        worker_unit=true
        [ -f "$worker_service" ] && [ ! -L "$worker_service" ] && [ "$(stat -c %u "$worker_service")" -eq 0 ] && [ "$(stat -c %a "$worker_service")" = 644 ] || fail 'Worker profile installed; unsafe unit.'
        [ "$(systemctl show kladit-worker.service -p User --value)" = kladit-worker ] || fail 'Worker profile installed; custom worker user unsupported.'
        [ "$(systemctl show kladit-worker.service -p StateDirectory --value)" = kladit-worker ] || fail 'Worker profile installed; custom state directory unsupported.'
        worker_start=$(systemctl show kladit-worker.service -p ExecStart --value)
        case "$worker_start" in
            *'argv[]=/usr/local/lib/kladit-agent/kladit-agent worker --token-file /run/kladit-worker/token ;'*|*'argv[]=/usr/local/lib/kladit-agent/kladit-agent worker --token-file /run/kladit-worker/token --drain ;'*|*'argv[]=/usr/local/lib/kladit-agent/kladit-agent worker --token-file /run/kladit-worker/token --resume ;'*) ;;
            *) fail 'Worker profile installed; custom ExecStart requires review.' ;;
        esac
        case "$(systemctl show kladit-worker.service -p ActiveState --value)" in inactive|failed) ;; *) fail 'Worker profile installed; completed drain and inactive service required.' ;; esac
    fi
    [ -d "$worker_state" ] && [ ! -L "$worker_state" ] && [ -f "$worker_state/.lock" ] && [ ! -L "$worker_state/.lock" ] || fail 'Worker profile installed; private journal required.'
    exec 8<"$worker_state/.lock"
    flock -n 8 || fail 'Worker profile installed; journal busy.'
    "$1" worker --maintenance-check --state "$worker_state" || fail 'Worker profile installed; completed drain required.'
}
