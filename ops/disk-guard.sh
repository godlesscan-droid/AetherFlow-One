#!/usr/bin/env bash
set -Eeuo pipefail

FREE=$(df -Pk /opt | awk 'NR==2 {print $4}')

if (( FREE < 10485760 )); then
    sudo -n systemctl stop \
        aetherflow-one-derivatives.service
    echo "DISK_PROTECTION_ACTIVE"
    exit 1
fi
