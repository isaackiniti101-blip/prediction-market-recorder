#!/usr/bin/env bash
set -euo pipefail

install -d -o rika -g rika -m 0750 /mnt/rika-limitless

cat > /usr/local/bin/rika-limitless-recorder <<'SCRIPT'
#!/usr/bin/env bash
set -euo pipefail
export RIKA_VENUES=limitless
export RIKA_COLLECTOR_ID=rika-westeurope-limitless
export RIKA_DATA_DIR=/mnt/rika-limitless
export RIKA_SHARD_COUNT=1
export RIKA_SHARD_INDEX=0
export RIKA_MAX_MARKETS_PER_VENUE=500
export RIKA_ALLOW_UNBOUNDED_MARKETS=false
unset RIKA_POLYMARKET_MANIFEST_PATH || true
exec /opt/rika/venv/bin/rika-recorder --log-level INFO
SCRIPT
chmod 0755 /usr/local/bin/rika-limitless-recorder

cat > /etc/systemd/system/rika-limitless.service <<'UNIT'
[Unit]
Description=Rika Limitless public full-book recorder
Wants=network-online.target
After=network-online.target chrony.service

[Service]
Type=simple
User=rika
Group=rika
EnvironmentFile=/etc/rika/runtime.env
ExecStart=/usr/local/bin/rika-limitless-recorder
Restart=on-failure
RestartSec=5s
KillSignal=SIGTERM
TimeoutStopSec=150s
LimitNOFILE=65536
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/mnt/rika-limitless

[Install]
WantedBy=multi-user.target
UNIT

systemd-analyze verify /etc/systemd/system/rika-limitless.service
systemctl daemon-reload
systemctl enable rika-limitless.service
systemctl start rika-limitless.service
systemctl is-active rika-limitless.service
