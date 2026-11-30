#!/usr/bin/env bash
set -euo pipefail

install -d -o rika -g rika -m 0750 /mnt/rika-myriad

cat > /usr/local/bin/rika-myriad-recorder <<'SCRIPT'
#!/usr/bin/env bash
set -euo pipefail
export RIKA_VENUES=myriad
export RIKA_COLLECTOR_ID=rika-westeurope-myriad
export RIKA_DATA_DIR=/mnt/rika-myriad
export RIKA_SHARD_COUNT=1
export RIKA_SHARD_INDEX=0
export RIKA_MAX_MARKETS_PER_VENUE=500
export RIKA_ALLOW_UNBOUNDED_MARKETS=false
unset RIKA_POLYMARKET_MANIFEST_PATH || true
exec /opt/rika/venv/bin/rika-recorder --log-level INFO
SCRIPT
chmod 0755 /usr/local/bin/rika-myriad-recorder

cat > /etc/systemd/system/rika-myriad.service <<'UNIT'
[Unit]
Description=Rika Myriad public depth and execution recorder
Wants=network-online.target
After=network-online.target chrony.service

[Service]
Type=simple
User=rika
Group=rika
EnvironmentFile=/etc/rika/runtime.env
ExecStart=/usr/local/bin/rika-myriad-recorder
Restart=on-failure
RestartSec=5s
KillSignal=SIGTERM
TimeoutStopSec=150s
LimitNOFILE=65536
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/mnt/rika-myriad

[Install]
WantedBy=multi-user.target
UNIT

systemd-analyze verify /etc/systemd/system/rika-myriad.service
systemctl daemon-reload
systemctl enable rika-myriad.service
systemctl start rika-myriad.service
systemctl is-active rika-myriad.service
