#!/usr/bin/env bash
set -euo pipefail

runtime_env=/etc/rika/runtime.env
test -r "$runtime_env"
/opt/rika/venv/bin/python - "$runtime_env" <<'PY'
from __future__ import annotations

import pathlib
import sys

path = pathlib.Path(sys.argv[1])
values = {}
for line in path.read_text(encoding="utf-8").splitlines():
    key, separator, value = line.partition("=")
    if separator:
        values[key.strip()] = value.strip().strip('"').strip("'")
if not values.get("PREDICTFUN_API_KEY"):
    raise SystemExit("PREDICTFUN_API_KEY is missing from /etc/rika/runtime.env")
PY

install -d -o rika -g rika -m 0750 /mnt/rika-predictfun

cat > /usr/local/bin/rika-predictfun-recorder <<'SCRIPT'
#!/usr/bin/env bash
set -euo pipefail
export RIKA_VENUES=predictfun
export RIKA_COLLECTOR_ID=rika-westeurope-predictfun
export RIKA_DATA_DIR=/mnt/rika-predictfun
# Keep one process and one venue-level limiter until Predict.fun approves
# explicit multi-connection/key-sharing ceilings.
export RIKA_SHARD_COUNT=1
export RIKA_SHARD_INDEX=0
export RIKA_MAX_MARKETS_PER_VENUE=500
export RIKA_ALLOW_UNBOUNDED_MARKETS=false
unset RIKA_POLYMARKET_MANIFEST_PATH || true
exec /opt/rika/venv/bin/rika-recorder --log-level INFO
SCRIPT
chmod 0755 /usr/local/bin/rika-predictfun-recorder

cat > /etc/systemd/system/rika-predictfun.service <<'UNIT'
[Unit]
Description=Rika Predict.fun authenticated full-book recorder
Wants=network-online.target
After=network-online.target chrony.service

[Service]
Type=simple
User=rika
Group=rika
EnvironmentFile=/etc/rika/runtime.env
ExecStart=/usr/local/bin/rika-predictfun-recorder
Restart=on-failure
RestartSec=5s
KillSignal=SIGTERM
TimeoutStopSec=150s
LimitNOFILE=65536
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/mnt/rika-predictfun

[Install]
WantedBy=multi-user.target
UNIT

systemd-analyze verify /etc/systemd/system/rika-predictfun.service
systemctl daemon-reload
systemctl enable rika-predictfun.service
systemctl start rika-predictfun.service
systemctl is-active rika-predictfun.service
