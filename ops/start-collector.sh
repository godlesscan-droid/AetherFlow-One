#!/usr/bin/env bash
set -Eeuo pipefail
cd /opt/aetherflow-one
ROOT=$PWD
C="$ROOT/environments/collector/bin"
ME=$(id -un)
[[ "$ME" =~ ^[a-z_][a-z0-9_-]*$ ]]
sudo -n true
sudo -n systemctl enable --now postgresql
pg_isready -q
if ! sudo -n -u postgres psql -XAt -v ON_ERROR_STOP=1 -c "SELECT 1 FROM pg_roles WHERE rolname='$ME'" | grep -qx 1; then
  sudo -n -u postgres createuser --no-superuser --no-createdb --no-createrole "$ME"
fi
if ! sudo -n -u postgres psql -XAt -v ON_ERROR_STOP=1 -c "SELECT 1 FROM pg_database WHERE datname='aetherflow_one'" | grep -qx 1; then
  sudo -n -u postgres createdb -O "$ME" aetherflow_one
fi
export PGHOST=/var/run/postgresql PGUSER="$ME" PGDATABASE=aetherflow_one
"$C/python" -c 'from cryptofeed.backends.postgres import CandlesPostgres; print(CandlesPostgres.create_table_sql()+";")' | psql -X -v ON_ERROR_STOP=1
psql -X -v ON_ERROR_STOP=1 -c 'CREATE INDEX IF NOT EXISTS candle_lookup ON candles (exchange,symbol,candle_start DESC);'
mkdir -p "$ROOT/config" "$ROOT/data"
CFG="$ROOT/config/collector.yaml"
cat > "$CFG" <<YAML
backends:
  postgres:
    type: postgres
    host: /var/run/postgresql
    user: $ME
    database: aetherflow_one
    queue:
      overflow: block
      max_depth: 10000
      batch_max: 500
      batch_interval: 0.5
exchanges:
  BINANCE_FUTURES:
    channels:
      candles: ['*-USDT-PERP']
    options:
      candle_interval: 1m
      candle_closed_only: true
  OKX:
    channels:
      candles: ['*-USDT-PERP']
    options:
      candle_interval: 1m
      candle_closed_only: true
workers: 2
on_feed_error: raise
stats_interval: 60
health_file: $ROOT/data/collector-health.json
YAML
"$C/cryptostore" check "$CFG" > "$ROOT/data/collector-plan.log" 2>&1 || {
    tail -n 40 "$ROOT/data/collector-plan.log"
    exit 1
}
sudo -n tee /etc/systemd/system/aetherflow-one-collector.service >/dev/null <<UNIT
[Unit]
Description=AetherFlow One native Cryptostore candle collector
After=network-online.target postgresql.service
Wants=network-online.target
StartLimitIntervalSec=600
StartLimitBurst=3
[Service]
User=$ME
WorkingDirectory=$ROOT
ExecStart=$C/cryptostore run $CFG
Restart=on-failure
RestartSec=60
MemoryMax=2G
NoNewPrivileges=true
[Install]
WantedBy=multi-user.target
UNIT
sudo -n systemctl daemon-reload
sudo -n systemctl enable --now aetherflow-one-collector.service
echo '=== COLLECTOR ==='
systemctl is-active aetherflow-one-collector.service
echo '=== STORED CANDLES ==='
psql -X -c 'SELECT exchange,count(DISTINCT symbol) AS symbols,count(*) AS rows,max(receipt_timestamp) AS last_received FROM candles WHERE closed IS TRUE GROUP BY exchange;'
echo '=== JOURNAL ==='
sudo -n journalctl -u aetherflow-one-collector.service -n 12 --no-pager
echo 'CANDLE_COLLECTOR_REQUESTED; PAPER_NOT_STARTED; REAL_ORDERS=false'
