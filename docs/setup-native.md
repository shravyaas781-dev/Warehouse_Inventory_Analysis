# Setup Guide: Native Mode (PostgreSQL + Grafana on the host)

> Choose this if you already have PostgreSQL with TimescaleDB and Grafana OSS installed on Windows.
> For Docker, see [setup-docker.md](setup-docker.md).

## Prerequisites

| Tool | Min Version | Notes |
|------|-------------|-------|
| Java | 17+ | Required for Kafka and Datagen |
| Apache Kafka | 3.9.1 | KRaft mode, 3 brokers |
| Python | 3.11+ | |
| PostgreSQL | 14–16 | With TimescaleDB extension |
| Grafana OSS | 10+ | |

## 1. One-time setup

```powershell
# Clone the repo
git clone <repo-url>
cd SPA_el

# Copy environment config
Copy-Item .env.example .env
# Edit .env — set KAFKA_HOME, DB_PASSWORD, etc.

# Create Python virtualenv and install dependencies
python -m venv venv
.\venv\Scripts\activate
pip install -r requirements.txt
```

## 2. Configure PostgreSQL for TimescaleDB

Add to `postgresql.conf`:
```
shared_preload_libraries = 'timescaledb'
```

Then restart PostgreSQL, and run the setup script:
```powershell
.\scripts\db-native-setup.ps1
```

This creates the `inventory` role, database, enables the extension, and applies `sql/init.sql`.

## 3. Format and start Kafka (one-time format)

```powershell
.\make.ps1 kafka-format    # one-time only — generates cluster ID
.\make.ps1 kafka-start
.\make.ps1 create-topics
```

## 4. Calibrate datasets → params.json

Place the three datasets in `data/raw/`:
- `zepto_inventory.csv`
- `india_retail_sales.csv`
- `online_retail_ii.csv`

Then:
```powershell
.\make.ps1 calibrate
.\make.ps1 build-datagen
```

## 5. Start Kafka Connect (requires Java 17+, Datagen plugin)

```powershell
.\make.ps1 connect-start
# Verify: Invoke-RestMethod http://localhost:8083/connectors
```

## 6. Start Grafana

```powershell
.\make.ps1 grafana
# Open http://localhost:3000  (admin/admin)
```

## 7. Run the live demo

```powershell
# Terminal 1: shaper
.\make.ps1 shaper

# Terminal 2: processor
.\make.ps1 processor

# Terminal 3: ML scorer (after training)
.\make.ps1 ml-scorer
```

## 8. Train ML models (offline, needs dataset runs first)

```powershell
.\make.ps1 dataset-run -Run baseline_train -Seed 1
.\make.ps1 dataset-run -Run baseline_val   -Seed 2
.\make.ps1 ml-train
.\make.ps1 dataset-run -Run test_mix -Seed 3 -Scenarios config/scenarios/test_mix.yaml
.\make.ps1 ml-eval
```

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `KAFKA_HOME not set` | Set it in `.env` and your shell |
| `timescaledb extension not found` | Check `shared_preload_libraries` in `postgresql.conf` |
| Port 3000 in use | Set `GRAFANA_PORT=3001` in `.env` |
| `fastavro` import error | `pip install fastavro` |
| Datagen plugin not found | Download from Confluent Hub → unzip to `$KAFKA_HOME\plugins\` |
