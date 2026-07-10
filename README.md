# Maritime Energy Market Intelligence Platform

A medallion-architecture data pipeline on Azure Databricks that tracks real-time tanker/LNG vessel traffic through major energy shipping chokepoints and correlates it with energy commodity prices — built to explore whether shipping activity can serve as a leading indicator for energy market movements.

## Overview

Global energy shipping flows through a handful of critical maritime chokepoints — the Strait of Hormuz, the Suez Canal, the Strait of Malacca. This project ingests live AIS (Automatic Identification System) vessel position data for tankers and LNG carriers passing through these chokepoints, combines it with daily energy commodity prices (Brent crude, WTI crude, Henry Hub natural gas), and builds toward a market-analysis and forecasting layer on top.

## Architecture

See `architecture.svg` for the full diagram. In short:

```
AISstream.io (live vessel data)  ─┐
                                    ├─► Local producer scripts ─► ADLS Gen2 (raw landing zone)
EIA API (energy prices)           ─┘
                                              │
                                              ▼
                                    Auto Loader (incremental ingestion)
                                              │
                                              ▼
                    ┌─────────────────────────────────────────┐
                    │   BRONZE   →   SILVER   →   GOLD         │
                    │  (raw)      (cleaned,      (aggregated   │
                    │              sessionized    KPIs +        │
                    │              transits)      market corr.) │
                    └─────────────────────────────────────────┘
                                              │
                        ┌─────────────────────┴─────────────────────┐
                        ▼                                           ▼
              ML Forecasting (MLflow)                    Dashboard (Databricks SQL)
```

Orchestrated end-to-end as a scheduled **Databricks Job** (`maritime_pipeline_daily`) with three dependency-chained tasks: `bronze_ingestion → silver_transforms → gold_aggregates`.

## Tech stack

- **Compute & orchestration:** Azure Databricks (Structured Streaming, Auto Loader, Databricks Jobs/Workflows)
- **Storage:** Azure Data Lake Storage Gen2, governed via Unity Catalog external locations and a managed-identity storage credential (no hardcoded keys)
- **Security:** Databricks Secrets for all API keys, Unity Catalog for storage governance
- **ML:** scikit-learn (GradientBoostingRegressor / GradientBoostingClassifier), tracked with MLflow
- **Data sources:** [AISstream.io](https://aisstream.io) (live AIS feed), [EIA Open Data API](https://www.eia.gov/opendata/) (energy commodity prices)
- **Visualization:** Databricks SQL Dashboards

## Data sources

| Source | Data | Update pattern |
|---|---|---|
| AISstream.io | Tanker/LNG position reports (lat/lon/speed/heading) near Hormuz, Suez, and Malacca | Streaming feed, batched into micro-batch JSON files |
| EIA Open Data API | Daily spot prices — Brent crude, WTI crude, Henry Hub natural gas | Daily |

## Pipeline layers

**Bronze** — raw ingested data, schema-on-read via Auto Loader with full lineage/checkpointing.

**Silver** —
- `silver.vessel_positions`: cleaned, deduplicated, filtered to tanker-type vessels (AIS type codes 80–89)
- `silver.vessel_transits`: raw position pings sessionized into discrete vessel transits per chokepoint (gap-based sessionization — a >1hr silence starts a new transit)
- `silver.energy_prices`: cleaned daily commodity price series

**Gold** —
- `gold.chokepoint_traffic_daily`: daily traffic aggregates per chokepoint (unique vessels, transit count, average dwell time, average speed)
- `gold.market_correlation`: joined daily view of vessel traffic against same-day energy prices — the core market-analysis table

## ML: Brent price forecasting

Three iterations, tracked in MLflow, each building on the last:

| Approach | Result | Takeaway |
|---|---|---|
| Regression on price **level** | MAE 9.66 (worse than naive) | Oil prices behave close to a random walk; predicting the level directly underperforms simply assuming "tomorrow ≈ today" (naive baseline MAE: 3.34) |
| Regression on price **change** | MAE 2.23 (beats naive), but only 37% direction accuracy | Improved magnitude accuracy, but poor at predicting up/down direction — a known tension in financial forecasting between magnitude and direction accuracy |
| Dedicated direction **classifier** | 69.2% direction accuracy | Splitting the problem — one model for magnitude, one for direction — meaningfully outperformed a single combined model |

This progression (including the failed first attempt) is intentionally left in the project as evidence of the diagnostic process, not just the final result.

## Orchestration

A Databricks Job (`maritime_pipeline_daily`) runs the full bronze → silver → gold chain daily on a schedule, using `trigger(availableNow=True)` Auto Loader semantics — incremental, checkpointed ingestion without the cost of an always-on streaming cluster. This is a deliberate cost/architecture tradeoff appropriate for the current data volume and available compute budget.

## Known limitations / next steps

- **Hormuz coverage gap**: the current AIS bounding box for the Strait of Hormuz has captured zero vessel pings so far; worth revisiting the coordinates.
- **Short collection window**: vessel traffic data collection began recently, so the traffic/price correlation table is still sparse. It will become more meaningful as more days accumulate.
- **ML model uses price data only** — a natural extension is incorporating chokepoint traffic as a leading-indicator feature once enough overlapping history exists.
- **True continuous streaming** was validated as functional but intentionally not left running continuously, to manage cloud compute cost on a trial account. The scheduled-job pattern is a legitimate production pattern for this scale of data.

## Author

Moustafa (Maher) Moharam — [github.com/MMaher23](https://github.com/MMaher23)
