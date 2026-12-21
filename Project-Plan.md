# GridStream: real-time German power grid pipeline

Dec 19, 2026 · @Someone

## Overview

GridStream streams German power-grid and weather data through Kafka into a Databricks lakehouse, flags grid anomalies in near real time, and models the results as a star schema for analysis.

**Scenario.** You are the data engineer at a German energy company. The grid-operations and trading teams want one place to see how grid frequency, the generation mix, day-ahead prices and weather relate to each other, both live and historically. Source teams publish events to Kafka; you own the pipeline from Kafka to the dashboard. In this project you also play the source team by writing the producer.

**Goal.** Build an end-to-end pipeline that:

1. Publishes real energy and weather data to Kafka, with a replay mode and a synthetic mode for testing.
2. Ingests it with Spark Structured Streaming on Databricks into bronze, silver and gold Delta tables.
3. Handles late, duplicate, revised and invalid data correctly.
4. Serves a star schema and a dashboard that answer real energy-market questions.
5. Is tested, monitored and deployed as code.

**Skills practised.**

| Skill | Where it is used |
| --- | --- |
| Kafka: topics, partitions, keys, offsets, delivery guarantees | Producer and ingestion |
| Spark Structured Streaming: event time, watermarks, deduplication, exactly-once | Bronze and silver |
| Lakeflow Spark Declarative Pipelines and expectations | Whole pipeline |
| Delta Lake, Unity Catalog, upserts of revised data | Silver and gold |
| Dimensional modelling | Gold |
| CI/CD with GitHub Actions and Databricks Asset Bundles | Deployment |
| Energy-market knowledge | Business questions |

## Architecture and tech stack

Data flows one way: public APIs, a Python producer, Kafka, then a single Databricks pipeline that writes bronze, silver and gold Delta tables for a dashboard.

*Diagram: Kafka carries the data; Spark on Databricks turns it into a star schema (GridStream architecture · sources to dashboard)*

Databricks: Lakeflow pipeline, Unity Catalog\
Structured Streaming\
Public APIs · Energy-Charts · Open-Meteo weather\
producer.py · live, replay, synthetic · JSON, keyed, idempotent\
Kafka (Confluent Cloud) · 4 topics, keyed by source · 7-day retention\
Bronze · raw messages · + Kafka offsets\
Silver · parsed, validated · deduped, upserted\
Gold · star schema · 5 facts, 5 dims\
Dashboard · Databricks SQL · 6 questions + live\
Quarantine · rows + failed rule\
Frequency alerts · over 100 mHz off 50 Hz

In a real company a source team would own everything above the Databricks box; here you build it too, so you understand both sides.

| Layer | Tool |
| --- | --- |
| Producer | Python 3.11+, `confluent-kafka`, `requests`, pandas |
| Message broker | Kafka on Confluent Cloud (free tier); Docker in KRaft mode for local tests |
| Processing | Spark Structured Streaming in Lakeflow Spark Declarative Pipelines |
| Storage and governance | Delta Lake, Unity Catalog |
| Platform | Databricks Free Edition |
| Analytics | Databricks SQL dashboard |
| Deployment | Databricks Asset Bundles, GitHub Actions |
| Testing | pytest, ruff |

## Data sources

All four feeds come from two free APIs that need no API key: the Energy-Charts API from Fraunhofer ISE and Open-Meteo.

| Feed | Source | Resolution | Notes |
| --- | --- | --- | --- |
| Grid frequency | Energy-Charts | 1 second | Continental Europe synchronous area; nominal 50 Hz |
| Public power generation | Energy-Charts | 15 minutes | Germany, per production type (wind onshore, solar, lignite and so on); recent values get revised |
| Day-ahead price | Energy-Charts | 15 minutes | Bidding zone DE-LU, in EUR/MWh; can be negative |
| Weather | Open-Meteo | 15 minutes or hourly | Wind speed at 100 m, solar radiation, temperature for 4 to 6 German locations you choose (for example a North Sea coast site, an inland wind site and a southern solar site) |

**Rules for using the APIs**

- Read the Energy-Charts API documentation before coding and confirm the endpoint names, parameters and timestamp format.
- Energy-Charts tightened its rate limits in October 2025. Never poll every second: fetch a window of recent 1-second frequency values once a minute and publish them one by one with their original timestamps.
- Energy-Charts data may be used for non-commercial purposes with attribution. Credit Fraunhofer ISE (Energy-Charts) and Open-Meteo in the README and on the dashboard.
- Keep the original German field names wherever the raw data has them, and translate them in the data dictionary.

## Part 1: Producer

One Python script, `producer.py`, publishes all four feeds to Kafka in one of three modes chosen with `--mode`.

| Mode | What it does | Use it for |
| --- | --- | --- |
| `live` | Polls Energy-Charts and Open-Meteo on a schedule and publishes new values | The real system and the final demo |
| `replay` | Reads saved real data from files and publishes it at a chosen speed (1x, 10x, 100x) with its original event times | Day-to-day development and repeatable tests |
| `synthetic` | Generates realistic fake values and injects faults on purpose | Edge-case and load testing |

**Requirements for all modes**

1. Use `confluent-kafka` with `acks=all` and idempotence enabled, so a retried send is not written twice by the broker.
2. Serialise messages as JSON that follows the schemas in Part 2, and set a message key on every message.
3. Give every event a deterministic `event_id` built from its source, key and event time, so duplicates can be found downstream.
4. Add `ingest_time` (when it was sent) and `producer_mode` to every message, next to the source’s own `event_time`.
5. Read all settings (bootstrap servers, credentials, topic names, polling intervals, locations) from config and a `.env` file. No secrets in the code.
6. Log how many messages were sent per topic, and keep a run manifest (counts per topic, per fault type) that tests can compare against the lakehouse.
7. Stop cleanly on Ctrl+C: flush the producer before exiting.

**Live mode**

- Grid frequency: once a minute, fetch the last few minutes of 1-second values and publish only those not sent before (track the last event time sent).
- Generation and prices: poll every 15 minutes. Re-send the last few hours each time, because Energy-Charts revises recent values. The pipeline must treat these as updates, not duplicates.
- Weather: poll every 15 minutes for each location.
- If an API call fails, retry with backoff and log it. A failed poll must not crash the producer.

**Replay mode**

- A separate script, `download_history.py`, saves several days of real data from all four feeds as files (Parquet or JSON lines) once.
- Replay publishes the files in event-time order across all feeds, sleeping between messages according to `--speed`.
- The same files with the same flags must always produce the same messages.

**Synthetic mode**

Generates believable values (frequency around 50 Hz with small drifts, a solar curve that follows daylight, wind that changes slowly) and injects these faults, each with its own rate flag:

| Fault | Flag (example) | What the pipeline must do |
| --- | --- | --- |
| Duplicate message | `--dup-rate 0.02` | Store it once |
| Out-of-order event | `--disorder-rate 0.05` | Place it by event time |
| Late event (minutes behind) | `--late-rate 0.01 --late-max 600` | Accept it within the watermark; drop or flag it beyond |
| Revised value (same key and time, new value) | `--revise-rate 0.02` | Keep the latest version |
| Malformed JSON | `--bad-json-rate 0.005` | Send it to quarantine |
| Invalid value (frequency 0 Hz, negative wind speed) | `--invalid-rate 0.01` | Send it to quarantine with a reason |
| Schema version 2 (one field added, one renamed) | `--schema-v2-from <time>` | Keep running, map both versions |
| Frequency event (a sudden dip below 49.8 Hz) | `--freq-event-rate` | Raise an anomaly alert |
| Burst | `--eps 5000` | Keep up; measure lag and latency |

Add `--seed` so a synthetic run can be repeated exactly.

## Part 2: Kafka

Kafka runs on Confluent Cloud’s free tier, because Databricks cannot reach a Kafka broker on your laptop. A local Kafka in Docker (KRaft mode) is optional for testing the producer offline.

**Topics**

| Topic | Key | Partitions | Retention |
| --- | --- | --- | --- |
| `grid.frequency.v1` | synchronous area (`CE`) | 1 | 7 days |
| `grid.generation.v1` | production type | 3 | 7 days |
| `market.dayahead_price.v1` | bidding zone (`DE-LU`) | 1 | 7 days |
| `weather.observation.v1` | location id | 3 | 7 days |

In the README, explain the key choices: the key decides the partition, and order is only guaranteed within a partition. Frequency has one key, so one partition keeps it in order but cannot be scaled out. Say what you would change if the company had many measuring points.

**Message schemas (version 1)**

Every message carries these common fields:

| Field | Type | Meaning |
| --- | --- | --- |
| `event_id` | string | Deterministic id: source + key + event time |
| `schema_version` | int | 1, or 2 after the synthetic schema change |
| `event_time` | string, ISO 8601 UTC | When the value was measured or applies |
| `ingest_time` | string, ISO 8601 UTC | When the producer sent it |
| `producer_mode` | string | `live`, `replay` or `synthetic` |

Plus these fields per topic:

| Topic | Fields |
| --- | --- |
| `grid.frequency.v1` | `area`, `frequency_hz` |
| `grid.generation.v1` | `country`, `production_type`, `power_mw` |
| `market.dayahead_price.v1` | `bidding_zone`, `price_eur_mwh` |
| `weather.observation.v1` | `location_id`, `latitude`, `longitude`, `wind_speed_100m_ms`, `shortwave_radiation_wm2`, `temperature_2m_c` |

Document every field, its unit and its source field name in `docs/data_dictionary.md`.

**Stretch goal:** move from JSON to Avro with Confluent Schema Registry, and show how the version 2 schema change is handled with backward compatibility.

## Part 3: Bronze and silver on Databricks

One Lakeflow Spark Declarative Pipeline reads the four topics with Spark Structured Streaming and writes Delta tables in Unity Catalog, in a catalog such as `gridstream` with schemas `bronze`, `silver` and `gold`.

**Bronze: keep everything as it arrived**

1. One streaming table per topic, read with the Kafka source and `startingOffsets = earliest`.
2. Store the raw value as a string, plus Kafka metadata: topic, partition, offset, Kafka timestamp and load time.
3. No parsing and no filtering. A malformed message must still land here.
4. Kafka credentials come from a Databricks secret scope, never from the notebook or repository.

**Silver: clean, validate, deduplicate**

1. Parse the JSON into typed columns. Map schema version 2 onto the version 1 columns.
2. Validate each row with pipeline expectations. At minimum:
   - `event_time` is present and not in the future.
   - Frequency is between 49.0 and 51.0 Hz.
   - `power_mw` is not negative, except for production types that represent consumption (such as pumped-storage pumping).
   - Price is between -500 and 4,000 EUR/MWh (the day-ahead market’s technical limits; confirm the current values).
   - Weather values are in a physical range.
3. Send rows that fail, and messages that can’t be parsed, to a `silver.quarantine` table with the raw value, the topic and the rule that failed. Nothing is silently dropped.
4. Use event time with a watermark on each stream. Start with 2 minutes for frequency and 1 hour for the 15-minute feeds, and justify the values in the README.
5. Remove duplicates by `event_id` within the watermark.
6. Generation and price values can be revised. Upsert them by key and event time so the latest version wins, using AUTO CDC (formerly APPLY CHANGES) or a `MERGE` in `foreachBatch`. Keep the version history in an SCD type 2 table or an audit column.

**Real-time anomaly alerts**

From silver frequency, compute 1-minute windows (minimum, maximum, mean) and write a `silver.frequency_alerts` table whenever the frequency deviates more than 100 mHz from 50 Hz. Record the start, end, lowest or highest value and duration of each event.

**Running the pipeline**

- Check Databricks Free Edition’s limits before building: one active pipeline per type, and outbound internet access only after verifying your account.
- Run in continuous mode if available, otherwise triggered every few minutes. Note the latency this gives in the README.
- Restarting the pipeline must resume from the stored Kafka offsets, with no lost or duplicated rows.

## Part 4: Gold star schema

The gold layer is a star schema of four fact tables that share conformed date, time and location dimensions, so any two feeds can be joined on the same 15-minute interval.

**Fact tables**

| Table | Grain (one row per) | Measures | Foreign keys |
| --- | --- | --- | --- |
| `fact_grid_frequency_minute` | minute | mean, min and max frequency (Hz); seconds outside ±50 mHz and ±100 mHz | date, time |
| `fact_generation` | 15 minutes × production type | power (MW), energy (MWh) | date, time, energy source, bidding zone |
| `fact_dayahead_price` | 15 minutes × bidding zone | price (EUR/MWh) | date, time, bidding zone |
| `fact_weather` | 15 minutes × location | wind speed (m/s), solar radiation (W/m²), temperature (°C) | date, time, location |
| `fact_frequency_event` | frequency event | duration (s), extreme value (Hz) | date, time |

**Dimension tables**

| Table | Attributes |
| --- | --- |
| `dim_date` | date, weekday, weekend flag, month, quarter, year, German public holiday flag |
| `dim_time` | 15-minute slot, hour, peak or off-peak (08:00–20:00 on weekdays), daylight flag |
| `dim_energy_source` | production type, German name, fuel group (wind, solar, fossil, nuclear, storage, other), renewable flag, CO₂ factor (g/kWh) |
| `dim_bidding_zone` | zone code, countries, currency |
| `dim_location` | location id, name, federal state, latitude, longitude, site type (coastal wind, inland wind, solar) |

**Requirements**

1. Store all timestamps in UTC and derive local German time (Europe/Berlin) in the dimensions. Daylight-saving changes create a 23-hour and a 25-hour day; test both.
2. Use surrogate keys for dimensions, and an “unknown” member for facts that arrive before their dimension row.
3. Gold tables are materialised views or tables refreshed from silver, so a revised generation value updates the facts too.
4. Write down the source of the CO₂ factors you use in the data dictionary.

## Part 5: Analysis and dashboard

A Databricks SQL (AI/BI) dashboard built only on gold tables answers six business questions, each with a saved SQL query in `sql/analysis/`.

1. **Grid stability.** When did frequency deviate most in the last 7 days, and what was the generation mix at those times?
2. **Negative prices.** Do negative day-ahead prices line up with peaks in solar or wind output? Show the share of renewables during negative-price intervals.
3. **Renewable share.** What was the share of renewables in generation per hour, day and week?
4. **Weather to generation.** How closely does wind speed at the coastal sites track wind generation, and solar radiation track solar generation?
5. **Carbon intensity.** What was the estimated CO₂ intensity (g/kWh) per hour, and when was it lowest?
6. **Price and fossil generation.** How does the price change when lignite and gas generation rise?

The dashboard also shows a live panel: the latest frequency, the current alerts and the end-to-end lag. Write one paragraph per question in the README with what the data showed, in plain language for a trading or grid-operations reader.

## Part 6: Production habits

The pipeline is deployed, tested and monitored as code, the way a team would run it.

1. **Deployment as code.** Define the pipeline, jobs and dashboard with Databricks Asset Bundles, with `dev` and `prod` targets.
2. **CI/CD.** A GitHub Actions workflow runs linting (ruff), unit tests and `databricks bundle validate` on every pull request, and deploys to `dev` on merge to `main`.
3. **Unit tests.** Test the parsing, validation and synthetic-data functions with pytest on a local Spark session, without Kafka or Databricks.
4. **Monitoring.** Track per topic: consumer lag (latest Kafka offset minus processed offset), rows per minute, quarantine rate and end-to-end latency (`event_time` to silver load time). Alert when lag grows for 10 minutes or the quarantine rate passes 1%.
5. **Governance.** Use Unity Catalog grants: an analyst group can read gold only. Add table and column comments, so lineage and descriptions show in Catalog Explorer.
6. **Secrets.** Store credentials in `.env` locally and Databricks secrets in the workspace. Commit only `.env.example`.
7. **Cost awareness.** Stop compute when idle, and write down what a continuous pipeline would cost compared with a triggered one.

## Testing and acceptance criteria

The project is done when every test below passes, with its expected and actual result recorded in `docs/test_cases.md`.

| Id | Test | Mode | Pass when |
| --- | --- | --- | --- |
| T01 | Producer publishes all four feeds | live | Messages appear in every topic with valid keys and schemas |
| T02 | Replay is repeatable | replay | Two runs of the same files give identical silver tables |
| T03 | Counts reconcile | synthetic | Silver + quarantine row counts match the producer’s run manifest exactly |
| T04 | Duplicates removed | synthetic | Each `event_id` appears once in silver |
| T05 | Out-of-order events placed correctly | synthetic | Windows and gold facts match a batch recomputation |
| T06 | Late events within the watermark | synthetic | Included in silver and gold |
| T07 | Late events beyond the watermark | synthetic | Excluded from aggregates and counted in a metric; documented |
| T08 | Revised values | synthetic | Silver and gold hold only the latest value; history is kept |
| T09 | Malformed and invalid messages | synthetic | All in quarantine with the correct reason; the stream keeps running |
| T10 | Schema version 2 | synthetic | No failure; both versions land in the same silver columns |
| T11 | Frequency event detected | synthetic | Every injected event produces exactly one alert |
| T12 | Restart recovery | any | Stop the pipeline for 5 minutes while the producer runs; after restart no rows are lost or duplicated |
| T13 | Daylight-saving days | replay | The 23-hour and 25-hour days have the right number of 15-minute slots |
| T14 | Load | synthetic | Lag stays stable at 1,000 events/s; record the highest rate where it stays stable |
| T15 | Access control | n/a | The analyst group can read gold and cannot read bronze |

**Performance report.** In `docs/performance_metrics.md`, record throughput, average and 95th-percentile latency, and consumer lag at 10, 100, 1,000 and 5,000 events per second, as in your previous project.

## Deliverables and phases

Build in four phases, each ending with something that runs from end to end.

1. **Minimum working version.** Grid frequency only: producer (replay and live) → Kafka → bronze → silver with watermark, deduplication and quarantine.
2. **All feeds and the star schema.** Add generation, prices and weather, revised-value upserts, frequency alerts and the gold layer.
3. **Production grade.** Synthetic mode with all faults, the full test plan, monitoring, Asset Bundles and CI/CD.
4. **Polish.** Dashboard, analysis write-up, architecture diagram, performance report, English README with a German summary, and a short demo video.

**Deliverables**

| Deliverable | Location |
| --- | --- |
| Producer (three modes) and history download | `producer/producer.py`, `producer/download_history.py` |
| Pipeline code (bronze, silver, alerts, gold) | `pipelines/` |
| Asset Bundle configuration | `databricks.yml`, `resources/` |
| CI/CD workflow | `.github/workflows/` |
| Unit tests | `tests/` |
| Analysis queries | `sql/analysis/` |
| Data dictionary | `docs/data_dictionary.md` |
| Test cases | `docs/test_cases.md` |
| Performance metrics | `docs/performance_metrics.md` |
| Architecture diagram | `docs/architecture.png` |
| README in English, German summary | `README.md`, `README.de.md` |
| Demo video (3 to 5 minutes) | Linked from the README |

**Out of scope:** price or generation forecasting with machine learning, a self-hosted Kafka cluster, and Terraform. Each is a good follow-up project once this one is done.
