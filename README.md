# PSIEM: Personal SIEM (Luka's part)

Team T9: Ghada Ridene, Rihem Ben Abdallah, Hajer Talbi, Luka Tskhadadze, Slim Mekki.
This folder contains Luka's part: log collection, alert filtering and enrichment (stage 1),
incidents and severity (stage 2), daily statistics and clustering (Batch 3), and the Kibana dashboards.

## What PSIEM is

A SIEM (Security Information and Event Management) is a control room for security: it collects events from many
sources, stores them in one place, connects related events and raises alerts. PSIEM is a small SIEM for personal
laptops: it reads live logs from our own laptops and replays two public labeled datasets (CIC-IDS2017 and LANL)
as if they were live. Four detectors written by my teammates send alerts into Kafka, my stages clean and connect
them into incidents, and Elasticsearch and Kibana store and show the result.

## Architecture of my part

```
laptop logs --> Beats --> Kafka topic: raw-logs --> (sink) --> Elasticsearch: psiem-raw-logs
dataset rows --> replay script --> file --> Beats --> same topic

Teammates' alerts --> Kafka topic: alerts-raw
        |
        v
 STAGE 1 (me): filter + enrich
        |--> Kafka topic: alerts-enriched --> Elasticsearch: psiem-alerts
        v
 STAGE 2 (me): correlate into incidents + severity
        |--> Kafka topic: incidents --> Elasticsearch: psiem-incidents

BATCH 3 (me, once a day):
  read psiem-alerts --> daily stats --> psiem-daily-stats
  read psiem-alerts --> clustering --> psiem-alert-clusters

Kibana: reads all psiem-* indices --> my dashboards
```

Folder layout:

```
psiem-luka/
  docker-compose.yml     (Kafka, Elasticsearch, Kibana, Kafka UI, my programs)
  Dockerfile             (image psiem-app used for my programs)
  requirements.txt       (Python libraries)
  common/                (shared helper code: config, schema, Kafka and Elasticsearch helpers)
  collectors/            (Beats configs, dataset replay scripts)
  stream/                (raw sink, stage 1, stage 2)
  batch/                 (daily statistics, clustering, scheduler)
  tools/                 (fake alert generators, tests, health check)
  k8s/                   (Kubernetes files)
  kibana/                (exported dashboards)
  docs/screenshots/      (screenshots and health check output)
```

## How to start everything

Requirements: Docker Desktop, Python 3.11 or newer, Git. Replace `YOURNAME` with your Windows user name.

### Option 1: Docker Compose

```
docker compose up -d --build
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python -m tools.create_indices
python -m tools.health_check
```

The compose file starts Kafka, Elasticsearch, Kibana, Kafka UI and my programs (raw sink, stage 1, stage 2, Batch 3
scheduler). Then feed data (each in its own terminal):

```
python -m collectors.replay_cicids --file data/datasets/cicids2017/Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv --rate 5 --max 300 --reset
python -m collectors.replay_lanl --rate 5 --max 200 --reset
cd C:/filebeat
.\filebeat.exe -e -c C:/Users/YOURNAME/psiem-luka/collectors/beats/filebeat-replay.yml
```

Live laptop events (PowerShell as administrator):

```
cd C:/winlogbeat
.\winlogbeat.exe -e -c winlogbeat.yml
```

Test the alert path without teammates:

```
python -m tools.fake_alerts --count 100 --rate 20
python -m tools.scenario
```

Run the batch jobs by hand:

```
python -m batch.batch3_daily_stats --day today
python -m batch.batch3_clustering
```

### Option 2: Kubernetes (Docker Desktop with Kubernetes enabled, cluster type Kubeadm)

```
docker compose down
docker build -t psiem-app:latest .
python -m tools.k8s_up
```

`tools/k8s_up.py` applies the files in `k8s/`, waits until Kafka, Elasticsearch and Kibana are ready, creates the
topics and the indices, and then starts my programs. Afterwards import `kibana/psiem-dashboards.ndjson` in Kibana
(Stack Management, Saved Objects, Import). Useful commands: `kubectl get pods`, `kubectl logs deploy/stage1 --tail 30`,
`kubectl get cronjob`.

Addresses: Kibana http://localhost:5601, Elasticsearch http://localhost:9200, Kafka localhost:9092,
Kafka UI http://localhost:8085.

## Data contract

All four teammates send alerts as JSON messages to the Kafka topic `alerts-raw` with these fields:

| Field | Meaning | Example |
|---|---|---|
| alert_id | unique text id | a1b2c3 |
| timestamp | when it happened, UTC, ISO format | 2026-11-03T10:15:30Z |
| source_stage | who made it: model_a, model_b, anomaly_a, anomaly_b | model_a |
| dataset | where the data came from: live, cicids2017, lanl | cicids2017 |
| host | the machine name | laptop-luka |
| src_ip | source IP (can be empty) | 192.168.1.20 |
| dst_ip | destination IP (can be empty) | 8.8.8.8 |
| label | what was detected: DoS, BruteForce, PortScan, Anomaly, BENIGN | DoS |
| score | how sure, between 0 and 1 | 0.97 |
| details | a free place for extra facts | anything |

Kafka topics: `raw-logs`, `alerts-raw`, `alerts-enriched`, `incidents`.
Elasticsearch indices: `psiem-raw-logs`, `psiem-alerts`, `psiem-incidents`, `psiem-daily-stats`, `psiem-alert-clusters`.

## Rules

**Filter (stage 1).** An alert is dropped if it is invalid (breaks the contract: missing field, bad score or time),
if its label is BENIGN, if its score is below 0.5 (`MIN_SCORE`), or if its `alert_id` was already seen. The filter
remembers only the newest 20000 ids (`DEDUP_CACHE_SIZE`), so memory stays small. A higher minimum score means less
noise but more missed attacks.

**Enrichment (stage 1).** Every kept alert gets these fields: `src_ip_type` and `dst_ip_type` (private, public or
unknown), `attack_family` (dos, credential_access, reconnaissance, lateral_movement, command_and_control,
web_attack, anomaly, other), `base_points` (0 to 100), `base_severity`, `day`, `hour` and `enriched_at`.
`base_points` = score x 60 + family weight + 10 if the source is public and the destination is private
(an outsider attacks something inside). Family weights: lateral_movement 30, command_and_control 30,
credential_access 25, dos 20, web_attack 20, reconnaissance 10, anomaly 10, other 5. The maximum is 100.
Levels: below 40 low, 40 to 59 medium, 60 to 79 high, 80 and above critical.

**Correlation (stage 2).** Alerts belong to the same incident if they are about the same host and the quiet time
between them is at most 300 seconds (`INCIDENT_GAP_SECONDS`). After a longer quiet time the incident is closed and the
next alert starts a new one (a session window). Every host has its own incidents. Open incidents are kept in memory.

**Severity (stage 2).** Incident points (maximum 100) = worst single alert (max `base_points` x 0.5, up to 50)
+ number of alerts (1 point each, up to 20) + independent detectors that agree (10 per extra detector, up to 20)
+ 10 if the incident has several attack families. Levels: below 35 low, 35 to 54 medium, 55 to 74 high,
75 and above critical.

## Batch 3 jobs

- **Daily statistics** (`batch/batch3_daily_stats.py`): Elasticsearch aggregations count alerts per day in a long
  table in `psiem-daily-stats` (fields day, metric, key, count, avg_score). Metrics: total_alerts, alerts_by_label,
  alerts_by_source, alerts_by_family, alerts_by_severity, alerts_by_host, alerts_by_dataset, alerts_by_hour and
  incidents_by_severity. The row id is made of day, metric and key, so running the job twice replaces the rows
  (idempotent).
- **Scheduler** (`batch/run_scheduler.py`, on Kubernetes the CronJob `batch3-daily`): runs every day at 00:10,
  first for yesterday (final numbers), then for today (live preview), then the clustering.
- **Clustering** (`batch/cluster_features.py`, `batch/batch3_clustering.py`): stored alerts become numeric features
  (score, base_points, hour as sine and cosine, public IP flags, one-hot attack family and detector), are scaled with
  StandardScaler and grouped with KMeans (scikit-learn). k is chosen from 2 to 8 by the best silhouette score,
  `random_state=42`. Each cluster gets a readable name. Results go to `psiem-alert-clusters`.

## Dashboards (Kibana)

- **PSIEM - Daily Statistics:** total alerts, alerts per day by severity, alerts by attack family, top hosts,
  incidents per day by severity, alerts by hour of day.
- **PSIEM - Correlation and Patterns:** correlation map (heat map of hosts and attack types), detectors versus attack
  types, incidents over time by severity, top incidents table, alert clusters (attack patterns), cluster content by label.
- Export for backup: `kibana/psiem-dashboards.ndjson`.

## Screenshots

Files in `docs/screenshots/`:

- `dashboard-statistics.png` (dashboard PSIEM - Daily Statistics)
- `dashboard-correlation.png` (dashboard PSIEM - Correlation and Patterns)
- `kafka-ui.png` (Kafka UI with the topics)
- `critical-incident.png` (a critical incident)
- `discover-raw-logs.png` (Discover on psiem-raw-logs)
- `health_check.txt` (output of `python -m tools.health_check`)

## Known limits

- Stage 2 is stateful and keeps open incidents in memory. If it crashes, open incidents are lost. It runs as exactly one copy.
- KMeans assumes round clusters of similar size, and k must be chosen.
- The replayed datasets are not real live traffic.
- Kafka has no disk on Kubernetes: its messages are lost when its pod restarts.
- One node, no passwords: this is a school project, not a secure product.
- The LoadBalancer trick for `localhost` addresses works on Docker Desktop. On other clusters use `kubectl port-forward`.

## What I learned

(Write 3 to 5 sentences in your own words here before the final hand-in: stream versus batch, why Kafka sits in the
middle, what Kubernetes adds to Docker.)