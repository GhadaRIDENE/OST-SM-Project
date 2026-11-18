# PSIEM: Security Information and Event Management, team GHRLS

PSIEM collects logs, detects attacks with four models, groups the alerts into incidents, and shows the results in dashboards. It runs on one laptop, on Kubernetes, and can be rebuilt from the files in this repository with one command.

## What it does, in short

1. **Collect:** laptop logs (Winlogbeat) and two replayed datasets (CIC-IDS2017 network traffic and LANL logins) go into Kafka.
2. **Detect:** four detectors (model A, model B, anomaly A, anomaly B) send alerts to one topic, `alerts.raw`.
3. **Filter and enrich (my part):** stage 1 drops invalid, benign, low-score and duplicate alerts, then adds an attack family, base points and a severity.
4. **Correlate (my part):** stage 2 groups alerts from the same host into incidents, and gives each one a severity from 0 to 100.
5. **Store and show:** every event and alert is saved in Elasticsearch, and Kibana shows the dashboards.
6. **Batch:** a nightly job at 00:10 computes daily statistics and clusters the attack patterns with KMeans.

## How to run (Kubernetes)

Requirements: Docker Desktop with Kubernetes enabled (Kubeadm), and Python 3.11 or newer.

```
docker build -t psiem-app:latest .
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python k8s\k8s_up.py
```

Then open Kibana at http://localhost:5601, and import `kibana/psiem-dashboards.ndjson` (Stack Management → Saved Objects → Import, choose Overwrite if asked).

Addresses from your own computer:
- Kafka: `localhost:9092`
- Elasticsearch: `http://localhost:9200`
- Kibana: `http://localhost:5601`
- Kafka UI: `http://localhost:8080` (optional)

Start your laptop tools only when you need them:
- **Winlogbeat** (live laptop logs): must be started from an administrator PowerShell, because it reads the Security log.
- **Filebeat** (replayed logs): reads the replay file and sends it to Kafka.

## Kubernetes files (folder `k8s/`)

- `00-namespace.yaml`: the room called `psiem`
- `10-kafka.yaml`: Kafka, with a Service for the cluster and a LoadBalancer for the laptop
- `20-elasticsearch.yaml`: Elasticsearch, with a 5 GB disk so its data survives restarts
- `30-kibana.yaml` and `40-kafka-ui.yaml`: the web pages
- `50-config.yaml`: the ConfigMap with the addresses, read by every program
- `51-stream.yaml`: stage 1, stage 2 and the raw sink, one copy each
- `60-batch3-cronjob.yaml`: the nightly batch job
- `k8s_up.py`: starts everything in two phases (infrastructure first, programs second)

## Data contract

Every alert is one line of JSON, on the topic `alerts.raw`.

| Field | Meaning |
|-------|---------|
| `alert_id` | unique id, used to remove duplicates |
| `timestamp` | when the event happened, UTC, like `2026-11-03T10:15:30Z` |
| `source_stage` | `model_a`, `model_b`, `anomaly_a` or `anomaly_b` |
| `dataset` | `live`, `cicids2017` or `lanl` |
| `host` | the computer the alert is about |
| `label` | the attack name, or `attack` when the type is unknown |
| `score` | how confident the detector is, from 0 to 1 |
| `count` | optional: the number of flows in that minute (default 1) |

## Rules

- **Filter (stage 1):** drop the alert if it breaks the format, is labelled BENIGN, has a score below 0.5, or repeats an `alert_id` already seen (the newest 20,000 ids are remembered).
- **Enrichment:** `base_points` = score × 60 + family weight (5 to 30) + 10 if an outside source attacks an inside destination, capped at 100.
- **Severity:** low below 40, medium 40 to 59, high 60 to 79, critical 80 and above.
- **Incidents (stage 2):** alerts from the same host join one incident, and a new one starts after 300 seconds of quiet. An incident's `severity_points` = half of its worst alert's points + up to 20 for the number of alerts + up to 20 for the detectors that agree + 10 for several attack families, capped at 100.

## Batch jobs

- **Daily statistics:** counts alerts per day by label, source, family, severity, host, dataset and hour. Running it again gives the same result.
- **Clustering:** KMeans groups the alerts. The number of groups is chosen with the silhouette score, from 2 to 8.
- **Schedule:** the CronJob runs both every night at 00:10 (Europe/Budapest). You can run it by hand with `kubectl create job --from=cronjob/batch3-daily NAME`.

## Dashboards

- **PSIEM - Daily Statistics:** total alerts, alerts per day by severity, alerts by attack family, top hosts, incidents per day, and alerts by hour.
- **PSIEM - Correlation and Patterns:** a heat map of hosts against attack families, a heat map of detectors against attack families, incidents over time, the top incidents, alert clusters, and cluster content by label.

Screenshots are in `docs/screenshots`.

## Test results

The full integration test (day 31) is in NOTES.md, with the result of each check. Checks 1 to 4 and 6 to 8 pass. Check 5 (duplicate removal) was not measured before and after. Check 9 (recovery after a restart) fails: the count of alerts did not grow after the restart, and this is still under investigation.

## What I learned

(Write three to five sentences in your own words: the difference between stream and batch processing, why Kafka sits in the middle of the system, and what Kubernetes adds compared with Docker Compose.)

## Known limits

- Kafka keeps no data on a disk in this setup, so restarting its pod clears the topics. Recreate them after a restart.
- One node and no passwords: this is a school project, not a secure product.
- Stage 2 keeps open incidents in memory, so it runs as exactly one copy. A restart loses the incidents still open.
- The datasets are replayed, not real live traffic.
- The LoadBalancer addresses work on Docker Desktop. On other clusters, use `kubectl port-forward`.
- Only the laptop's Kubernetes is used. Teammates cannot reach it, so the team's shared setup is the Docker Compose file.
- Model B and the anomaly detectors are trained on the replayed data, so their results show the pipeline working, not their real accuracy.

## Team

- Luka: stage 1 (filter and enrichment), stage 2 (incidents and severity), batch 3 (statistics, clustering), laptop collection, Kubernetes deployment and this README.
- Rihem: model A and Batch 2 (labelled attack types), CIC-IDS2017 replay.
- Ghada: model B.
- Hajer: LANL replay, anomaly A.
- Slim: anomaly B.