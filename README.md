# T9 PSIEM: Personal SIEM (team GHRLS)

A small SIEM for personal devices. Laptop logs and two replayed public datasets (CIC-IDS2017
network flows, LANL logins) go through Kafka; Python stream stages detect attacks and unusual
behaviour and group the alerts into incidents; Elasticsearch stores the results and Kibana shows them.

## Architecture

```
Data sources -> Kafka -> stream stages (Python) -> Elasticsearch -> Kibana
                                 batch jobs <- Elasticsearch
```

1. **Collect:** replays of CIC-IDS2017 and LANL, and live laptop logs (Winlogbeat, Filebeat), into Kafka.
2. **Detect:** four detectors, each with two stream stages (prepare, then score):
   model A and model B classify network flows, anomaly A and anomaly B flag unusual LANL hosts.
   All four send their alerts to one shared topic, `alerts.raw`.
3. **Correlate:** alerts are filtered, given a severity, and grouped into incidents per host.
4. **Store and show:** flows, predictions, scores, alerts and incidents go to Elasticsearch, with Kibana dashboards per part.
5. **Batch:** model training (anomaly A, attack types, model B), evaluation of models A and B, daily alert statistics and clustering.

Topics and message formats: `infra/README.md`, `infra/kafka/topics.txt`, `common/schema.py`.

## Team

| Member | Part |
|---|---|
| Rihem | CIC-IDS2017 replay, model A, Batch 2 (attack types) |
| Ghada | Model B, CIC-IDS2017 sink, evaluation of models A and B |
| Hajer | LANL replay, anomaly A |
| Slim | Anomaly B |
| Luka | Laptop collection, alert filter and incidents, batch 3, Kubernetes |

## Repository layout

```
Report_T9.pdf, T9_SIEM_presentation.pptx   final report and presentation
collectors/    data into Kafka (dataset replays, laptop logs)
stream/        stream stages and sinks to Elasticsearch
batch/         batch jobs (training, evaluation, statistics), e.g. anomaly_a_*.py, anomaly_b_*.py
models/        trained models (only anomaly B's is in git; the others are made by the batch jobs)
common/        shared code (alert format, Kafka and Elasticsearch helpers)
notebooks/     data analysis and model choices, one file per member (<name>_...)
dashboards/    Kibana dashboards, one file per member (<name>_...)
results/       final alerts per detector and the evaluation of models A and B
tests/         unit tests (python -m pytest)
tools/         helper scripts (exploration, health check, test alerts)
infra/, k8s/   Kafka topics, index template, Kubernetes files
docs/          screenshots and Luka's work notes
data/          datasets (not in git, see data/README.md)
Dockerfile, docker-compose.yml, requirements.txt   shared set-up
```

## Quick start

    pip install -r requirements.txt
    docker compose up -d        # Kafka, Elasticsearch, Kibana and the alert stages
    python infra/check_kafka.py

Run code from the project folder (`python -m stream.<file>`); each part's commands are in Components.
For replays, start only Kafka (`docker compose up -d kafka kafka-init`) to save memory.

## Data

Not in git: put the files in `data/`.

- CIC-IDS2017 (improved version): https://intrusion-detection.distrinet-research.be/CNS2022/
- LANL: https://csr.lanl.gov/data/cyber1/ (`auth.txt.gz`, `redteam.txt.gz`)
- Laptop logs: collected live (`collectors/beats/`)

## Components

### Rihem: replay, model A and Batch 2

On CIC-IDS2017. The replay streams the flows into Kafka as if they were live, stage 1 prepares
25 features per flow, model A classifies each flow as normal or attack while learning online,
and Batch 2 names the attack type from the stored flows.

| Part | Reads | Writes | Run |
|---|---|---|---|
| Replay | `data/*.csv` | `network.raw` | `python -m collectors.replay_cicids_kafka` (test: `--days tuesday --limit 5000`) |
| Stage 1: features | `network.raw` | `network.features` | `python -m stream.stage1_features_stream` |
| Stage 2: model A | `network.features` | `network.predictions-a`, `alerts.raw` | `python -m stream.stage2_model_a_stream` (`--fresh`: empty model) |
| Batch 2: attack type | `psiem-network-flows` | `models/batch2_attack_types.joblib` | `python -m batch.batch2_attack_types --mode train` (`evaluate`: scores) |
| Dashboard "Model A" | `psiem-network-predictions` | | import `dashboards/rihem_model_a.ndjson` in Kibana |

- **Model A:** Adaptive Random Forest (River), test-then-train: each flow is predicted first, then
  learned with its true label. A restart resumes from the saved model. One alert per
  attacker -> victim pair per minute.
- **Batch 2:** Extra Trees on the attack flows only (compared with Random Forest and gradient boosting).
- **Results:** model A on the 909,057 Thursday + Friday flows of the final run: accuracy 0.984,
  97.7% of attacks caught, 1.30% false alarms, F1 0.977 (weakest: Botnet, Infiltration,
  SQL Injection). Batch 2 (last 30% of each day and type): accuracy 0.977, macro F1 0.883.
- **Notebooks:** `rihem_01`–`rihem_03` (data, feature choice, validation), `rihem_05` (Batch 2).
- **Tests:** `python -m pytest tests/test_model_a_stream.py tests/test_batch2_attack_types.py`
- **Kubernetes:** `k8s/54-model-a.yaml` (stage 1, stage 2, the predictions sink, and Batch 2 every hour),
  started by `python k8s\k8s_up.py` with the other parts. The replay runs on the laptop.
- **Docker Compose:** `docker compose --profile model-a up -d` starts stage 1, stage 2 and the sink.

### Ghada: model B, the network sink and the evaluation

On CIC-IDS2017. Stage 1 summarises how each computer behaves every 30 s, model B (a random forest
trained in batch on the stored flows) classifies each flow as normal or attack, and the evaluation
compares models A and B.

| Part | Reads | Writes | Run |
|---|---|---|---|
| Stage 1: host windows | `network.features` | `network.host-windows` (one summary per computer per 30 s) | `python -m stream.stage1_aggregate` |
| Sink | `network.features` | `psiem-network-flows` | `python -m stream.sink_elasticsearch` (also `network.host-windows psiem-network-host-windows` and `network.predictions-b psiem-network-predictions`) |
| Batch 2: train once | `psiem-network-flows` | `models/model_b_once.joblib` | `python -m batch.training --task binary --mode once --until 2017-07-06 --output models/model_b_once.joblib` |
| Batch 2: retrain hourly | `psiem-network-flows` | `models/hourly/until-<hour>.joblib` | `python -m batch.retrain_hourly` |
| Stage 2: model B | `network.features`, `network.host-windows` | `network.predictions-b`, `alerts.raw` | `python -m stream.stage2_classify` (`$env:STAGE2_VARIANT="hourly"`: hourly model) |
| Evaluation of A and B | `network.predictions-a`, `network.predictions-b` | prints the scores | `python -m batch.evaluate` |
| Dashboard "Model B" | `psiem-network-*` | | import `dashboards/ghada_model_b.ndjson` in Kibana |

- **Model B:** `RandomForestClassifier(n_estimators=50, max_samples=0.2, min_samples_leaf=5)` on Rihem's
  25 features plus the host's traffic in the previous 30 s window. Two versions: B-once, trained on
  Monday-Wednesday, and B-hourly, trained again every hour on all the stored flows. Only B-once sends
  alerts: one per attacker -> victim pair per minute.
- **Results:** on the 909,057 Thursday + Friday flows of the final run, B-hourly caught 74.6% of attacks
  with 0.11% false alarms (F1 0.853); B-once caught 19.7% (F1 0.329), because Thursday and Friday bring
  attack types it never saw. Earlier split test on all five days (last 30% of each day): 99.71% of
  attacks caught, 0.73% false alarms, F1 0.987. Files: `results/evaluation_final.txt`,
  `results/ghada_model_b_final.jsonl` (54 alerts).
- **Kubernetes:** `k8s/53-model-b.yaml`, started by `python k8s\k8s_up.py` with the other parts. Before,
  load the trained model and the index template:
  `kubectl -n psiem create configmap model-b --from-file=models/model_b_once.joblib --from-file=infra/elasticsearch/templates/psiem-base.json`
- **Notebook:** `ghada_host_windows_analysis.ipynb` (why 30 s, normal vs attack windows).
- **Tests:** `python -m pytest tests/test_stage1.py tests/test_stage2.py tests/test_sink.py tests/test_training.py tests/test_retrain_hourly.py tests/test_evaluate.py`

### Hajer: anomaly A, LANL host anomaly detection

Finds unusual behaviour of a computer in the LANL logins: per host and 10 s window, an autoencoder ensemble gives a score from 0 to 1. A host with unusual windows in
2 different hours of one dataset day raises one alert. It says "unusual", not "attack".

| Part | Reads | Writes | Run |
|---|---|---|---|
| Replay | `data/sample/lanl_sample.jsonl.gz` | `lanl.raw` | `python -m collectors.replay_lanl_kafka --speed 100000` |
| Stage 1: rates and features | `lanl.raw` | `host.rates` (per host and 10 s window) | `python -m stream.stage1_rates` |
| Stage 2: score | `host.rates` | `host.anomaly-scores-a` (score per window), `alerts.raw` (one per host and day) | `python -m stream.stage2_scores` (needs `data/model_a_final.joblib`) |
| Sink | `host.anomaly-scores-a` | Elasticsearch `psiem-host-anomaly-scores` | `python -m stream.sink_elasticsearch host.anomaly-scores-a psiem-host-anomaly-scores` |
| Batch 1: model | `data/raw/auth.txt.gz` | `data/model_a_final.joblib` | `python -m batch.anomaly_a_series`, then `python -m batch.anomaly_a_train` |
| Dashboard "Anomaly A" | `psiem-host-anomaly-scores` | | Kibana -> Stack Management -> Saved Objects -> Import `dashboards/hajer_anomaly_a.ndjson` |
| Alert file for the correlation | | `results/hajer_anomaly_a_final.jsonl` (536 alerts from a real run) | |

### Slim: anomaly B

On LANL. Anomaly B counts new destination computers contacted by each source host in 60-second windows. A batch-trained `sktime` mean forecaster provides the expected novelty count; Stage 2 compares observed novelty against the saved forecast and historical calibration errors. Alerts with a score of at least 0.995 use the common `anomaly_b` alert format.

| Part | Reads | Writes | Run |
|---|---|---|---|
| LANL JSONL replay | `data/lanl_sample.jsonl` (uncompressed local sample) | Kafka `lanl.raw` | `python -m collectors.replay_lanl_jsonl_kafka --input data/lanl_sample.jsonl --topic lanl.raw` |
| LANL sink | LANL events from Kafka | Elasticsearch LANL events (`psiem-lanl-events`) | `python -m collectors.lanl_sink` |
| Stage 1: host normalization | Kafka `lanl.raw` | Kafka `host.events` | `python -m stream.stage_host_normalization` |
| Offline batch model | `data/lanl_sample.jsonl`, `data/redteam_sample.csv` | Host-minute features, `models/slim_anomaly_b_model.npz`, `slim_anomaly_b_final.jsonl` | `python -m batch.anomaly_b_pipeline` (scripts `batch/anomaly_b_*.py`) |
| Stage 2: anomaly scoring | Kafka `host.events`, saved `.npz` model | Kafka `alerts.raw` | `python -m stream.stage2_anomaly_b` |
| Alert validation | `slim_anomaly_b_final.jsonl` | Schema validation counts | `python -m tools.validate_file slim_anomaly_b_final.jsonl` |
| Tests | Stage 1 and Stage 2 Python modules | Test results | `python -m pytest -q tests/test_host_normalization.py tests/test_stage2_anomaly_b.py` |
| Dashboard "Anomaly B" | Elasticsearch `slim-anomaly-b-alerts` | Kibana dashboard | Kibana → Stack Management → Saved Objects → Import `dashboards/slim_anomaly_b.ndjson` |
| Alert file for correlation | Batch-generated alerts | `results/slim_anomaly_b_final.jsonl` (team integration copy) | Copy the validated export to `results/` if required by the team's integration process |

- **Run order:** From the project root, install `requirements.txt`, start Kafka, and make sure `lanl.raw`, `host.events` and `alerts.raw` exist. Run the offline batch pipeline first if you need to regenerate the `.npz` model. Start Stage 1 and Stage 2 in separate terminals before starting the JSONL replay.
- **Dataset format:** The Slim's replay command expects an uncompressed JSONL input. The Hajer's separate replay uses `data/sample/lanl_sample.jsonl.gz` and a different replay command. The dataset files are not stored in Git.
- **Dashboard note:** The local 2 chart Kibana dashboard was created using the 3 958 validated offline alerts imported into `slim-anomaly-b-alerts`, importing the saved dashboard alone does not import those documents.
- **Measured results:** 15,730,020 LANL events processed offline, 3 958 schema-valid anomaly alerts, 23 of 198 known RedTeam host-minute windows detected (11.62% recall), and 2 of 3 known RedTeam source hosts detected. An isolated three-event Kafka smoke test produced a valid alert. The stream uses in-memory host-destination history and assumes chronological events.


### Luka: filter, incidents and batch 3

#### Data contract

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

#### Rules

- **Filter (stage 1):** drop the alert if it breaks the format, is labelled BENIGN, has a score below 0.5, or repeats an `alert_id` already seen (the newest 20,000 ids are remembered).
- **Enrichment:** `base_points` = score × 60 + family weight (5 to 30) + 10 if an outside source attacks an inside destination, capped at 100.
- **Severity:** low below 40, medium 40 to 59, high 60 to 79, critical 80 and above.
- **Incidents (stage 2):** alerts from the same host join one incident, and a new one starts after 300 seconds of quiet. An incident's `severity_points` = half of its worst alert's points + up to 20 for the number of alerts + up to 20 for the detectors that agree + 10 for several attack families, capped at 100.

#### Batch jobs

- **Daily statistics:** counts alerts per day by label, source, family, severity, host, dataset and hour. Running it again gives the same result.
- **Clustering:** KMeans groups the alerts. The number of groups is chosen with the silhouette score, from 2 to 8.
- **Schedule:** the CronJob runs both every night at 00:10 (Europe/Budapest). You can run it by hand with `kubectl create job --from=cronjob/batch3-daily NAME`.

#### Dashboards

- **PSIEM - Daily Statistics:** total alerts, alerts per day by severity, alerts by attack family, top hosts, incidents per day, and alerts by hour.
- **PSIEM - Correlation and Patterns:** a heat map of hosts against attack families, a heat map of detectors against attack families, incidents over time, the top incidents, alert clusters, and cluster content by label.

Screenshots are in `docs/screenshots`.

## Results

`results/` holds the final runs: `evaluation_final.txt` (models A and B scored on the Thursday and
Friday CIC-IDS2017 flows) and one validated alert file per detector. Dashboard screenshots are in
`docs/screenshots/`.

## Deployment

- **Docker Compose** (shared set-up): `docker compose up -d`
- **Kubernetes** (optional): `docker build -t psiem-app:latest .` then `python k8s\k8s_up.py`
- **Dashboards:** import the `.ndjson` files of `dashboards/` in Kibana
  (Stack Management -> Saved Objects -> Import).

Addresses: Kafka `localhost:9092`, Elasticsearch http://localhost:9200, Kibana http://localhost:5601,
Kafka UI http://localhost:8080 (`docker compose --profile tools up -d kafka-ui`).
