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
collectors/    data into Kafka (dataset replays, laptop logs)
stream/        stream stages and sinks to Elasticsearch
batch/         batch jobs (training, evaluation, statistics)
m3_anomaly_b/  anomaly B pipeline
common/        shared code (alert format, Kafka and Elasticsearch helpers)
notebooks/     data analysis and model choices
dashboards/    Kibana dashboards
results/       final alerts and evaluation
tests/         unit tests
infra/, k8s/   Kafka topics, Docker and Kubernetes set-up
data/          datasets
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

### Ghada: model B and the network sink

On CIC-IDS2017. Stage 1 summarises how each computer behaves over time, so model B can
detect attacks made of many small connections (scans, DoS) that look normal one by one.

| Part | Reads | Writes | Run |
|---|---|---|---|
| Stage 1: host windows | `network.features` | `network.host-windows` (one summary per computer per 30 s) | `python -m stream.stage1_aggregate` |
| Sink | `network.features` | Elasticsearch `psiem-network-flows` | `python -m stream.sink_elasticsearch` |
| Evaluation of models A and B | `network.predictions-a`, `network.predictions-b` | prints the scores | `python -m batch.evaluate` |

- Host windows use the dataset time (`orig_timestamp`); each window is sent once, when all its flows have arrived.
- The sink stores each flow once, even if it reads it twice.
- The evaluation runs once at the end of the final run. It scores Thursday + Friday only, on the
  flows both models answered: accuracy, attacks caught, false alarms, F1, latency, recall per
  attack type, and detection delay (seconds of dataset time from an attack's first flow to its
  first flow predicted as attack).
- Analysis of the windows (why 30 s, normal vs attack windows): `notebooks/ghada_host_windows_analysis.ipynb`.
- Tested live on 30,000 real flows: all 29,968 flows from Rihem's stage 1 counted and stored, no duplicates.

#### Batch 2: training model B

Reads the flows stored in Elasticsearch (`psiem-network-flows`), so the replay, Rihem's stage 1
and the sink must have run first.

| Command | What it does |
|---|---|
| `python -m batch.training --task binary --mode once --until 2017-07-06 --output models/model_b_once.joblib` | the model stage 2 uses: trained on Monday-Wednesday (the flows before Thursday), scored live on Thursday + Friday |
| `python -m batch.training --task binary --mode evaluate --output models/model_b_binary.joblib` | attack or not: trains on the first 70% of each day and label, tests on the last 30% |
| `python -m batch.training --task multiclass --mode evaluate --output models/model_b_multiclass.joblib` | which attack: the same split, on attack flows only |
| `python -m batch.retrain_hourly` | during the run: after each hour of data, trains again on all the stored flows and saves `models/hourly/until-<hour>.joblib` |

- Tested live (100,000 Tuesday + 60,000 Wednesday flows through the replay, Rihem's stage 1 and the
  sink): the training read every stored flow from Elasticsearch (99.2% of FTP-Patator caught, no
  false alarm); the hourly retraining saved one model per complete hour; stage 2 (`hourly`) used for
  each flow only a model from before its hour. Wednesday shows why: DoS Slowloris was missed at
  12:00 (never seen yet) and 53% caught at 13:00, once the 12:00 flows had been learned.
- Agreed with Rihem: the flows cleaned by her stage 1, her 25 features and her `is_attack` labels,
  plus the traffic of the flow's host in the previous 30 s window (`host_*` columns).
- Model: `RandomForestClassifier(n_estimators=50, max_samples=0.2, min_samples_leaf=5)`, trained
  on every attack flow and at most 50,000 random normal flows per hour.
- `--no-host-windows` trains on Rihem's 25 features only, to measure what the host windows add.
- Results on all five days, first measured from the CSVs (the same flows; test = last 30% of each
  day and label, 629,527 flows), about 1 minute per model:
  - attack or not: 99.71% of attacks caught, 0.73% false alarms, F1 0.987. Weak only on very
    rare or slow attacks: DoS Slowhttptest 70%, Infiltration 10%, Heartbleed and SQL Injection
    (3 test flows each) missed.
  - which attack: 87% accuracy; most errors are Portscan and Infiltration - Portscan mixed up
    (the same kind of traffic).

#### Stage 2: model B on the live flows

| Reads | Writes | Run |
|---|---|---|
| `network.features`, `network.host-windows` | `network.predictions-b` (one per flow), `alerts.raw` (one per attacker -> victim pair per minute) | `python -m stream.stage2_classify` |

- Uses `models/model_b_once.joblib` (trained on Monday-Wednesday). `$env:STAGE2_VARIANT="hourly"` uses
  the model retrained every hour instead, reloaded each time a newer one is saved.
- Predictions have the same fields as model A's, with `model` = `B` and `variant` = `once` / `hourly`.
- Only the `once` version sends alerts (the `hourly` one writes predictions only), so Luka never
  gets the same attack twice.
- Alerts have the same fields as model A's: `alert_id` = `model_b-<src_ip>-<dst_ip>-<minute>`,
  `timestamp` = start of the minute, `host` = the attacked computer, `count`, `true_label` (for scoring only).
- Tested live on 100,000 Thursday flows: every flow answered once, none missed; alert counts add up
  to the predicted attacks, no repeated `alert_id`. The once model catches almost none of Thursday's
  web attacks (104 flows), because Monday-Wednesday has no web attacks: the hourly model is meant to fix this.

#### Model B on Kubernetes

`k8s/53-model-b.yaml`: stage 1, the three sinks, stage 2 (once and hourly) and the hourly retraining,
started by `python k8s\k8s_up.py` with the other parts. Before, load the model trained in batch
(not in the image) and the index template into the cluster:

```powershell
kubectl -n psiem create configmap model-b --from-file=models/model_b_once.joblib --from-file=infra/elasticsearch/templates/psiem-base.json
```

- Each pod first creates the topics it needs; the flow sink first loads the index template.
- The hourly models are saved on the disk `model-b-hourly`, shared by the retraining and stage 2 hourly.
- Check: `kubectl -n psiem get pods`; logs of one part: `kubectl -n psiem logs deploy/model-b-stage2-once`.
- Tested on Docker Desktop Kubernetes (kind, 1 node, WSL memory 6 GB) with the models of the final run
  and 10,000 Thursday flows: all 7 pods running without restart, every flow stored (9,980 after
  Rihem's stage 1), both versions predicting the same flows, 258 host windows.
- From the laptop, Kafka on Kubernetes answers on 127.0.0.1 only; Python clients that try ::1 first
  (replay, stage 1 of Rihem) need `kubectl -n psiem port-forward --address ::1 svc/kafka-external 9092:9092`.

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
| Offline batch model | `data/lanl_sample.jsonl`, `data/redteam_sample.csv` | Host-minute features, `m3_anomaly_b/artifacts/slim_anomaly_b_model.npz`, `slim_anomaly_b_final.jsonl` | `python -m m3_anomaly_b.run_pipeline` |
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
- **Dashboards:** import the `.ndjson` files of `dashboards/` and `kibana/` in Kibana
  (Stack Management -> Saved Objects -> Import).

Addresses: Kafka `localhost:9092`, Elasticsearch http://localhost:9200, Kibana http://localhost:5601,
Kafka UI http://localhost:8080 (`docker compose --profile tools up -d kafka-ui`).
