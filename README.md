# T9 PSIEM: Personal SIEM (team GHRLS)

A small SIEM for personal devices. Two public security datasets are replayed into the
system as if they were live. Events flow through Kafka, stream stages process them in
Python, results are stored in Elasticsearch and shown in Kibana. Batch jobs (sktime,
scikit-learn) train models on the stored history.

PSIEM collects logs, detects attacks with four models, groups the alerts into incidents, and shows the results in dashboards. It runs on one laptop, on Kubernetes, and can be rebuilt from the files in this repository with one command.

## Contents

1. Architecture
2. Team
3. Quick start
4. Data
5. Working together
6. Components: Rihem (model A), Ghada (model B), Hajer (anomaly A), Slim (anomaly B), Luka (filter, incidents, batch 3)
7. Run on Kubernetes
8. Test results, limits and what we learned

## Architecture

Data sources -> Kafka -> stream processing (Python) -> Elasticsearch -> Kibana,
plus batch processing on the data stored in Elasticsearch.

1. **Collect:** laptop logs (Winlogbeat) and two replayed datasets (CIC-IDS2017 network traffic and LANL logins) go into Kafka.
2. **Detect:** four detectors (model A, model B, anomaly A, anomaly B) send alerts to one topic, `alerts.raw`.
3. **Filter and enrich (Luka):** stage 1 drops invalid, benign, low-score and duplicate alerts, then adds an attack family, base points and a severity.
4. **Correlate (Luka):** stage 2 groups alerts from the same host into incidents, and gives each one a severity from 0 to 100.
5. **Store and show:** every event and alert is saved in Elasticsearch, and Kibana shows the dashboards.
6. **Batch:** a nightly job at 00:10 computes daily statistics and clusters the attack patterns with KMeans.

## Team

- Luka: stage 1 (filter and enrichment), stage 2 (incidents and severity), batch 3 (statistics, clustering), laptop collection, Kubernetes deployment and this README.
- Rihem: model A and Batch 2 (labelled attack types), CIC-IDS2017 replay.
- Ghada: model B.
- Hajer: LANL replay, anomaly A.
- Slim: anomaly B.

Topics, indexes and message formats per member are in infra/README.md and
infra/kafka/topics.txt.

## Quick start

    docker compose up -d                # Kafka + Elasticsearch + Kibana
    pip install -r requirements.txt
    python infra/check_kafka.py         # checks Kafka and the topics

Start only what you need, see infra/README.md. Run code from the project folder:
`python -m stream.<file>`.

## Data

Datasets are not in git. Put them in `data/` (ignored by git).

- LANL: https://csr.lanl.gov/data/cyber1/ (auth.txt.gz and redteam.txt.gz)
- CIC-IDS2017: [TODO add the download link](https://intrusion-detection.distrinet-research.be/CNS2022/
)
- Laptop logs: TODO describe

## Working together

Branches, pull requests and folder rules: DEV_BRANCH_RULES.md

## Components

### Rihem: replay, model A and Batch 2

On CIC-IDS2017. The replay sends the flows to Kafka as if they were live, stage 1 prepares
25 features per flow, and model A says for every flow if it is an attack, learning while the
stream runs. Batch 2 names the attack type from the stored flows.

| Part | Reads | Writes | Run |
|---|---|---|---|
| Replay | `data/*.csv` | `network.raw` | `python -m collectors.replay_cicids_kafka` (test: `--days tuesday --limit 5000`; speed: `--rate 500`, 0 = as fast as possible) |
| Stage 1: features | `network.raw` | `network.features` (25 features, label, `flow_key`) | `python -m stream.stage1_features_stream` |
| Stage 2: model A | `network.features` | `network.predictions-a` (one per flow), `alerts.raw` (one per attacker -> victim pair per minute) | `python -m stream.stage2_model_a_stream` (final run: `--fresh`) |
| Batch 2: attack type | `psiem-network-flows` (attack flows only) | `models/batch2_attack_types.joblib` | `python -m batch.batch2_attack_types --mode evaluate` / `train` |
| Dashboard "Model A" | `psiem-network-predictions` | | Kibana -> Stack Management -> Saved Objects -> Import `dashboards/rihem_model_a.ndjson` |

- Replay: one day at a time, flows in time order, key = `src_ip`. It checks that Kafka received
  every flow and prints a warning if not ("do not use this run").
- Stage 1: the rules of `notebooks/rihem_01` to `rihem_03` and `config/features.json`. Drops
  protocol 0 flows; `is_attack` = 0 for `BENIGN` and "- Attempted". `timestamp` = when the flow
  entered Kafka (live time), `orig_timestamp` = its time in the dataset.
- Stage 2: model A = Adaptive Random Forest (River, Gomes et al. 2017), "test-then-train": each
  flow is predicted first, then learned with its true label. The model and the Kafka position are
  saved together, so a restart continues where it stopped. `--fresh` starts an empty model and
  reads `network.features` from the start. Alerts follow Luka's `common/schema.py`, with
  `label` = `"attack"`.
- Batch 2: Extra Trees (Geurts et al. 2006), balanced, on the attack flows only, with the 25
  features; the model comparison is in `notebooks/rihem_05_batch2_attack_types.ipynb`
  (`--model forest` / `boosting` for the other two). `--source csv` reads the CSVs instead of
  Elasticsearch.
- Results, model A: final joint run, scored by Ghada's `batch/evaluate.py` on the 909,057
  Thursday + Friday flows: accuracy 0.984, 97.7% of attack flows caught, 1.30% false alarms,
  F1 0.977. Weakest types (share of their flows caught): Botnet 44%, Infiltration 8%,
  SQL Injection 0%.
- Results, Batch 2 (`notebooks/rihem_05_batch2_attack_types.ipynb`, last 30% of each day and
  type, mean of 5 seeds): accuracy 0.977, macro F1 0.883 (0.859 to 0.920); weakest on
  SQL Injection and Infiltration.
- Tests: `python -m pytest tests/test_model_a_stream.py tests/test_batch2_attack_types.py` (replay order,
  stage 1 rules, model A predicts before learning, alert grouping, Batch 2; no Kafka needed).
- Memory: on an 8 GB laptop, Kafka lost flows when Elasticsearch and Kibana ran during a replay.
  During the replays, close Kibana and Kafka UI.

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

On LANL. Anomaly B detects unusual authentication activity by counting previously unseen destination hosts in 60-second host windows. The model uses the sktime NaiveForecaster (mean strategy) and historical calibration errors to assign anomaly scores.

| Part | Reads | Writes | Run |
|---|---|---|---|
| Replay | `data/lanl_sample.jsonl` | `lanl.raw` | `python -m collectors.replay_lanl_jsonl_kafka --input data/lanl_sample.jsonl --topic lanl.raw` |
| Stage 1: host normalization | `lanl.raw` | `host.events` | `python -m stream.stage_host_normalization` |
| Stage 2: anomaly B | `host.events` | `alerts.raw` | `python -m stream.stage2_anomaly_b` |
| Batch pipeline | `data/lanl_sample.jsonl`, `data/redteam_sample.csv` | Host-minute features, trained model, JSONL alerts | `python -m m3_anomaly_b.run_pipeline` |
| Tests | Python modules | Test results | `python -m pytest -q tests/test_host_normalization.py tests/test_stage2_anomaly_b.py` |
| Dashboard "Anomaly B" | Elasticsearch `slim-anomaly-b-alerts` | Kibana dashboard | Kibana -> Stack Management -> Saved Objects -> Import `dashboards/slim_anomaly_b.ndjson` |

#### How to run

Run all commands from the project root. Install dependencies first:

```bash
pip install -r requirements.txt
```

For offline training and evaluation:

```bash
python -m m3_anomaly_b.run_pipeline
```

The batch pipeline prepares host-minute windows, calculates first-seen destination counts, trains the sktime baseline and exports anomaly alerts. The trained parameters are stored in `m3_anomaly_b/artifacts/slim_anomaly_b_model.npz`.

Validate the exported alerts:

```bash
python -m tools.validate_file slim_anomaly_b_final.jsonl
```

For streaming, start the Kafka infrastructure and ensure the topics `lanl.raw`, `host.events`, and `alerts.raw` exist.

Open three separate terminals and run:

Terminal 1 - Stage 1:

```bash
python -m stream.stage_host_normalization
```

Terminal 2 - Stage 2:

```bash
python -m stream.stage2_anomaly_b
```

Terminal 3 - LANL replay:

```bash
python -m collectors.replay_lanl_jsonl_kafka --input data/lanl_sample.jsonl --topic lanl.raw
```

Start the consumers before starting the replay. Stage 2 requires the saved model artifact. The detector uses the original LANL event time for host-minute windows and keeps first-seen host-destination pairs in memory.

#### Results and limitations

- 15,730,020 LANL authentication events processed offline.
- 3,958 schema-valid anomaly alerts.
- 53 of 290 known RedTeam records detected.
- 23 of 198 RedTeam host-minute windows detected (11.62% recall).
- 2 of 3 RedTeam source hosts detected.
- 49 repository tests passed on the tested development version.
- An isolated Kafka end-to-end smoke test successfully produced a valid anomaly alert.
- The model uses a simple mean forecasting baseline, and the streaming detector depends on in-memory novelty state and chronological events.

The Kibana dashboard was created using an offline import of the validated alerts into Elasticsearch. Importing the dashboard definition alone does not import the alert data.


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

## Run on Kubernetes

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

### Kubernetes files (folder `k8s/`)

- `00-namespace.yaml`: the room called `psiem`
- `10-kafka.yaml`: Kafka, with a Service for the cluster and a LoadBalancer for the laptop
- `20-elasticsearch.yaml`: Elasticsearch, with a 5 GB disk so its data survives restarts
- `30-kibana.yaml` and `40-kafka-ui.yaml`: the web pages
- `50-config.yaml`: the ConfigMap with the addresses, read by every program
- `51-stream.yaml`: stage 1, stage 2 and the raw sink, one copy each
- `60-batch3-cronjob.yaml`: the nightly batch job
- `k8s_up.py`: starts everything in two phases (infrastructure first, programs second)

## Test results, limits and what we learned

### Test results

The full integration test (day 31) is in NOTES.md, with the result of each check. Checks 1 to 4 and 6 to 8 pass. Check 5 (duplicate removal) was not measured before and after. Check 9 (recovery after a restart) fails: the count of alerts did not grow after the restart, and this is still under investigation.

### Known limits

- Kafka keeps no data on a disk in this setup, so restarting its pod clears the topics. Recreate them after a restart.
- One node and no passwords: this is a school project, not a secure product.
- Stage 2 keeps open incidents in memory, so it runs as exactly one copy. A restart loses the incidents still open.
- The datasets are replayed, not real live traffic.
- The LoadBalancer addresses work on Docker Desktop. On other clusters, use `kubectl port-forward`.
- Only the laptop's Kubernetes is used. Teammates cannot reach it, so the team's shared setup is the Docker Compose file.
- Model B and the anomaly detectors are trained on the replayed data, so their results show the pipeline working, not their real accuracy.

### What I learned

(Write three to five sentences in your own words: the difference between stream and batch processing, why Kafka sits in the middle of the system, and what Kubernetes adds compared with Docker Compose.)
