# Anomaly A (Hajer): LANL host anomaly detection

Finds unusual behaviour of a computer in the LANL login logs (`auth.txt.gz`). It says "this host is unusual", not "this is an attack":
the alerts are evidence for the correlation stage, not a verdict. All commands are run from the project folder.

## Pipeline

| Step | Reads | Writes | Command |
|---|---|---|---|
| Replay | `data/sample/lanl_sample.jsonl.gz` (or `.jsonl`) | `lanl.raw` | `python -m collectors.replay_lanl_kafka --speed 100000` |
| Stage 1: rates and features | `lanl.raw` | `host.rates` (one record per host and 10 s window of dataset time, per source and destination role) | `python -m stream.stage1_rates` |
| Stage 2: score | `host.rates` | `host.anomaly-scores-a` (score 0..1 per window), `alerts.raw` (alerts) | `python -m stream.stage2_scores` |
| Sink | `host.anomaly-scores-a` | Elasticsearch `psiem-host-anomaly-scores` | `python -m stream.sink_elasticsearch host.anomaly-scores-a psiem-host-anomaly-scores` |
| Batch: model | `data/raw/auth.txt.gz` | `data/model_a_final.joblib` | `python -m batch.anomaly_a_series` then `python -m batch.anomaly_a_train` |

Start stage 1 and stage 2 in their own shells (stage 1 first or together). Do not stop stage 1 before it prints `stream idle`: it keeps
its history (which user and destination pairs it has seen, each host's own averages) in memory.

## The model
- Per host and 10 s window, 14 features: events, distinct destinations, new destinations, distinct users, new (user, destination) pairs,
  failed logins, time since the host was last active, how often it was seen, and how far each count is from the host's own average (`d_*`).
- Ensemble of 3 small autoencoders (scikit-learn, 8-3-8), trained on LANL days 6 to 8. Score = share of training windows with a smaller
  rebuild error (0.5 = typical, 0.99 = more unusual than 99% of the training windows). It is not the probability of an attack.
- Alert threshold 0.996243, chosen on validation days 8 to 11 (about 1,700 host-hours a day flagged). The test days 12 to 15 were never used for a choice.
- **Alert rule** (`stream/anomaly_a_alerting.py`): one alert per host and dataset day, when the host has unusual windows in at least 2 different
  hours of that day (env `ALERT_HOURS`). No alerts in the first day of a stream (warm-up: every host looks new); scores are still written.
- Environment variables that change stage 2: `ALERT_SCORE` (a value above 1 turns alerts off), `WARMUP_S`, `ALERT_HOURS`, `SCORER` (`ewma` = no model).

## Results (more in `batch/`)
- Unseen test days, all hosts: 25 of 30 red-team host-hours flagged, but 6,169 host-hours flagged in total. As alerts: 609 host-day alerts, 3 of 7 red-team
  host-days, 1 of 3 attacker hosts (C17693). Precision is about 0.5%.
- Real stream run on the 30%-of-hosts sample (days 11 to 13): 536 alerts on 503 hosts, 4 of 6 red-team host-days, all 3 active attacker hosts;
  the file is `results/hajer_anomaly_a_final.jsonl`. Check a file with `python -m batch.anomaly_a_check_alerts <file>` (needs dataset-time timestamps).
- Simpler models on the same data and rule: PCA 17 of 30 red-team host-hours, Isolation Forest 3 of 30, a rule on the change from the host's own average 0 of 30.

## Data
Download `auth.txt.gz` and `redteam.txt.gz` from https://csr.lanl.gov/data/cyber1/ into `data/raw/`. The sample for the live run (days 11 to 13, 30% of
the hosts plus the 4 red-team hosts) is made with:

    python -m tools.lanl_sample_subset data/raw/auth.txt.gz data/raw/redteam.txt.gz --start-time 950400 --end-time 1209600 --host-percent 30 --keep-hosts C17693,C22409,C19932,C18025 --gzip --out-dir data/sample

Kafka messages keep the LANL time as `orig_time` (seconds) and `orig_timestamp` (ISO, counted from 1970-01-01); `timestamp` is the time stage 2 wrote the message.

## Dashboard
`dashboards/hajer_anomaly_a.ndjson` (Kibana > Stack Management > Saved Objects > Import, or `python -m tools.make_anomaly_a_dashboard --import`):
hosts with the most unusual windows, unusual windows per hour, score of the three attacked hosts with the alert threshold, event rate of the busiest hosts.
It plots `orig_timestamp` and opens on LANL days 11 to 14.

## Other tools and tests
- `python -m tools.export_anomaly_a_alerts out.jsonl`: writes the alerts of `ALERTS_TOPIC` as a file (use a separate topic such as `alerts.test.a` for test runs).
- `python -m tools.lanl_sample_subset`: cuts a slice or a host subset of `auth.txt.gz`.
- `python -m unittest tests.test_anomaly_a_windows tests.test_anomaly_a_scorer tests.test_anomaly_a_alerting tests.test_anomaly_a_ewma` (40 tests).
- `batch/anomaly_a_models_sktime.py` is the first model comparison (Hampel, SubLOF, Poisson HMM, Isolation Forest; extra packages in its header), kept as a record.
