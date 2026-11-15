# T9 PSIEM: Personal SIEM

A small SIEM for personal devices. Two public security datasets are replayed into the
system as if they were live. Events flow through Kafka, stream stages process them in
Python, results are stored in Elasticsearch and shown in Kibana. Batch jobs (sktime,
scikit-learn) train models on the stored history.

## Architecture

Data sources -> Kafka -> stream processing (Python) -> Elasticsearch -> Kibana,
plus batch processing on the data stored in Elasticsearch.

## Quick start

    docker compose up -d                # Kafka + Elasticsearch + Kibana
    pip install -r requirements.txt
    python infra/check_kafka.py         # checks Kafka and the topics

Start only what you need, see infra/README.md. Run code from the project folder:
`python -m stream.<file>`.

## Who does what

Topics, indexes and message formats per member are in infra/README.md and
infra/kafka/topics.txt.

## Data

Datasets are not in git. Put them in `data/` (ignored by git).

- LANL: https://csr.lanl.gov/data/cyber1/ (auth.txt.gz and redteam.txt.gz)
- CIC-IDS2017: [TODO add the download link](https://intrusion-detection.distrinet-research.be/CNS2022/
)
- Laptop logs: TODO describe

## Working together

Branches, pull requests and folder rules: DEV_BRANCH_RULES.md

## Model B and the network sink (Ghada)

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
