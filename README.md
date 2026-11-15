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
