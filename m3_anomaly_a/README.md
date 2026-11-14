# M3 (Hajer): Anomaly detection, model A

Follows the team rules in `infra/README.md` (topics in `infra/kafka/topics.txt`, message key = host,
consumer group `hajer-stage1`).

- Data prep `data_prep/sample_lanl.py`: cuts a time slice of LANL `auth.txt.gz` into `data/lanl_sample.jsonl` (+ `data/redteam_sample.csv`)
- Replay `data_prep/replay_to_kafka.py`: sends the sample into `lanl.raw` as if live
- Windowing logic `stream/windowing.py` (no Kafka; unit tests in `tests/`: `python -m unittest discover tests` from `m3_anomaly_a/`)
- Stage 1 `stream/stage1_rates.py`: `lanl.raw` -> `host.rates`: events per host per 10 s window of dataset time, counted per source (`role: src`) and destination (`role: dst`) computer. Field list in the file's docstring.

## Data
Download `auth.txt.gz` and `redteam.txt.gz`
from https://csr.lanl.gov/data/cyber1/ into `data/raw/`. A partial `auth.txt.gz` is fine.

Take the sample (t=140000..165000 contains the first 10 red-team events, about 5M events):

    cd m3_anomaly_a/data_prep
    python sample_lanl.py ../../data/raw/auth.txt.gz ../../data/raw/redteam.txt.gz --start-time 140000 --end-time 165000

LANL times are seconds from an arbitrary start. Messages keep them as `orig_time`
(seconds) and `orig_timestamp` (ISO, counted from 1970-01-01); `timestamp` is the replay time.

## Run
    docker compose up -d kafka kafka-init          # from the repo root; add elasticsearch/kibana only when needed
    pip install -r m3_anomaly_a/requirements.txt
    cd m3_anomaly_a/stream
    python stage1_rates.py                          # own shell
    cd ../data_prep && python replay_to_kafka.py --speed 60
