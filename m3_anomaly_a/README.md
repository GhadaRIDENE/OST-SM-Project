# M3 (Hajer): Anomaly detection, model A

- Data prep `data_prep/sample_lanl.py`: cuts a time slice of LANL `auth.txt.gz` into `data/lanl_sample.jsonl` (+ `data/redteam_sample.csv`)
- Replay `data_prep/replay_to_kafka.py`: sends the sample into the `events.raw` topic as if live
- Stage 1 `stream/stage1_rates.py`: events per host per 10 s window, counted per source (`role: src`) and destination (`role: dst`) computer -> `rates.host` + ES `psiem-event-rates`

## Data
Download `auth.txt.gz` and `redteam.txt.gz`
from https://csr.lanl.gov/data/cyber1/ into `data/raw/`. A partial `auth.txt.gz` is fine.

Take the sample (t=140000..165000 contains the first 10 red-team events, about 5M events):

    cd m3_anomaly_a/data_prep
    python sample_lanl.py ../../data/raw/auth.txt.gz ../../data/raw/redteam.txt.gz --start-time 140000 --end-time 165000

LANL times are seconds from an arbitrary start, not epoch. `replay_to_kafka.py` shifts them to start now.

## Run
    docker compose -f infra/docker-compose.yml up -d
    pip install -r m3_anomaly_a/requirements.txt
    cd m3_anomaly_a/stream
    python stage1_rates.py                          # own shell
    cd ../data_prep && python replay_to_kafka.py --speed 60

