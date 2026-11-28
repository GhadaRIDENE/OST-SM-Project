# PSIEM shared infrastructure: how to use it

One Kafka, one Elasticsearch and one Kibana for the whole team, all started by `docker-compose.yml` at the root of the repo. Everyone's stages connect to the same services, so every part can read the others' output. For the demo, the whole stack runs on one laptop.

## Who does what

Every member owns **2 stream stages** (each writing its own Kafka topic) and **1 data job**. Each dataset is shared by a pair: one person brings the data in, the other stores it in Elasticsearch, where the batch jobs train on it.

| Member | Stage 1 → topic | Stage 2 → topic | Data job |
|---|---|---|---|
| Rihem | `network.features` | `network.predictions-a` | CIC-IDS2017 replay → `network.raw` |
| Ghada | `network.host-windows` | `network.predictions-b` | CIC-IDS2017 sink: `network.features` → `psiem-network-flows` |
| Hajer | `host.rates` | `host.anomaly-scores-a` | LANL replay → `lanl.raw` |
| Slim | `host.events` | `host.anomaly-scores-b` | LANL sink: `lanl.raw` → `psiem-lanl-events` |
| Luka | `alerts.enriched` | `alerts.incidents` | Laptop collection (Beats → `beats.raw`) and its sink → `psiem-laptop-events` |

A **sink** is a small script that reads a topic and writes every message to an Elasticsearch index, so the history is stored for the batch jobs (Batch 1 trains on `psiem-lanl-events`, Batch 2 on `psiem-network-flows`).

## Start and stop

**Start only what you need.** Most of the time you don't need everything, and the less runs, the faster your laptop stays:

| Working on | Command | Memory |
|---|---|---|
| Kafka stages only (replay, stage 1, stage 2) | `docker compose up -d kafka kafka-init` | ~0.4 GB |
| Elasticsearch, Kibana, dashboards, batch jobs, the demo | `docker compose up -d` | ~2 GB |
| Looking inside Kafka in the browser (add to either line above) | `docker compose --profile tools up -d kafka-ui` | +0.3 GB |
| Model A in containers (stage 1, stage 2, predictions sink; the replay stays on the laptop) | `docker compose --profile model-a up -d` | + 3 small Python programs (stage 2 measured at 0.13 GB) |

```
docker compose ps                                              # running services; kafka-init and es-init show "exited (0)", which is normal
docker compose --profile tools --profile model-a stop          # stop everything, nothing is lost
docker compose --profile tools --profile model-a down -v       # reset: deletes ALL Kafka messages and ALL Elasticsearch data
```

The first `docker compose up -d` downloads about 2 GB of images. With everything running, the stack was measured at about 2.3 GB, and every service has a hard memory limit. On Windows, give Docker (WSL) **4 GB**: put this in `C:\Users\<you>\.wslconfig`, then run `wsl --shutdown` and restart Docker Desktop:

```
[wsl2]
memory=4GB

[experimental]
autoMemoryReclaim=gradual
```

`autoMemoryReclaim` gives unused memory back to Windows instead of keeping it.

| Service | Address from your computer | Address from another container |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:19092` |
| Kafka UI (browse topics and messages) | http://localhost:8080 | |
| Elasticsearch | http://localhost:9200 | `http://elasticsearch:9200` |
| Kibana | http://localhost:5601 | |

In code, read the addresses from the environment, with these defaults:
`KAFKA_BOOTSTRAP` (default `localhost:9092`) and `ES_URL` (default `http://localhost:9200`).

## Python libraries

- Kafka: `kafka-python>=2.2` or `confluent-kafka>=2.5`. Kafka 4.0 no longer accepts very old clients. `kafka-python-ng` users can switch to `kafka-python` without code changes (same `import kafka`).
- Elasticsearch: `elasticsearch>=8.19,<9`.

## Kafka topics

- **All topics are listed in [`kafka/topics.txt`](kafka/topics.txt),** with their owner and who reads each one.
- **One owner per topic:** only the owner writes to it and decides its format. The one exception is `alerts.raw`, the shared alert inbox (see Alerts below). Automatic topic creation is off: a script that writes to an unlisted topic (or a typo) fails instead of silently creating a new topic.
- **To add a topic:** add one line to `topics.txt`, then run `docker compose up -d` again. Existing topics are not touched.
- **Naming:** `<area>.<what>`, lowercase, words joined by `-` (e.g. `network.host-windows`), never `_`.
- **Key:** every message has a key, namely the host it is about (`src_ip` for network flows, `host` for host events and alerts). Kafka sends the same key to the same partition, so each host's messages stay in order.
- **Consumer groups:** `<member>-<stage>`, e.g. `rihem-stage1`, `luka-stage2`. Two stages must never share a group name, or they would split the messages between them instead of each reading all of them.
- Check everything is in place: `python infra/check_kafka.py` (needs `pip install kafka-python`). It connects to Kafka, checks every topic in `topics.txt` exists with the right partitions, and sends and reads back one test message.

## Messages

- JSON, UTF-8, one object per message.
- `timestamp`: when the event is processed, in ISO 8601 UTC, e.g. `2026-11-03T10:15:30Z`. This is the time Kibana plots, so live charts move.
- `orig_timestamp`: the original time from the dataset (CIC-IDS2017: 2017, LANL: its own clock), also ISO 8601.
- `dataset`: `cicids2017`, `lanl` or `live` (laptops).
- `host`, or `src_ip` / `dst_ip` for network flows.
- True labels travel with the data (for scoring), but a model must never use them as input.

## Alerts

Every detector (model A, model B, anomaly A, anomaly B) writes its alerts to **one topic, `alerts.raw`**, in the alert format of Luka's `common/schema.py`: `alert_id`, `timestamp`, `source_stage` (`model_a`, `model_b`, `anomaly_a`, `anomaly_b`), `dataset`, `host`, `label`, `score` (0 to 1). Luka's stages read them from there and link them into incidents.

## Elasticsearch

- Index names start with **`psiem-`**. The main ones (add yours here):

  | Index | Written by | Used by |
  |---|---|---|
  | `psiem-network-flows` | Ghada (sink) | Batch 2 of Rihem and Ghada |
  | `psiem-network-predictions` | stage 2 of Rihem and Ghada (`model`: `A` / `B`) | dashboards of Rihem and Ghada |
  | `psiem-network-host-windows` | Ghada (sink of `network.host-windows`) | dashboard of Ghada |
  | `psiem-lanl-events` | Slim (sink) | Batch 1 of Hajer and Slim |
  | `psiem-host-anomaly-scores` | stage 2 of Hajer and Slim (`model`: `A` / `B`) | dashboards of Hajer and Slim |
  | `psiem-laptop-events` | Luka (sink) | Slim's device events table |
  | `psiem-alerts`, `psiem-incidents`, `psiem-daily-stats` | Luka | correlation map, Batch 3 |

- Two models that are compared (model A and B, anomaly A and B) each write to their own Kafka topic, but to the **same** index, with a `model` field. One Kibana chart can then compare them directly.
- Every `psiem-*` index gets the defaults of [`elasticsearch/templates/psiem-base.json`](elasticsearch/templates/psiem-base.json): `timestamp` and `orig_timestamp` are dates, text values are exact keywords (so Kibana can group by them), `src_ip` / `dst_ip` are IP addresses (so you can search by subnet, e.g. `192.168.10.0/24`), and there are no replica copies (with one server, replicas would keep every index "yellow").
- **Need other field types for your index?** Add your own template file in `elasticsearch/templates/` (with `"priority"` above 10), then run `docker compose up -d`. Templates apply only to indices created **after** them, so add yours before your first document.
