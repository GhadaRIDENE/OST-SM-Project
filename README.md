# Host windows and sink

Part of the team's personal SIEM (PSIEM), on the network dataset CIC-IDS2017.
My part summarises **how each computer behaves over time**, so that Model B can
detect attacks made of many small connections (scans, DoS) that look normal one by one.

## Stage 1: host windows

| | |
|---|---|
| **Reads** | `network.features`: one cleaned flow per message (Rihem's stage 1) |
| **Writes** | `network.host-windows`: one summary per computer per 30 s |
| **Counts** | flows, mean duration, SYN and RST flags, packets, bytes, distinct peer IPs and ports |

Windows use the dataset time of each flow (`orig_timestamp`). A window is sent once,
only when all its flows have arrived, even if Kafka partitions are read at different speeds.

Example (real data): `192.168.10.15`, 12:23:30-12:24:00, 955 flows to 129 computers, 672 SYN.

## Sink

| | |
|---|---|
| **Reads** | `network.features` |
| **Writes** | Elasticsearch `psiem-network-flows` |

Each flow is stored once, even if the sink reads it twice.

## Files

| File | Content |
|---|---|
| `stream/stage1_aggregate.py` | stage 1 (Kafka in, Kafka out) |
| `common/windows.py` | the counting per computer and window |
| `stream/sink_elasticsearch.py` | sink (Kafka in, Elasticsearch out) |
| `common/kafka_io.py` | Kafka and Elasticsearch connection |
| `tests/test_stage1.py`, `tests/test_sink.py` | tests |
| `notebooks/host_windows_analysis.ipynb` | analysis of the data: why 30 s windows, normal vs attack windows |

## Install

```powershell
py -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

## Run

1. Start Kafka with the team setup (branch `team-setup`): `docker compose up -d kafka kafka-init`
2. Start Rihem's replay and stage 1, which fill `network.features`.
3. Start stage 1:

```powershell
.\.venv\Scripts\python.exe -m stream.stage1_aggregate
```

4. Start the sink (needs `docker compose up -d`):

```powershell
.\.venv\Scripts\python.exe -m stream.sink_elasticsearch
```

Stop with Ctrl+C. The Kafka UI (http://localhost:8080) shows the messages in each topic.

## Tests

```powershell
.\.venv\Scripts\python.exe -m pytest
```

## Results

- Tested live on 30,000 real flows: all 29,968 flows from Rihem's stage 1 counted, none dropped.
- Sink tested live: 29,968 flows stored, no duplicates.
- Attack windows differ clearly from normal ones (median 31 flows vs 6, 60 SYN vs 2):
  see the notebook.
