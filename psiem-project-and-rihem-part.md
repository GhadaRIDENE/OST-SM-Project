# PSIEM explained: the project and Rihem's part

Course: OST & SM, topic T9, Open-source personal SIEM (PSIEM)
Team GHRLS: Ghada Ridene, Rihem Ben Abdallah, Hajer Talbi, Luka Tskhadadze, Slim Mekki
Key dates: early submission **Nov 26, 2026 (12:00 CET)**, early defenses Nov 30 to Dec 4, late submission **Dec 6, 2026 (12:00 CET)**

---

## Part 1: The project in general

### 1.1 What PSIEM is

Companies watch their networks with a **SIEM** (Security Information and Event Management system): it collects security events from many machines, stores them in one place, analyses them and raises alerts. **PSIEM** is a small SIEM for personal devices. It:

1. **collects** events from laptops and from public attack datasets,
2. **checks every event as it arrives** (stream) and flags attacks or unusual activity,
3. **stores** everything in Elasticsearch,
4. **learns from the stored history** (batch) to build models and daily statistics,
5. **shows** it all on Kibana dashboards.

T9 says PSIEM must collect at least network connections, device changes (USB, installs, file changes) and malware detections.

### 1.2 The data

| Source | What it contains | Used for |
| --- | --- | --- |
| Our own laptops | System, network, device-change and antivirus events, collected with Elastic Beats | Real "personal device" data |
| CIC-IDS2017 | Network flows labeled normal or attack | Network classifiers (Rihem, Ghada) |
| LANL Cyber-Security Events | Enterprise logins, processes and flows, with known red-team attacks | Anomaly detection (Hajer, Slim) |

The two public datasets are **replayed** into the system as if they were live.

### 1.3 The architecture

```
 Laptops (Beats)    ─┐
 CIC-IDS2017 replay ─┼─▶  Kafka  ─▶  Stream processing (Python)  ─▶  Elasticsearch  ─▶  Kibana
 LANL replay        ─┘                         ▲                            │
                                               │      trained models        ▼
                                               └──────────────────  Batch processing (sktime, scikit-learn)
```

| Layer | Technology | Role |
| --- | --- | --- |
| Collection | Elastic Beats, replay scripts | Read events and send them on |
| Ingestion | **Kafka** | Message queue: events go into "topics" that stages read from |
| Stream processing | Python | Small programs ("stages"): read a topic, do one job, write to the next topic |
| Storage | **Elasticsearch** | Keeps every event, prediction and alert |
| Batch processing | **sktime**, scikit-learn | Trains models on stored history on a schedule |
| Visualization | **Kibana** | Dashboards |
| Deployment | Docker Compose, then **Kubernetes** | Runs every part in its own container |

**Stream** = handle each event within seconds of arrival. **Batch** = work on the whole stored history at once, on a schedule.

### 1.4 What the course requires

- 2 different datasets (we have 3), 1 streaming system (Kafka), 1 data store (Elasticsearch)
- **2 stream processing stages per member**
- 1 batch stage trained on stored data
- **1 dashboard per member with at least 2 graphs**
- For grades 4 and 5: algorithms from **research papers**, cited

T9 specifically: Batch 1 time-series anomaly detection, Batch 2 fine-grained classification, Batch 3 daily statistics, Pipeline 1 real-time **binary classification**, a table of device events and an event correlation map.

### 1.5 Who does what

| Member | Stream stage 1 | Stream stage 2 | Batch | Dashboard |
| --- | --- | --- | --- | --- |
| **Rihem** | Prepare network flow features | Classify flows normal / attack (model A) | Batch 2: fine-grained classifier (model A) | Normal vs. attack over time; model A accuracy over time |
| Ghada | Aggregate traffic per host in time windows | Classify flows normal / attack (model B) | Batch 2: fine-grained classifier (model B) | Alerts per host; model A vs. B |
| Hajer | Compute event rates per host | Detect anomalies in real time | Batch 1: time-series anomaly model | Event rates and anomaly scores |
| Slim | Clean and normalize host events | Detect anomalies in host activity | Batch 1: time-series anomaly model | Table of host events and anomalies |
| Luka | Collect logs (Beats to Kafka), enrich alerts | Link alerts into incidents | Batch 3: daily statistics | Correlation map and daily statistics |

---

## Part 2: Rihem's part

### 2.1 In one sentence

**You watch network traffic as it arrives and say, for every connection, "normal" or "attack".** You build model A; Ghada builds model B, and the two are compared. This is T9 **Pipeline 1**.

### 2.2 Your data: CIC-IDS2017

**A flow** is one network conversation (same source/destination IP and port, same protocol), summarized by the tool CICFlowMeter as **one row of numbers**: duration, packet counts, sizes, timing, TCP flags. The model never sees packet contents, only the "shape" of the conversation.

**The dataset**: a small company network recorded for 5 days (3 to 7 July 2017), one CSV per day, with attacks on certain days:

| Day | Attack classes |
| --- | --- |
| Monday | none (normal traffic only) |
| Tuesday | FTP-Patator, SSH-Patator (brute force) |
| Wednesday | DoS Hulk, GoldenEye, Slowloris, Slowhttptest, Heartbleed |
| Thursday | Web Brute Force, XSS, SQL Injection, Infiltration |
| Friday | Bot, PortScan, DDoS |

Use the whole week: a model trained on one day only learns that day's attack type. Replaying the days in order also makes new attack types appear over time, a natural **concept drift** test.

**Version**: use the **corrected version** (Engelen, Rimmer & Joosen, 2021, *Troubleshooting an Intrusion Detection Dataset: the CICIDS2017 Case Study*), which fixes labeling and flow errors in the original. It adds labels ending in **"- Attempted"** (attack tried, nothing harmful happened). Note in the report that results on it are not directly comparable to older papers using the original.

**Imbalance**: about 80% of flows are normal; some attacks have 100,000+ rows, others only a handful (Heartbleed, SQL Injection, Infiltration). So judge models by **F1, precision and recall per class**, not accuracy alone.

**Feature groups** (all numeric):

| Group | Examples |
| --- | --- |
| Identity (kept for alerts, not fed to the model as-is) | Flow ID, Src/Dst IP, Src/Dst Port, Protocol, Timestamp |
| Duration | Flow Duration |
| Volume | Total Fwd/Bwd Packets, Total Length of Fwd/Bwd Packets |
| Packet sizes | Fwd/Bwd Packet Length Max/Min/Mean/Std |
| Speed | Flow Bytes/s, Flow Packets/s |
| Timing | Flow/Fwd/Bwd IAT Mean/Std/Max/Min (gaps between packets) |
| TCP flags | SYN, FIN, RST, PSH, ACK, URG counts |
| Active / Idle | Active Mean/Max, Idle Mean/Max |
| Labels | Label, Attempted Category |

### 2.3 Your pipeline

```
 CIC-IDS2017 CSVs ─▶ [replay] ─▶ Kafka: network.raw
                                    │
                         Stage 1: prepare features
                                    │
                             Kafka: network.features
                                    │
                         Stage 2: classify (model A)
                          │                     │
          Kafka: network.predictions     Kafka: alerts.network ─▶ Luka
                          │
                    Elasticsearch ─▶ Kibana dashboard
                          │
              Batch 2: fine-grained classifier
```

### 2.4 The pieces

**Replay script.** Reads each day's CSV row by row (files are hundreds of MB, never load one whole), turns each row into JSON and sends it to `network.raw` at a controlled rate (e.g. 500 rows/s). Luka's Filebeat can replace it later.

**Stage 1: prepare features.** For each message from `network.raw`:
1. Clean column names (headers have stray spaces: " Flow Duration" → `flow_duration`).
2. Keep identity columns in the message for alerts, but out of the feature list.
3. Replace `NaN` / `Infinity` (common in Flow Bytes/s and Flow Packets/s).
4. Keep a fixed list of numeric features, always in the same order.
5. Make the label `is_attack` (0/1), and keep the original label text for Batch 2.
6. Send to `network.features`.

**Stage 2: classify (model A).** For each message from `network.features`: predict normal/attack with a probability, write the result to `network.predictions` (flow id, prediction, probability, true label, rolling accuracy, latency), and if it is an attack, write an alert to `alerts.network` for Luka.

**Elasticsearch.** Predictions go into an index (e.g. `psiem-network-predictions`) with a proper timestamp field so Kibana can plot them over time.

**Batch 2: fine-grained classifier.** On a schedule: load stored flows, train a multi-class model (e.g. Random Forest) that names the attack type, evaluate per class with a confusion matrix, save the model. Stage 2 can then add the attack type to alerts.

**Dashboard.** (1) Normal vs. attack traffic over time; (2) model A accuracy over time. Extras: attack types pie chart, latest alerts table.

### 2.5 Open decisions (decide as you go)

| Decision | Options | When to decide |
| --- | --- | --- |
| Model A: online or offline | **Online** (learns from each flow while streaming, test-then-train; e.g. River Hoeffding Tree or Adaptive Random Forest) or **offline** (trained once, stage 2 only predicts). Online contrasts better with Ghada's model B and fits the accuracy-over-time graph. | Before writing stage 2; check with Ghada |
| "- Attempted" labels | Count as normal, drop, or count as attack | When exploring the data |
| Feature list | Which 20 to 30 columns; whether to add derived ones from Dst Port / Protocol (e.g. `is_tcp`, `is_well_known_port`) | When exploring the data |
| Attack threshold | 0.5 by default; may need tuning because of imbalance | After the first end-to-end run |
| Batch 2 train/test split | Must be time-based (a random split cheats), but each attack type appears on one day only, so splitting across days leaves test classes unseen in training. Splitting within each day avoids that. | Before writing Batch 2 |
| Kafka message key | e.g. `src_ip`, so one host's flows share a partition (helps Ghada's per-host stage) | With Ghada, when agreeing message formats |
| Algorithm and paper | Which model and which paper to cite | Once stage 2 works |

### 2.6 Build order

1. Download all 5 days of corrected CIC-IDS2017; explore them in a notebook (columns, labels, bad values).
2. Start Kafka with Docker Compose.
3. Replay script; check messages arrive in `network.raw`.
4. Stage 1; check clean messages in `network.features`.
5. Stage 2; print rolling accuracy.
6. Add Elasticsearch + Kibana; send predictions there.
7. Dashboard.
8. Batch 2.
9. Collect numbers for the report (F1, latency, confusion matrix) and pick the paper.

### 2.7 What you deliver

- [ ] Replay script, stage 1, stage 2 (in the team GitHub repo)
- [ ] Predictions and alerts in Elasticsearch
- [ ] Batch 2 fine-grained classifier
- [ ] Kibana dashboard with 2+ graphs
- [ ] Algorithm choice + paper reference
- [ ] Results for the report, and your presentation slide

### 2.8 Words you will hear

| Word | Meaning |
| --- | --- |
| Flow | One network connection, summarized as a row of numbers |
| Feature | One input column the model uses |
| Binary / fine-grained classification | Two answers (normal/attack) / many answers (which attack) |
| Online learning | The model updates itself while data streams in |
| Test-then-train | Predict first, then learn from the true label |
| Concept drift | The data changes over time, so an old model gets worse |
| Kafka topic | A named queue of messages that stages read from and write to |
