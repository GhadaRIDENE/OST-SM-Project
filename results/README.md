# Final run, 19 Nov 2026

All 5 days of CIC-IDS2017 went through the full pipeline: replay, Rihem's stage 1, Ghada's stage 1,
model A, model B (once and hourly), sinks and evaluation.

- Kafka received all 2,099,976 flows (Mon-Wed 1,190,343 and Thu-Fri 909,633). Stage 1 kept 1,189,409 Mon-Wed flows (934 dropped: protocol 0).
- B-once was trained on all 1,189,409 Mon-Wed flows (finished 19 Nov, 21:46). Hourly retraining saved 19 models.
- The evaluation scores 909,057 Thursday + Friday flows that all 3 models answered.

## Files

| File | What |
|---|---|
| `evaluation_final.txt` | scores, recall per attack type, detection delays, precision |
| `ghada_model_b_final.jsonl` | model B alerts for Luka: 54 alerts, one per attacker -> victim pair per minute, 178,229 attack flows |
| `ghada_model_b_final_validation.txt` | Luka's `tools/validate_file.py` output: `good: 54 \| bad: 0` |
| `model_a_final.jsonl` | model A alerts from `alerts.raw` of the same run: 2,044 alerts, 390,366 attack flows |
| `model_a_final_validation.txt` | Luka's `tools/validate_file.py` output: `good: 2044 \| bad: 0` |

Both alert files keep one alert per `alert_id`: after a restart, a stage sends some alerts again, and the
last copy written to `alerts.raw` (the complete one) is kept.

## How to read the results

- Model A learns each true label right after predicting (test-then-train). B-hourly learns them once an
  hour, and B-once only knows Mon-Wed. So A has an advantage on attack types that first appear on Thu-Fri:
  B-once catches 19.7% of the attack flows, B-hourly 74.6% and A 97.7%.
- **Latency is queue time, not model speed.** Thu-Fri was replayed at 500 flows/s, but model A works at about
  300 flows/s and stage 2 at about 370 flows/s, so the flows waited in Kafka. The median latencies (A about
  41 min, B about 13-14 min) measure that waiting. They should not be compared as model speed.
- 39 of the 54 model B alerts are from Mon-Wed, the days B-once was trained on (not real detections);
  15 are from Thu-Fri.

## Problems during the run (none changes the Thu-Fri scores)

- The PC slept once; after waking, Kafka 4.0 hit a known clock bug, and Kafka had to be restarted.
  Every part then continued from its saved position.
- Model A restarted 4 times from its saved model and position. Each time it processed again the flows
  it had read after its last save. Those flows have duplicate predictions, and the evaluation keeps one
  answer per flow.
- The Thu-Fri replay was stopped after 44,835 flows and resumed with a script that sent only the
  missing flows (no flow lost or sent twice). Those first 44,835 Thursday flows waited longer in the queue.
