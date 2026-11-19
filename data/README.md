# data/

<<<<<<< HEAD
Put the corrected CIC-IDS2017 improved CSV files here, one per day:
`monday.csv`, `tuesday.csv`, `wednesday.csv`, `thursday.csv`, `friday.csv`
(Rihem's replay reads these names).
=======
Put the corrected CIC-IDS2017 CSV files here (one per day, Monday to Friday).
>>>>>>> origin/luka

Source: https://intrusion-detection.distrinet-research.be/CNS2022/

The CSVs are not committed to git (see `.gitignore`); only this README is.
<<<<<<< HEAD

## How the data reaches each part

Only Rihem's replay reads these files. Everyone else gets the flows from Kafka:

1. Rihem's replay (`collectors/replay_cicids_kafka.py`) sends each CSV row to `network.raw`.
2. Rihem's stage 1 (`stream/stage1_features_stream.py`) cleans them and keeps her 25 features:
   `network.features`.
3. Ghada's parts consume `network.features` from Kafka, never the CSVs:
   - stage 1 (host windows) and stage 2 (model B) read it live;
   - the sink stores it in Elasticsearch (`psiem-network-flows`), and Batch 2 and the hourly
     retraining train model B from there.
4. Rihem's Batch 2 (`batch/batch2_attack_types.py`) reads the attack flows from
   `psiem-network-flows` too, to learn the attack types.
=======
>>>>>>> origin/luka
