# PSIEM: `dev` branch, structure and rules

## Branches

```
your branch  --PR-->  dev  --PR-->  main
```

- `main` = the final version we submit. Updated only from `dev`, at the latest before Nov 26.
- `dev` = where everyone's work comes together. It starts from `team-setup` (Kafka, Elasticsearch, Kibana already set up). We stop using `team-setup` after that.
- Your own branch (`rihem`, `Ghada`, `hajer`, `luka`, `slim`) = where you work.

## Folders

```
README.md            the project, how to run it, where to download the data
requirements.txt     one file for everyone
docker-compose.yml   Kafka + Elasticsearch + Kibana
infra/               topics, team rules, check scripts
collectors/          getting data in (replays, Beats)
stream/              stream stages
batch/               batch jobs
common/              shared code (e.g. the alert format)
notebooks/
dashboards/          Kibana exports
tests/
```

## Rules

1. Never push directly to `dev` or `main`. Always a PR from your branch, approved by one teammate.
2. Before your PR, update your branch: `git fetch` then `git merge origin/dev`. Fix conflicts and check your part still runs.
3. Small PRs: one working piece per PR.
4. Put each file in the folder for what it does. Run code from the project folder: `python -m stream.<file>`.
5. File names say what the file does and must be unique (e.g. `stage1_features.py`, `stage2_incidents.py`). Notebooks start with your name.
6. Only one `requirements.txt` and one `docker-compose.yml` (the ones at the root). Don't create your own.
7. Never commit datasets, models, logs or `.venv`. Check `git status` before every commit.
8. Topic names, index names and message formats are in `infra/README.md` and `infra/kafka/topics.txt`. If you change something another person reads, tell them first.

## Before your first PR

- **Hajer:** move the files out of `m3_anomaly_a/` into these folders, remove `infra/docker-compose.yml`.
- **Luka:** use the topic names from `topics.txt` (`beats.raw`, `alerts.raw`, `alerts.incidents`), remove your own `docker-compose.yml`, and let's agree on the CIC-IDS2017 and LANL replays (they overlap with Rihem's and Hajer's).
- **Ghada:** add your libraries to the root `requirements.txt`.
- **Rihem:** move `src/` into `collectors/` and `stream/`.
- **Slim:** start your branch from `dev`.
