# PSIEM Notes

## Setup
- Installed Docker Desktop, VS Code, Python, Git.
- Connected GitHub to the team repo.
- Gave Docker 6 GB of memory so Elasticsearch doesn't run out.

## Kafka
- Kafka is like a conveyor belt. Programs put messages on it and other programs take them off.
- Started Kafka with docker compose. Kafka UI lets me look at it in the browser (localhost:8085).
- Made 4 topics: raw-logs, alerts-raw, alerts-enriched, incidents.
- Sent "hello kafka" by hand and read it back. It worked.
- Lesson: Kafka messages can't be deleted one by one. Deleting the whole topic clears them.

## Elasticsearch and Kibana
- Elasticsearch stores my data. Kibana is the website where I look at it (localhost:5601).
- Saved two documents, searched for a word, and calculated an average. The average was 0.7.
- Dev Tools in Kibana is where I type these commands.
- Lesson: "docker compose stop" pauses everything. "docker compose down" removes containers, so only use it when needed.

## Python helpers
- Made a virtual environment (.venv) so this project's libraries stay separate.
- Wrote small helper files in common/ that talk to Kafka and Elasticsearch, so later programs can reuse them.
- Ran two test programs. Both worked.
- Lesson: always run python commands from the project root, using "python -m tools.name".

## Alert format and fake alerts
- Wrote the rules for what a valid alert looks like (schema.py).
- Made a fake alert generator so I can build without waiting for my teammates.
- Sent the alert format to my team.
- Lesson: fake alerts are for testing only. Keep the "fake alert for testing" note in them.

## Index mappings
- Created the 5 Elasticsearch indices with the right field types.
- keyword = exact value (host, label). text = searchable words. date = a time.
- Lesson: if field types are wrong, charts won't group properly, so set them once at the start.

## Beats on my laptop
- Installed Winlogbeat. It reads my laptop's Windows logs.
- Printed events on screen. Locked and unlocked my screen to make a failed login (event 4625).
- Important event numbers: 4624 = good login, 4625 = failed login, 4672 = special rights, 4688 = new program, 7045 = new service.
- Lesson: logs contain my name and laptop name, so never push them to GitHub.

## How to start Winlogbeat 
1. Open PowerShell as administrator.
2. cd C:/winlogbeat
3. .\winlogbeat.exe -e -c winlogbeat.yml
Stop it with Ctrl+C.