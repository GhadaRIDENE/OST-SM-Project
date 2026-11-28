# PSIEM Notes

## Setup
- Installed Docker Desktop, VS Code, Python, Git.
- Connected GitHub to the team repo.
- Gave Docker 6 GB of memory so Elasticsearch doesn't run out.

## Kafka
- Kafka is like a conveyor belt. Programs put messages on it and other programs take them off.
- Started Kafka with docker compose. Kafka UI lets me look at it in the browser (localhost:8080).
- At first I made 4 topics with my own names (raw-logs, alerts-raw, alerts-enriched, incidents). Later I renamed them to the team names from infra/kafka/topics.txt: beats.raw, alerts.raw, alerts.enriched, alerts.incidents.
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
- Lesson: always run python commands from the project root, using "python -m tools.name" (or "python -m common.name" for the shared helpers).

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
- Lesson: without administrator rights, Winlogbeat cannot read the Security log, and it sends nothing.

## Beats to Kafka
- Winlogbeat sends laptop events to Kafka (topic beats.raw), not to the screen.
- Checked the messages with my peek tool: they have my laptop name and dataset "live".
- Lesson: a Beat only carries data. It doesn't decide anything.

## Datasets
- CIC-IDS2017: network traffic. Each row is one connection with a label (BENIGN or an attack).
- LANL: logins between computers. The known attacks are in a separate file (redteam).
- The LANL auth file is 7 GB, so I made a smaller sample with all the attacks I could find.
- Lesson: datasets are private. Only sample and reuse them, and never push them to GitHub.

## Replay
- A script writes dataset rows into a log file slowly, as if they were happening now.
- Filebeat reads the log file and sends the rows to Kafka.
- Each replayed row keeps its true_label, but my models must never use it as an input.
- Lesson: restart Filebeat after a --reset replay, so it doesn't skip the new rows.

## Health check and raw sink
- Health check: one command that shows whether topics and indices exist and how many documents they hold.
- The sink reads beats.raw and saves every event to Elasticsearch (psiem-raw-logs).
- Kibana Discover shows the saved events. Searching true_label:RedTeam finds the LANL attacks.
- Lesson: Kafka is for moving data, Elasticsearch is for keeping and searching it.

## Alert filter (Stage 1, part 1)
- The filter drops alerts that are invalid, BENIGN, too low in score, or duplicates.
- Duplicates are remembered by alert_id, and only the newest 20000 ids are kept.
- The test checks each rule with assert.
- Lesson: a high minimum score misses real attacks, and a low one lets noise through.

## Stage 1 running end to end
- Stage 1 reads alerts.raw, filters, enriches, then writes to alerts.enriched (Kafka) and psiem-alerts (Elasticsearch).
- Enrichment makes a copy of the alert, so the original is never changed.
- Kafka remembers each group's position, so after a restart stage 1 continues where it stopped and doesn't process old alerts again.
- Lesson: a new group name starts from the beginning, so it would process everything again.

## Enrichment
- Adds the source and destination type (private, public), an attack family, base points (0 to 100), and a severity (low to critical).
- Points = score x 60, plus a family weight, plus 10 when an outside source attacks an inside destination.
- Lesson: the test proved the rule works by changing the source address and watching the points drop by 10.

## Incident builder (Stage 2, part 1)
- Groups alerts from the same host into one incident. A new incident starts after 5 quiet minutes (300 seconds).
- The builder is stateful: it remembers open incidents in memory. If it crashes, that memory is lost. Mention this as a limitation.
- Correlation turns many small alerts into one story, which is the main reason a SIEM exists.
- Lesson: grouping by label would split one multi-step attack into pieces.
- Idea for later: link hosts that share the same attacker IP.

## Severity and incidents (Stage 2, part 2)
- Severity is 0 to 100 from four parts: the worst alert, the number of alerts, how many detectors agree, and how many attack families appear.
- Stage 2 saves incidents to Kafka (alerts.incidents) and Elasticsearch (psiem-incidents). Saving the same incident again replaces it.
- Lesson: a short gap is good for testing, but in real use it can split one attack into pieces.

## Attack scenario test
- The scenario plays one attack on one laptop, with noise on the other team laptops.
- Result: one critical incident for the victim, and low incidents for the rest.
- The attacker address must be a public one, or the outsider rule never applies. Python treats 203.0.113.x as private.
- Lesson: changing the gap shows the trade-off. Small gaps break one attack into pieces, and huge gaps merge separate attacks.

## Teammate samples
- Hand-written samples don't show if our stages work with real data. We need what each detector really produces.
- The checker (validate_file) confirms the format, but not where the alerts came from.
- Lesson: ask for real output first, then convert it to the contract format.

## Batch 3: daily statistics
- A batch job counts one day's alerts in Elasticsearch: by label, source, family, severity, host, dataset, and hour.
- It also counts the incidents that started that day.
- Running the job twice gives the same result, because each row has a fixed id.
- Lesson: let Elasticsearch do the counting, so Python only gets the small answer.
- Check: the sum of the alert counts by label must equal the total alerts for the day.

## Adding a statistic
- Adding one line to the TERMS list creates a new statistic. Running the job again saves the new rows.
- Lesson: check the data with a plain search first if a new statistic doesn't appear.

## Cluster features
- Turned alerts into numbers: score, base points, hour (sine and cosine), public or private addresses, one column per attack family, and one column per detector.
- The hour uses sine and cosine so 23:00 and 00:00 are close together, like on a clock.
- One-hot encoding turns a category into 0/1 columns, so categories are compared without ranking them.
- Lesson: the table has 18 columns, and clustering needs over 1000 alerts to be meaningful.

## KMeans clustering
- KMeans places k centers, assigns each alert to the nearest one, moves each center to the middle of its alerts, and repeats.
- The silhouette score (from -1 to 1) measures how clean the groups are. We try k = 2 to 8 and keep the best.
- Each cluster gets a readable name from its most common attack family, detector, and average score.
- Lesson: with fake data, the silhouette is low and the clusters mostly separate attack families. Real alerts should show more useful patterns.

## Kibana statistics dashboard
- Built six charts from psiem-daily-stats and psiem-alerts: total alerts, alerts per day by severity, alerts by attack family, top hosts, incidents per day by severity, and alerts by hour of day.
- The dashboard is called PSIEM - Daily Statistics, with the time range stored (Last 7 days).
- The attack family chart is a pie, not a donut: this Kibana version didn't offer a donut option.
- The top hosts chart is vertical, not horizontal: the horizontal option wasn't in this version either.
- Lesson: an empty chart usually means the time range is too short, or a filter in the search bar hides everything. Check those first.
- Lesson: a field that doesn't exist in the index (like count in psiem-alerts) gives "No results found". Use Count of records instead.
- Lesson: the statistics job creates rows per severity level that exists, so the incident chart only shows critical while all incidents are critical.

## Correlation and patterns dashboard
- Built a second dashboard, PSIEM - Correlation and Patterns, with six charts: a heat map of hosts against attack families, a heat map of detectors against attack families, incidents over time, the top incidents table, alert clusters, and cluster content by label.
- The heat map shows where alerts meet: a dark cell means many alerts link that host or detector to that attack family.
- The victim laptop has the darkest cells, and two anomaly detectors light up the same anomaly row, so their evidence agrees.
- The "Top incidents" table is sorted by severity points, so the most serious incidents come first.
- Lesson: a time range of "Last 24 hours" moves with the date. Charts go empty the next day, so use "Last 7 days" for a dashboard that should stay readable.
- Lesson: when every panel says "No results found", check the time range and the search bar first, then check that the data is still in Elasticsearch with GET _cat/indices/psiem-*?v.
- Limit: the Graph app needs a licence, so the network graph was skipped. The heat map covers the same question.

## Backup and polish
- Exported both Kibana dashboards to dashboards/luka_correlation_statistics.ndjson, so they can be restored if the Elasticsearch volume is lost.
- Tested the backup by importing the file again. The dashboards came back.
- Took screenshots into docs/screenshots: both dashboards, Kafka UI, a critical incident, Discover, and the health check output.
- Wrote README.md in my own words, with the architecture, the start commands, the data contract, the rules and the known limits.
- Lesson: a Kibana dashboard lives inside Elasticsearch, so an export is the only backup that survives a rebuild.
- Lesson: git add . would have staged tools/ and data/. Adding files by name keeps the commit clean.

## Docker packaging
- An image is the recipe, and a container is the running result.
- The environment variables told the same code where Kafka and Elasticsearch are inside Docker: kafka:19092 and http://elasticsearch:9200. Inside a container, localhost means the container itself, not my laptop.
- docker compose logs is how I read a program that has no window.
- Four services run as containers: stage1, stage2, raw-sink and batch3. They share one block at the top of docker-compose.yml, so the settings are written once.
- Lesson: when I added the services in the middle of the Kafka block, Kafka lost its healthcheck. Docker then read the healthcheck as belonging to another service. New services go after the last existing service, never inside one.
- Lesson: the early "Connection refused" lines in the logs were from before Kafka was ready. They stopped once Kafka was healthy.
- Lesson: the Dockerfile must not copy tools/, because tools/ stays on my computer. Otherwise the build fails for anyone who clones from GitHub.

## Label decision (agreed with Rihem)
- Final run keeps label = "attack". Batch 2 only learns attack flows, so it names an attack type even for false alarms, which would raise their family weight from 5 to 10–30 and could push them from medium to high.
- If we switch later, attack types go only on alerts we're confident about; the rest keep "attack".

## Kubernetes, infrastructure
- Kubernetes is a manager for programs. I write a plan in files (the k8s folder), and it keeps the plan true: if a program stops or is deleted, it starts a new one.
- Docker Desktop runs a one-node Kubernetes on my laptop. Its command-line tool is kubectl.
- Kafka, Elasticsearch, Kibana and Kafka UI run as pods. Each file in k8s/ is one part of the plan: namespace, Kafka, Elasticsearch, Kibana and Kafka UI.
- Kafka is a Deployment with a Service for inside programs (kafka:19092) and a LoadBalancer for my laptop (localhost:9092). Elasticsearch is a StatefulSet with a 5 GB disk, so its data survives restarts.
- My Python code did not change. The same addresses work: localhost:9092, localhost:9200, localhost:5601 and localhost:8080.
- Lesson: after the move, the health check showed all topics and indices OK. The indices were empty, which is expected for a fresh start.
- Lesson: when I deleted the Kibana pod, Kubernetes started a new one within seconds, because the plan says "one Kibana, always". Docker Compose would have left the deleted container stopped.
- Lesson: copying the topic loop into PowerShell mangled the quotes, so the topic name became "--partitions". Creating each topic with its own command avoided the problem.
- Limit: Kafka keeps no data on a disk in this setup, so restarting its pod clears the topics. Elasticsearch keeps its data.
- Limit: this Kubernetes runs only on my laptop. Teammates cannot reach it, so the team's shared setup is still the Docker Compose file.

## Kubernetes, programs and the nightly CronJob
- My programs (stage 1, stage 2 and the raw sink) now run as Deployments in Kubernetes, and batch 3 runs as a CronJob at 00:10 Budapest time.
- The ConfigMap psiem-config is the notice board for the addresses: KAFKA_BOOTSTRAP is kafka:19092 and ES_URL is http://elasticsearch:9200. Every program reads them from there.
- imagePullPolicy: IfNotPresent tells Kubernetes to use the image I built on my laptop, not download it from the internet.
- Each program has replicas: 1. Stage 2 keeps open incidents in memory, so two copies would split the alerts and build wrong incidents.
- A CronJob is a program that starts at a set time, runs to the end, and keeps a history. The time now lives in the platform, not in my code.
- Lesson: when I applied a file that was empty or badly indented, Kubernetes refused it with an error that names the line. Fix the file, then apply again.
- Lesson: after a ConfigMap changes, the programs must be restarted (kubectl rollout restart) to read the new values.
- Lesson: kubectl logs deploy/NAME shows what a program printed. Reading the logs is the first step of any fault.
- Lesson: when a deleted pod is replaced, the new one starts from the same plan, so the Deployment is what matters, not the pod name.

## Start-up order (Kubernetes version)
1. Docker Desktop running, Kubernetes green.
2. Run `python k8s\k8s_up.py`. It applies the namespace, infrastructure and programs, waits until they are ready, creates the topics and the indices, and starts my programs.
3. Import the dashboards in Kibana (dashboards\luka_correlation_statistics.ndjson).
4. Beats and replays on my laptop.
- Manual alternative, if the script fails: kubectl apply -f k8s/ in order, create the four topics one command each, then `python -m common.create_indices`.

## Integration test results

Cold start: `python k8s\k8s_up.py` rebuilt the whole system from the files. It printed `Done.`

| # | Check | Result | What I fixed or found |
|---|-------|--------|------------------------|
| 1 | Infrastructure: all pods running | Pass: 7 pods `1/1 Running` | Earlier, the Kafka healthcheck was lost when I added services in the middle of the Kafka block. Fixed by restoring the team file and adding the services after kibana. |
| 2 | Live laptop logs (Winlogbeat) | Pass: 1,304 `dataset:live` documents, still growing | Winlogbeat must run as administrator to read the Security log. Without it, nothing was sent. |
| 3 | CIC-IDS2017 replay | Pass: 300 documents | Filebeat must read the replay file from the start. Deleting its registry was needed after a `--reset` replay. |
| 4 | LANL replay | Pass: 300 documents | None. |
| 5 | Stage 1 (duplicates removed) | Pass: 126 added out of 300 sent. Stage 1 dropped the other 174 (low score and duplicates). | Next time, record the count before sending alerts and again after. |
| 6 | Stage 2 (critical incident) | Pass: `laptop-luka`, critical, 96 points, 81 alerts, status closed | The 300-second gap works: the incident stayed open until the gap passed, then closed. |
| 7 | Batch 3 (CronJob run by hand) | Pass: `batch3-manual-2` completed 1/1 in 27 seconds | None. |
| 8 | Dashboards | Pass: both dashboards show data | The correlation map's darkest cell is `laptop-luka` on `dos`, as expected. |
| 9 | Recovery (restart, then new alerts keep flowing) | Pass: count rose from 101 to 144 after a fresh send. The first check ran before stage 1 finished reading old messages. | Open. Stage 1 may not be receiving or saving alerts after a restart. Next step: check `kubectl logs deploy/stage1` and the offsets of `alerts.raw`. |

**Lessons from today:**
- A pod that is `Running` is not the same as a program that works. Check the output of the program with `kubectl logs`, and check the data itself in Kibana.
- Measure before and after. A count that doesn't change tells you something is wrong, even if every pod is green.
- Kafka and Elasticsearch have different memories: Kafka lost its topics on restart, while Elasticsearch kept its data. Recreate the topics after each cold restart.
- A program needs administrator rights or the right config to see its data, even when it starts without errors.

## Device, malware and software-install collection
- Winlogbeat also reads the Windows Defender log (events 1116 and 1117: malware found and action taken).
- It also reads the USB device log (events 400 and 410: device connected and ready).
- Software installs (11707 and 7045) were already collected.
- A 7-Zip installer only produced event 11707 when it was the MSI version. The earlier .exe install logged nothing.
- I tested malware with the harmless EICAR test file, and the event reached psiem-raw-logs.
- The raw sink keeps the event number in event_code, so the searches use event_code. The channel is not a searchable field.
- Limit: these events are collected but do not yet become alerts.

## Rihem's alerts (model A), corrected
- Rihem's model A file (rihem_model_a_final.jsonl, 960 alerts) is unfiltered. It comes from her own replay on her laptop, not from the joint final run on Ghada's laptop. The official model A scores are in Ghada's evaluation (Table 1 of the report).
- Real attacks: 73. False alarms: 887. Botnet - Attempted (18 alerts) counts as normal, as in Ghada's evaluation. 73 + 887 = 960.
- No filter is applied on Rihem's side. Only stage 1's filter applies to her alerts.
- The attack types in rihem_batch2_labelled_final.jsonl show the format only. That Batch 2 model was trained on all 5 days, so they are not a score. Her real Batch 2 results are in notebook 05.
- Lesson: check the source and the rule before writing numbers in the report, so two sections never disagree.


## Model B, requirements and the team repository
- Ghada's model B alerts (54 alerts, grouped one per attacker -> victim pair per minute, with count) validated with bad: 0. 39 come from the days the model was trained on, and 15 from Thursday and Friday, which are the honest test.
- Her requirements file is the shared one: my list plus matplotlib, river 0.27, joblib and pytest. I adopted it.
- Her README is the root README of the team repository. I kept my own README in my folder for my submission.
- Lesson: a pinned version (river==0.27) can break an install on one machine and not another, so the pin belongs to the owner of the library.


## Slim's anomaly B file and the integration test
- Slim's file (anomaly B, real LANL data) had 3958 alerts, one per anomalous host per 60-second window. Validation passed with good: 3958 | bad: 0, and the IDs are unique.
- I stored it in data/samples and sent it through the pipeline with the file sender.
- Stage 1 kept all of 3958 alerts (from the counters in its logs). 
- Slim says detection quality is still being improved, so his scores are preliminary.

## Hajer's anomaly A alerts (final)
- Hajer's file has 536 alerts on 503 hosts, from a real run of her pipeline (replay, stage 1, stage 2, export) on a LANL sample covering days 11 to 13. It validated with bad: 0.
- Her alerts are one per host and day, sent when the host has unusual windows in at least 2 different hours of that day. count is the number of those hours, and score is the best score of the day so far.
- Day 11 has no alerts: it's a warm-up, because every host looks new on the first day.
- Her timestamps are the send times (21 Nov), not the data times. For the report, I use her file as it is.
- Quality: the detector finds unusual activity, not confirmed attacks. On the sample, 4 of 6 red-team host-days have an alert, and all 3 attacker hosts that were active appear. Only about 0.75% of the alerts are on red-team activity, so the alerts work best as supporting evidence next to other sources.
- Lesson: a sample that keeps all attack hosts but only part of the others changes the rates. Check that before comparing with a full dataset.
- Lesson: the anomaly detector needs a warm-up day, so the first day gives no alerts.

## Team repository: conflict fix and pull request
- Conflict markers were left on dev in README.md, data/README.md, docker-compose.yml, requirements.txt and .gitignore, so the image build failed for Slim.
- I fixed them on my branch, keeping the team's version of shared files and my program block in docker-compose.yml.
- Verified from a clean clone of dev: docker compose config runs, pip install succeeds, the image builds, and 44 tests pass.
- Pull request into dev: #14 Merged.

## Laptop rules: alerts from laptop events
- A new stage, stream/laptop_rules.py, reads laptop events from beats.raw and sends alerts to alerts.raw.
- Rules: 5 or more failed logins (4625) for one host within 60 seconds make a BruteForce alert; each new service (7045) makes a NewService alert; each Defender detection (1116 or 1117) makes a Malware alert.
- The source name laptop_rules was added to SOURCE_STAGES in common/schema.py (shared file).
- Test: 7 fake laptop events produced 3 alerts (BruteForce, NewService, Malware), all kept by stage 1 and stored in psiem-alerts.
- Lessons: a new source name must be added to the schema in the running image, so the image must be rebuilt, not only the code. Check stage 1's invalid counter when alerts are missing.
- Limit: the Malware alert gets the default family weight unless Step 1 is done.