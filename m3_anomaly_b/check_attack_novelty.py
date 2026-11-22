import csv
import json
"""Check whether known RedTeam events contact new destinations."""

# loading the 10 known attack records
with open("data/redteam_sample.csv", newline="") as f:
    attacks=[(int(t), user, src, dst) for t, user, src, dst in csv.reader(f)]

attack_set=set(attacks)
first_attack=min(a[0] for a in attacks)
last_attack=max(a[0] for a in attacks)

# remembering every source -› destination pair already observed
seen_pairs=set()
matches={}

normal_events=0
normal_new_destinations=0

with open("data/lanl_sample.jsonl", encoding="utf-8") as f:
    for line in f:
        event=json.loads(line)
        t=int(event["timestamp"])

        # LANL events are ordered by time
        if t>last_attack:
            break

        pair=(event["host"], event["dst_host"])
        is_new=pair not in seen_pairs

        signature=(t, event["user"], event["host"], event["dst_host"])

        if t<first_attack:
            normal_events+=1
            normal_new_destinations+=int(is_new)

        if signature in attack_set:
            matches.setdefault(signature, []).append(is_new)

        # only now remember this connection
        seen_pairs.add(pair)

print("KNOWN ATTACKS:")
for attack in attacks:
    observations = matches.get(attack, [])
    print(
        f"{attack[0]} | {attack[2]} -> {attack[3]} "
        f"| matched events: {len(observations)} "
        f"| new destination: {any(observations)}"
        if observations else
        f"{attack[0]} | no exact match found"
    )

print("\nPRE-ATTACK POPULATION:")
print("Authentication events:", normal_events)

if normal_events:
    print(
        "First-time destination rate:",
        f"{normal_new_destinations/normal_events:.2%}"
    )
