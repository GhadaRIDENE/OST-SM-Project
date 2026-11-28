from collections import defaultdict
from pathlib import Path
import json
import pandas as pd

"""Add first-time destination counts to LANL host windows."""

RAW=Path("data/lanl_sample.jsonl")
WINDOWS=Path("data/processed/lanl_host_windows.csv")
OUTPUT=Path("data/processed/lanl_host_windows_novelty.csv")

seen_pairs=set()
novelty_counts=defaultdict(int)

# reading events in chronological order
with RAW.open(encoding="utf-8") as f:
    for line in f:
        event=json.loads(line)

        host=event["host"]
        destination=event["dst_host"]
        timestamp=int(event["timestamp"])

        window_start=(timestamp//60)*60
        pair=(host, destination)

        # only the first observed contact is counted
        if pair not in seen_pairs:
            novelty_counts[(host, window_start)] += 1
            seen_pairs.add(pair)


# converting the counters into a df
novelty=pd.DataFrame(
    [(host, minute, count) for (host, minute), count in novelty_counts.items()],
    columns=["host", "window_start", "new_destinations"],
)

# loading our previously generated host-minute features
windows=pd.read_csv(WINDOWS)

# attaching the new feature to each host-minute
result=windows.merge(
    novelty,
    on=["host", "window_start"],
    how="left",
    validate="one_to_one",
)

result["new_destinations"]=(result["new_destinations"].fillna(0).astype(int))

# saving the enhanced feature dataset
result.to_csv(OUTPUT, index=False)

print("Host-windows:", len(result))
print("Unique source-destination pairs:", len(seen_pairs))

# examining the feature before the first known attack
red=pd.read_csv("data/redteam_sample.csv", header=None, names=["timestamp", "user", "src_host", "dst_host"])

first_attack_window=(red["timestamp"].min()//60)*60
pre_attack=result[result["window_start"]<first_attack_window]

print("\nPRE-ATTACK HOST-WINDOWS")
print("Total:", len(pre_attack))

for threshold in [1, 2, 3]:
    fraction=pre_attack["new_destinations"].ge(threshold).mean()
    print(
        f"Windows with >= {threshold} new destinations: "
        f"{fraction:.2%}"
    )

# Examine the known attack windows.
red["window_start"]=(red["timestamp"]//60)*60

attack_windows=red.merge(
    result,
    left_on=["src_host", "window_start"],
    right_on=["host", "window_start"],
    how="left",
)

print("\nKNOWN ATTACK WINDOWS")
print(attack_windows[["timestamp", "src_host", "dst_host","event_count", "new_destinations"]].to_string(index=False))

print("\nSaved:", OUTPUT)
