import json
import subprocess
import sys
from pathlib import Path
from common.schema import validate_alert

"""Run the complete LANL Anomaly B batch pipeline"""

INPUT_FILES=[
    Path("data/lanl_sample.jsonl"),
    Path("data/redteam_sample.csv"),
]

STAGES=[
    "m3_anomaly_b.prepare_windows",
    "m3_anomaly_b.prepare_novelty",
    "m3_anomaly_b.train_real",
    "m3_anomaly_b.export_alerts",
]

OUTPUT=Path("results/slim_anomaly_b_final.jsonl")


def check_output():
    """Validate alerts, unique IDs and blank lines"""
    seen_ids=set()
    count=0

    with OUTPUT.open(encoding="utf-8") as f:
        for line_number, line in enumerate(f, start=1):
            if not line.strip():
                raise ValueError(
                    f"Blank line at {line_number}"
                )

            alert=json.loads(line)
            ok, reason=validate_alert(alert)

            if not ok:
                raise ValueError(
                    f"Line {line_number}: {reason}"
                )

            if alert["alert_id"] in seen_ids:
                raise ValueError(
                    f"Duplicate alert ID at line {line_number}"
                )

            seen_ids.add(alert["alert_id"])
            count+=1

    if count==0:
        raise ValueError("No alerts generated")

    return count


def main():
    # checking required input data first
    for path in INPUT_FILES:
        if not path.is_file():
            raise FileNotFoundError(
                f"Required dataset missing: {path}"
            )

    # running each processing stage sequentially
    for stage in STAGES:
        print(f"\nRunning {stage}", flush=True)

        subprocess.run(
            [sys.executable, "-m", stage],
            check=True,
        )

    # verifying the exported file
    count=check_output()

    # running Luka's validator too
    subprocess.run(
        [
            sys.executable,
            "-m",
            "tools.validate_file",
            str(OUTPUT),
        ],
        check=True,
    )

    print("\nANOMALY B PIPELINE COMPLETE")
    print(f"Alerts: {count}")
    print(f"Output: {OUTPUT}")


if __name__ == "__main__":
    main()
