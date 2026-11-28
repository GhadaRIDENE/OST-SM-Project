import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pandas as pd

"""Export Model B baseline alerts for integration testing."""

INPUT=Path("data/processed/slim_model_b_scored.csv")
OUTPUT=Path("results/slim_anomaly_b_final.jsonl")


def main():
    df=pd.read_csv(INPUT)

    # selecting only windows flagged by the trained detector
    alerts=df[df["is_alert"].astype(str).str.lower().eq("true")].copy()

    alerts=alerts.sort_values(["window_start", "host"])

    if alerts.empty:
        raise ValueError("No model alerts were generated")

    # Rebase LANL dataset time onto a recent UTC timeline.
    # This is simulated replay time, not the original LANL date.
    anchor=datetime.now(timezone.utc).replace(second=0, microsecond=0)
    latest_window=int(df["window_start"].max())

    with OUTPUT.open("w", encoding="utf-8") as f:
        for row in alerts.itertuples(index=False):
            replay_time=anchor+timedelta(seconds=int(row.window_start)-latest_window)

            alert={
                "alert_id": (
                    f"slim-anomaly-b-{row.host}-{int(row.window_start)}"
                ),
                "timestamp": replay_time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                ),
                "source_stage": "anomaly_b",
                "dataset": "lanl",
                "host": str(row.host),
                "label": "anomaly",
                "score": round(float(row.score), 6),
            }

            f.write(json.dumps(alert) + "\n")

    print(f"Exported {len(alerts)} model alerts")
    print(f"Saved: {OUTPUT}")


if __name__ == "__main__":
    main()
