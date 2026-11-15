"""Stage 1: prepare network flow features.

Turns one raw CIC-IDS2017 flow (a CSV row, or the JSON message the replay script
sends to `network.raw`) into a clean message for `network.features`.

All rules come from notebook 02 and `config/features.json`:
- drop protocol 0 flows (broken flows with no ports);
- non-finite values (Infinity, NaN) -> 0; negative header lengths -> 0;
- derived features (`is_well_known_port`, ...);
- label: `is_attack` = 0 for BENIGN and "- Attempted", 1 otherwise; the label text is kept.

Two entry points that apply the same rules:
- `FeaturePreparer.prepare(row)`: one flow at a time, used by the streaming stage.
- `clean_frame(df)`: a whole DataFrame at once, used by the notebooks.
Notebook 03 checks that both give the same numbers.

Other readers of `network.features`: Ghada's stage 1 (traffic per host per time window) uses
6 of the features (flow_duration, syn_flag_count, rst_flag_count, total_fwd_packet,
total_bwd_packets, total_length_of_fwd_packet) and the EXTRA columns below.
Tell Ghada BEFORE removing or renaming any of them.
"""
import json
import math
import re
from pathlib import Path

CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "features.json"

# Kept in every message for alerts and dashboards, never fed to the model
IDENTITY = ["day", "id", "timestamp", "src_ip", "src_port", "dst_ip", "dst_port", "protocol"]

# Numeric columns that are not model A features but other stages need. Sent at the top level,
# next to `features` (so model A never sees them), cleaned the same way as the features.
# total_length_of_bwd_packet: bytes from server to client, for Ghada's bytes per host window.
EXTRA = ["total_length_of_bwd_packet"]

# Derived features: written so they work on one row (dict) and on a whole DataFrame
DERIVED = {
    "is_tcp": lambda r: r["protocol"] == 6,
    "is_udp": lambda r: r["protocol"] == 17,
    "is_well_known_port": lambda r: r["dst_port"] < 1024,
}


def snake(name):
    """'Flow Bytes/s' -> 'flow_bytes_s'"""
    return re.sub(r"[^0-9a-z]+", "_", name.lower()).strip("_")


def load_config(path=CONFIG_PATH):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def is_attack(label):
    return 0 if label == "BENIGN" or label.endswith(" - Attempted") else 1


class FeaturePreparer:
    """Applies the stage 1 rules to one flow at a time."""

    def __init__(self, config=None):
        config = config or load_config()
        self.features = config["features"]
        self.drop_protocols = set(config["cleaning"]["drop_protocols"])
        self.negative_to_zero = set(config["cleaning"]["negative_to_zero"])

    def prepare(self, raw):
        """raw: dict with the CSV column names (values may be strings).
        Returns the message for `network.features`, or None if the flow is dropped."""
        row = {snake(k): v for k, v in raw.items()}
        row["protocol"] = int(float(row["protocol"]))
        row["dst_port"] = int(float(row["dst_port"]))
        if row["protocol"] in self.drop_protocols:
            return None
        for name, rule in DERIVED.items():
            row[name] = int(rule(row))

        features = {name: self._clean(name, row[name]) for name in self.features}

        message = {k: row[k] for k in IDENTITY if k in row}
        message["src_port"] = int(float(message["src_port"]))
        message["id"] = int(float(message["id"]))
        message["flow_key"] = f"{row.get('day', '')}-{message['id']}"
        message["features"] = features
        for name in EXTRA:
            message[name] = self._clean(name, row[name])
        message["label"] = row["label"]
        message["is_attack"] = is_attack(row["label"])
        return message

    def _clean(self, name, value):
        """Non-finite (Infinity, NaN) -> 0; negative -> 0 for the columns listed in the config."""
        value = float(value)
        if not math.isfinite(value):
            return 0.0
        if value < 0 and name in self.negative_to_zero:
            return 0.0
        return value


def clean_frame(df, config=None):
    """Same rules on a whole DataFrame (CSV column names in, snake_case out).
    Keeps all columns, not only the selected features, so other feature sets can be compared."""
    import numpy as np

    config = config or load_config()
    out = df.rename(columns=snake)
    out = out[~out["protocol"].isin(config["cleaning"]["drop_protocols"])].reset_index(drop=True)

    numeric = out.select_dtypes("number").columns
    out[numeric] = out[numeric].replace([np.inf, -np.inf, np.nan], 0)
    negative = config["cleaning"]["negative_to_zero"]
    out[negative] = out[negative].clip(lower=0)

    for name, rule in DERIVED.items():
        out[name] = rule(out).astype("int8")
    out["is_attack"] = out["label"].map(is_attack).astype("int8")
    return out
