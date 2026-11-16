"""Model B predictions (Ghada): the answer of model B for each flow, and where the hourly models are saved."""
from pathlib import Path

import numpy as np
import pandas as pd

THRESHOLD = 0.5  # binary: a flow is an attack when its attack probability is at least this
HOURLY_FOLDER = Path("models/hourly")


def hourly_model_path(until: pd.Timestamp, folder: Path = HOURLY_FOLDER) -> Path:
    """File of the hourly model trained on the flows before `until` (a full hour)."""
    return folder / f"until-{until:%Y-%m-%dT%H}.joblib"


def predict_flow_frame(model: dict, frame: pd.DataFrame) -> pd.DataFrame:
    """Model B's answer for each row: `model_b_prediction` (and `attack_probability` if binary)."""
    missing_columns = [column for column in model["feature_columns"] if column not in frame.columns]
    if missing_columns:
        raise ValueError(f"Input is missing model feature columns: {missing_columns}")

    features = frame[model["feature_columns"]].replace([np.inf, -np.inf], np.nan)
    result = frame.copy()
    if model["task"] == "binary":
        result["attack_probability"] = model["model"].predict_proba(features)[:, 1]
        result["model_b_prediction"] = (result["attack_probability"] >= THRESHOLD).astype(int)
    else:
        result["model_b_prediction"] = model["model"].predict(features)
    return result
