import numpy as np
import pandas as pd

THRESHOLD = 0.5  # binary: a flow is an attack when its attack probability is at least this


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
