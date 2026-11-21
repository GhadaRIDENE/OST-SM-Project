import numpy as np
import pandas as pd
from sktime.forecasting.naive import NaiveForecaster

"""Train and evaluate a host-level novelty forecasting baseline."""

DATA="data/processed/lanl_host_windows_novelty.csv"
REDTEAM="data/redteam_sample.csv"
OUTPUT="data/processed/slim_model_b_scored.csv"

WINDOW=60
ALERT_PERCENTILE=0.995


def main():
    df=pd.read_csv(DATA)

    red=pd.read_csv(
        REDTEAM,
        header=None,
        names=["timestamp", "user", "src_host", "dst_host"],
    )

    # Keep all known attack windows out of training/calibration.
    first_attack=(red["timestamp"].min()//WINDOW)*WINDOW

    start=int(df["window_start"].min())
    train_minutes=((first_attack-start)//WINDOW)//2
    train_end=start+train_minutes*WINDOW

    print("Training period:", start, "to", train_end)
    print("Calibration period:", train_end, "to", first_attack)
    print("Test period:", first_attack, "onwards")

    # training only on hosts seen during the training period
    training_rows=df[df["window_start"] < train_end]
    hosts=sorted(training_rows["host"].unique())

    timeline=np.arange(start, train_end, WINDOW)

    # each column is one host, each row is one minute
    # missing host-minutes represent zero observed events
    train = (
        training_rows.pivot(
            index="window_start",
            columns="host",
            values="new_destinations",
        )
        .reindex(index=timeline, columns=hosts)
        .fillna(0)
        .reset_index(drop=True)
    )

    print("Training matrix shape:", train.shape)

    model=NaiveForecaster(strategy="mean")
    model.fit(train)

    # the mean strategy gives a constant forecast per host
    forecast = model.predict(fh=[1]).iloc[0]

    # score later active host-minutes
    later=df[(df["window_start"]>=train_end)&df["host"].isin(hosts)].copy()

    later["expected"]=(later["host"].map(forecast.to_dict()))

    later["error"]=(later["new_destinations"]-later["expected"]).clip(lower=0)

    calibration=later[later["window_start"]<first_attack]

    test=later[later["window_start"]>=first_attack].copy()

    # comparing each future error with historical errors
    reference=np.sort(calibration["error"].to_numpy())

    if len(reference)==0:
        raise ValueError("Calibration period has no observations")

    test["score"]=(
        np.searchsorted(
            reference,
            test["error"].to_numpy(),
            side="left",
        )/len(reference)
    )

    test["is_alert"]=test["score"]>=ALERT_PERCENTILE

    test.to_csv(OUTPUT, index=False)

    print("\nMODEL RESULTS")
    print("Hosts trained:", len(hosts))
    print("Calibration windows:", len(calibration))
    print("Test windows:", len(test))
    print("Alerts:", int(test["is_alert"].sum()))

    print("\nKNOWN ATTACK EVALUATION")

    red["window_start"]=(red["timestamp"]//WINDOW)*WINDOW

    matches=red.merge(
        test[["host", "window_start", "score", "is_alert"]],
        left_on=["src_host", "window_start"],
        right_on=["host", "window_start"],
        how="left",
    )

    print(matches[["timestamp", "src_host", "dst_host", "score", "is_alert"]].to_string(index=False))

    detected=int(matches["is_alert"].fillna(False).sum())

    print(f"\nKnown attacks flagged: {detected}/{len(red)}")
    print("Saved scored windows:", OUTPUT)


if __name__ == "__main__":
    main()
