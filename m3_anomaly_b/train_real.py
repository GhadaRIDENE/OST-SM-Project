import numpy as np
import pandas as pd
from sktime.forecasting.naive import NaiveForecaster

"""Train and evaluate a host-level novelty forecasting baseline."""

MODEL_OUTPUT = "data/processed/slim_anomaly_b_model.npz"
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

    # The population average provides a baseline for new hosts.
    population_expected = float(train.to_numpy().mean())

    # Score ALL active host-minutes, not only trained hosts.
    later = df[df["window_start"] >= train_end].copy()

    # Identify hosts that were not observed during training.
    later["cold_start"] = ~later["host"].isin(hosts)

    # known hosts use their sktime forecast
    # unseen hosts use the population fallback
    later["expected"]=(later["host"].map(forecast.to_dict()).fillna(population_expected))

    # only positive deviations are considered anomalous
    later["error"]=(later["new_destinations"] - later["expected"]).clip(lower=0)

    print("Population fallback:", population_expected)
    print("Cold-start windows:", int(later["cold_start"].sum()))
    print("Cold-start hosts:", later.loc[later["cold_start"], "host"].nunique())

    calibration=later[later["window_start"]<first_attack]
    test=later[later["window_start"]>=first_attack].copy()

    # comparing each future error with historical errors
    reference=np.sort(calibration["error"].to_numpy())

    if len(reference)==0:
        raise ValueError("Calibration period has no observations")

    # saving the fitted baseline and calibration information for reuse by the Kafka streaming detector
    np.savez_compressed(
        MODEL_OUTPUT,
        hosts=np.asarray(forecast.index, dtype=str),
        expected=forecast.to_numpy(dtype=float),
        population_expected=np.float64(population_expected),
        calibration_errors=reference.astype(float),
        alert_threshold=np.float64(ALERT_PERCENTILE),
        window_seconds=np.int64(WINDOW),
        test_start=np.int64(first_attack),
        data_start=np.int64(start),
    )
    print("Saved model artifact:", MODEL_OUTPUT)

    test["score"]=(np.searchsorted(reference, test["error"].to_numpy(), side="left")/len(reference))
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

    # record-level evaluation
    scored_records = int(matches["score"].notna().sum())
    flagged_records = int(matches["is_alert"].eq(True).sum())

    # window-level evaluation: multiple attacks in one host-minute
    # correspond to the same model prediction
    unique_windows = matches.drop_duplicates(subset=["src_host", "window_start"])
    scored_windows=int(unique_windows["score"].notna().sum())
    flagged_windows=int(unique_windows["is_alert"].eq(True).sum())

    print(f"\nKnown attack records: {len(matches)}")
    print(f"Records scored: {scored_records}/{len(matches)}")
    print(f"Records flagged: {flagged_records}/{len(matches)}")
    print(f"\nUnique attack host-minutes: {len(unique_windows)}")
    print(f"Windows scored: {scored_windows}/{len(unique_windows)}")
    print(f"Windows flagged: {flagged_windows}/{len(unique_windows)}")
    print("\nExample attack predictions:")
    print(matches[["timestamp", "src_host", "dst_host", "score", "is_alert"]].head(15).to_string(index=False))

    print("Saved scored windows:", OUTPUT)


if __name__ == "__main__":
    main()
