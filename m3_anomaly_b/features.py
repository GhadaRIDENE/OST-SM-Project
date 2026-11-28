import pandas as pd

def make_host_windows(events, window_seconds=60):
    """Aggregate LANL authentication events per host and time window."""

    df=events.copy()

    df["window_start"]=(df["timestamp"]//window_seconds)*window_seconds

    df["failed_login"] = (df["success"].astype(str).str.lower().isin(["fail", "failed", "failure"]).astype(int))

    features=(
        df.groupby(["host", "window_start"], as_index=False).agg(
            event_count=("host", "size"),
            failed_logins=("failed_login", "sum"),
            distinct_users=("user", "nunique"),
            distinct_destinations=("dst_host", "nunique"),
        )
    )

    return features


def make_host_series(features, host, window_seconds=60):
    """Create an event-count time series for one host."""

    # selecting requested computers
    rows=features.loc[features["host"]==host].sort_values("window_start")

    if rows.empty:
        raise ValueError(f"No data for host {host}")

    start=int(rows["window_start"].iloc[0])
    end=int(rows["window_start"].iloc[-1])

    # constructor
    timeline=pd.RangeIndex(
        start=start,
        stop=end+window_seconds,
        step=window_seconds,
        name="window_start",
    )

    # adding missing windows with 0 auth events and adding missing pos
    series=(rows.set_index("window_start")["event_count"].reindex(timeline, fill_value=0))

    series.name="event_count"
    return series
