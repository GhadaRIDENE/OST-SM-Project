"""Host windows (Ghada): the traffic of each source host in fixed windows of dataset time.

Shared by stream stage 1 (live), stage 2 and batch training, so all use the same
numbers. Input flows use Rihem's snake_case names (network.features, live or as stored
in Elasticsearch): src_ip, dst_ip, dst_port, orig_timestamp and
flow_duration, syn_flag_count, rst_flag_count, total_fwd_packet, total_bwd_packets,
total_length_of_fwd_packet, total_length_of_bwd_packet.
"""
import pandas as pd

HOST_WINDOW_FEATURES = [
    "flow_count",
    "flow_duration_mean",
    "syn_flag_count",
    "rst_flag_count",
    "total_packets",
    "total_bytes",
    "distinct_peer_ips",
    "distinct_peer_ports",
]
# Model B input columns: the host's previous window (0 when it had no traffic)
HOST_COLUMNS = [f"host_{name}" for name in HOST_WINDOW_FEATURES]


def aggregate_host_windows(flows: pd.DataFrame, window: str = "30s") -> pd.DataFrame:
    """One row per (host, window_start) with HOST_WINDOW_FEATURES."""
    data = flows.assign(
        host=flows["src_ip"],
        window_start=pd.to_datetime(flows["orig_timestamp"], utc=True).dt.floor(window),
        total_packets=flows["total_fwd_packet"] + flows["total_bwd_packets"],
        total_bytes=flows["total_length_of_fwd_packet"] + flows["total_length_of_bwd_packet"],
    )
    return (
        data.groupby(["host", "window_start"])
        .agg(
            flow_count=("src_ip", "size"),
            flow_duration_mean=("flow_duration", "mean"),
            syn_flag_count=("syn_flag_count", "sum"),
            rst_flag_count=("rst_flag_count", "sum"),
            total_packets=("total_packets", "sum"),
            total_bytes=("total_bytes", "sum"),
            distinct_peer_ips=("dst_ip", "nunique"),
            distinct_peer_ports=("dst_port", "nunique"),
        )
        .reset_index()
    )


def utc_time(text) -> pd.Timestamp:
    """One time as UTC (NaT if missing or broken). For one value, much faster than pd.to_datetime."""
    try:
        time = pd.Timestamp(text)
    except (TypeError, ValueError):
        return pd.NaT
    return time.tz_localize("UTC") if time.tzinfo is None else time.tz_convert("UTC")


def previous_window_end(flow_time, window: str = "30s"):
    """End of a flow's previous window = start of its own window.

    The model only uses traffic that ended before the flow's window started, so it
    never sees the future. Works on one time (stream) or a column of times (batch).
    """
    if isinstance(flow_time, pd.Series):
        return pd.to_datetime(flow_time, utc=True).dt.floor(window)
    return utc_time(flow_time).floor(window)


def add_previous_host_windows(flows: pd.DataFrame, window: str = "30s") -> pd.DataFrame:
    """Batch: add HOST_COLUMNS to every flow, from its host's previous window."""
    windows = aggregate_host_windows(flows, window)
    windows["window_end"] = windows["window_start"] + pd.Timedelta(window)
    previous = windows.rename(columns=dict(zip(HOST_WINDOW_FEATURES, HOST_COLUMNS)))
    previous = previous.rename(columns={"host": "src_ip", "window_end": "previous_window_end"})

    result = flows.assign(previous_window_end=previous_window_end(flows["orig_timestamp"], window))
    result = result.merge(
        previous[["src_ip", "previous_window_end", *HOST_COLUMNS]],
        on=["src_ip", "previous_window_end"],
        how="left",
    )
    result[HOST_COLUMNS] = result[HOST_COLUMNS].fillna(0)
    return result.drop(columns="previous_window_end")
