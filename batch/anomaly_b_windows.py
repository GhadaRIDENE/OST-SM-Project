from pathlib import Path
import pandas as pd
"""Aggregate LANL authentication events into 60-second host windows."""

INPUT=Path("data/lanl_sample.jsonl")
OUTPUT=Path("data/processed/lanl_host_windows.csv")

WINDOW_SECONDS=60
CHUNK_SIZE=100_000


def prepare_host_windows():
    partials=[]
    total_events = 0

    reader=pd.read_json(
        INPUT,
        lines=True,
        chunksize=CHUNK_SIZE,
    )

    for chunk_number, chunk in enumerate(reader, start=1):
        total_events+=len(chunk)

        chunk["window_start"]=(chunk["timestamp"].astype("int64")//WINDOW_SECONDS)*WINDOW_SECONDS

        # standardization
        orientation=chunk["orientation"].astype(str).str.strip().str.lower()
        success=chunk["success"].astype(str).str.strip().str.lower()

        # construction of num features
        chunk["event_count"]=1
        chunk["logon_count"]=(orientation=="logon").astype(int)
        chunk["failed_logons"]=((orientation=="logon") & success.isin(["fail", "failed", "failure"])).astype(int)

        # sum
        grouped=(
            chunk.groupby(["host", "window_start"], as_index=False)[["event_count", "logon_count", "failed_logons"]].sum()
        )
        partials.append(grouped)

        print(
            f"Chunk {chunk_number}: "
            f"{total_events:,} events processed")

    # combine summaries of chunks
    combined=pd.concat(partials, ignore_index=True)

    # merge the same host-window across different chunks
    result =(
        combined.groupby(["host", "window_start"],as_index=False)[["event_count", "logon_count", "failed_logons"]].sum()
    )

    result=result.sort_values(["host", "window_start"]).reset_index(drop=True)

    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    result.to_csv(OUTPUT, index=False)

    print("\nFinished!")
    print("Input events:", total_events)
    print("Output host-windows:", len(result))
    print("Unique hosts:", result["host"].nunique())
    print("Output file:", OUTPUT)
    print("\nFirst five windows:")
    print(result.head().to_string(index=False))


if __name__ == "__main__":
    prepare_host_windows()
