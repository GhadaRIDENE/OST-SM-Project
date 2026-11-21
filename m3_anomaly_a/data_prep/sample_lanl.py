"""Cut a time slice out of LANL auth.txt.gz and write it as JSON lines.

LANL auth line: time,src_user,dst_user,src_computer,dst_computer,auth_type,logon_type,orientation,success
LANL redteam line: time,user,src_computer,dst_computer

Reads from the start of the file and stops at --end-time, so a partially
downloaded auth.txt.gz is fine.

    python sample_lanl.py ../../data/raw/auth.txt.gz ../../data/raw/redteam.txt.gz --end-time 200000

Model A only scores the computer that starts an event, so a long slice can keep all events of a subset of
computers: --host-percent 15 --keep-hosts C17693,C22409,C19932,C18025 (the red-team computers).
For a long slice use --gzip and --out-dir (e.g. ../../data/sample): the plain JSON is about 170 bytes per event.
"""
import argparse
import gzip
import json
import os
import zlib


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("auth")
    ap.add_argument("redteam")
    ap.add_argument("--start-time", type=int, default=0, help="seconds since LANL start")
    ap.add_argument("--end-time", type=int, default=200000, help="seconds since LANL start")
    ap.add_argument("--out-dir", default=os.path.join("..", "..", "data"))
    ap.add_argument("--host-percent", type=int, default=100,
                    help="keep all events of this percent of the source computers (picked by a hash of the name)")
    ap.add_argument("--keep-hosts", default="", help="comma-separated computers that are always kept")
    ap.add_argument("--gzip", action="store_true", help="write lanl_sample.jsonl.gz (about 20 times smaller)")
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)

    keep_hosts = set(h for h in args.keep_hosts.split(",") if h)

    def wanted(host):
        return args.host_percent >= 100 or host in keep_hosts or zlib.crc32(host.encode()) % 100 < args.host_percent

    n = 0
    name = "lanl_sample.jsonl.gz" if args.gzip else "lanl_sample.jsonl"
    opener = (lambda path: gzip.open(path, "wt", compresslevel=3)) if args.gzip else (lambda path: open(path, "w"))
    with gzip.open(args.auth, "rt") as src, opener(os.path.join(args.out_dir, name)) as out:
        try:
            for line in src:
                p = line.rstrip("\n").split(",")
                t = int(p[0])
                if t > args.end_time:
                    break
                if t < args.start_time:
                    continue
                if not wanted(p[3]):
                    continue
                out.write(json.dumps({
                    "timestamp": t, "host": p[3], "dst_host": p[4], "user": p[1],
                    "auth_type": p[5], "logon_type": p[6], "orientation": p[7], "success": p[8],
                }) + "\n")
                n += 1
        except EOFError:
            print("auth file ended early (partial download), using what was read")
    print(f"wrote {n} events for t={args.start_time}..{args.end_time}")

    kept = 0
    with gzip.open(args.redteam, "rt") as src, open(os.path.join(args.out_dir, "redteam_sample.csv"), "w") as out:
        for line in src:
            if args.start_time <= int(line.split(",")[0]) <= args.end_time:
                out.write(line)
                kept += 1
    print(f"{kept} red-team events in range")
    if kept == 0:
        print("no attacks in this slice, raise --end-time")


if __name__ == "__main__":
    main()
