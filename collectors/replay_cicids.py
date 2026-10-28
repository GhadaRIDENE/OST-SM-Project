import argparse
import json
import os
import random
import time

import pandas as pd

from common import schema

OUT_FILE = 'data/replay/cicids.log'


def clean(value):
    '''JSON cannot store NaN or infinity, and numpy numbers must become normal numbers.'''
    if isinstance(value, float) and (value != value or value in (float('inf'), float('-inf'))):
        return 0
    if hasattr(value, 'item'):
        return value.item()
    return value


def build_stream(df, attack_ratio):
    '''Gives rows one by one. Roughly attack_ratio of them are attacks.
    The real data is almost all normal, so without mixing you would wait
    a very long time for the first attack.'''
    attacks = df[df['Label'] != 'BENIGN'].to_dict('records')
    normal = df[df['Label'] == 'BENIGN'].to_dict('records')
    a = 0
    n = 0
    while a < len(attacks) or n < len(normal):
        want_attack = random.random() < attack_ratio
        if (want_attack and a < len(attacks)) or n >= len(normal):
            yield attacks[a]
            a += 1
        else:
            yield normal[n]
            n += 1


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--file', required=True, help='path of one CICIDS2017 csv')
    parser.add_argument('--rate', type=float, default=5.0, help='rows per second')
    parser.add_argument('--max', type=int, default=0, help='stop after this many rows (0 = all)')
    parser.add_argument('--load', type=int, default=200000, help='rows to read from the csv')
    parser.add_argument('--attack-ratio', type=float, default=0.3)
    parser.add_argument('--reset', action='store_true', help='start with an empty log file')
    args = parser.parse_args()

    df = pd.read_csv(args.file, encoding='latin-1', nrows=args.load, low_memory=False)
    df.columns = [c.strip() for c in df.columns]
    df['Label'] = df['Label'].astype(str).str.strip()

    os.makedirs('data/replay', exist_ok=True)
    sent = 0
    with open(OUT_FILE, 'w' if args.reset else 'a', encoding='utf-8') as out:
        for row in build_stream(df, args.attack_ratio):
            record = {key: clean(value) for key, value in row.items()}
            record['true_label'] = record.pop('Label')
            record['orig_timestamp'] = record.pop('Timestamp', '')
            record['timestamp'] = schema.now_iso()  # NOW, so it looks live
            record['dataset'] = 'cicids2017'
            record['src_ip'] = str(record.get('Source IP', ''))
            record['dst_ip'] = str(record.get('Destination IP', ''))
            record['host_name'] = record['dst_ip'] or 'cic-unknown'
            out.write(json.dumps(record) + '\n')
            out.flush()  # write to disk immediately so Filebeat sees it
            sent += 1
            if sent % 20 == 0:
                print('written rows:', sent)
            if args.max and sent >= args.max:
                break
            time.sleep(1.0 / args.rate)
    print('done, rows written:', sent)