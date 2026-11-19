import argparse
import csv
import json
import os
import random
import time

from common import schema

OUT_FILE = 'data/replay/lanl.log'
SAMPLE = 'data/datasets/lanl/lanl_sample.csv'


def build_stream(rows, attack_ratio):
    '''Same idea as for CIC: mix attacks and normal rows.'''
    attacks = [r for r in rows if r['label'] != 'BENIGN']
    normal = [r for r in rows if r['label'] == 'BENIGN']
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
    parser.add_argument('--rate', type=float, default=5.0)
    parser.add_argument('--max', type=int, default=0)
    parser.add_argument('--attack-ratio', type=float, default=0.2)
    parser.add_argument('--reset', action='store_true')
    args = parser.parse_args()

    with open(SAMPLE, newline='') as f:
        rows = list(csv.DictReader(f))
    print('rows in sample:', len(rows))

    os.makedirs('data/replay', exist_ok=True)
    sent = 0
    with open(OUT_FILE, 'w' if args.reset else 'a', encoding='utf-8') as out:
        for row in build_stream(rows, args.attack_ratio):
            record = {
                'dataset': 'lanl',
                'timestamp': schema.now_iso(),
                'orig_time': int(row['time']),
                'src_user': row['src_user'],
                'dst_user': row['dst_user'],
                'src_computer': row['src_computer'],
                'dst_computer': row['dst_computer'],
                'auth_type': row['auth_type'],
                'logon_type': row['logon_type'],
                'orientation': row['orientation'],
                'success': row['success'],
                'host_name': row['dst_computer'],
                'true_label': row['label'],
            }
            out.write(json.dumps(record) + '\n')
            out.flush()
            sent += 1
            if sent % 20 == 0:
                print('written rows:', sent)
            if args.max and sent >= args.max:
                break
            time.sleep(1.0 / args.rate)
    print('done, rows written:', sent)