import argparse
import csv
import gzip
import random

BASE = 'data/datasets/lanl/'

parser = argparse.ArgumentParser()
parser.add_argument('--before', type=int, default=600, help='seconds before the first attack')
parser.add_argument('--after', type=int, default=20000, help='seconds after the first attack')
parser.add_argument('--keep', type=float, default=0.005, help='share of normal lines to keep')
args = parser.parse_args()

# 1. Read the list of known attacks
red = set()
with gzip.open(BASE + 'redteam.txt.gz', 'rt') as f:
    for line in f:
        t, user, src, dst = line.strip().split(',')
        red.add((int(t), user, src, dst))

first = min(item[0] for item in red)
start = first - args.before
end = first + args.after
print('known attacks:', len(red), '| first one at second', first)
print('reading logins between second', start, 'and', end, '(takes a few minutes)')

# 2. Walk through the logins, keep all attacks and a few normal lines
random.seed(1)
rows = []
attacks_found = 0

with gzip.open(BASE + 'auth.txt.gz', 'rt') as f:
    for number, line in enumerate(f):
        if number % 5000000 == 0:
            print('lines read so far:', number)
        t = int(line[:line.index(',')])
        if t < start:
            continue
        if t > end:
            break
        p = line.strip().split(',')
        if len(p) != 9:
            continue
        is_attack = (t, p[1], p[3], p[4]) in red
        if is_attack or random.random() < args.keep:
            if is_attack:
                attacks_found += 1
            rows.append([t, p[1], p[2], p[3], p[4], p[5], p[6], p[7], p[8],
                         'RedTeam' if is_attack else 'BENIGN'])

# 3. Save the sample
with open(BASE + 'lanl_sample.csv', 'w', newline='') as out:
    writer = csv.writer(out)
    writer.writerow(['time', 'src_user', 'dst_user', 'src_computer', 'dst_computer',
                     'auth_type', 'logon_type', 'orientation', 'success', 'label'])
    writer.writerows(rows)

print('saved', len(rows), 'rows, of which attacks:', attacks_found)
if attacks_found == 0:
    print('No attack lines found. Run again with a bigger window, for example --after 100000')