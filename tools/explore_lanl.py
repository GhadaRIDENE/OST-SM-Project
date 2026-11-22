import gzip

BASE = 'data/datasets/lanl/'

print('--- redteam.txt.gz = the known attacks. Columns: time, user, source computer, destination computer')
with gzip.open(BASE + 'redteam.txt.gz', 'rt') as f:
    for i, line in enumerate(f):
        print(line.strip())
        if i >= 4:
            break

print()
print('--- auth.txt.gz = logins. Columns: time, source user, destination user, source computer, destination computer, authentication type, logon type, orientation, success or failure')
with gzip.open(BASE + 'auth.txt.gz', 'rt') as f:
    for i, line in enumerate(f):
        print(line.strip())
        if i >= 4:
            break