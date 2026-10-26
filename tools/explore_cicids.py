import glob
import sys

import pandas as pd

files = sorted(glob.glob('data/datasets/cicids2017/*.csv'))
print('CSV files found:', len(files))
for f in files:
    print(' -', f)

if not files:
    sys.exit('No CSV files found. Put them into data/datasets/cicids2017/')

path = sys.argv[1] if len(sys.argv) > 1 else files[0]
print('Reading:', path)

# nrows = only the first 100000 rows, so your memory stays happy
# latin-1 = some of these files contain strange characters
df = pd.read_csv(path, encoding='latin-1', nrows=100000, low_memory=False)
df.columns = [c.strip() for c in df.columns]  # column names have spaces in front

print('Rows read:', len(df))
print('Number of columns:', len(df.columns))
print('First columns:', list(df.columns)[:12])
print()
print('How many rows per label (this is the answer key!):')
print(df['Label'].value_counts())
print()
print('One example row:')
print(df.iloc[0].head(20))