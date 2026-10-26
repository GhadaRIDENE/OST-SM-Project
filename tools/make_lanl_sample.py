import gzip

SRC = 'data/datasets/lanl/auth.txt.gz'
DST = 'data/datasets/lanl/auth_sample.txt.gz'
START = 150000  # seconds since the recording started
END = 160000    # covers the known attacks (150885 to 153792)

kept = 0
with gzip.open(SRC, 'rt') as src, gzip.open(DST, 'wt') as dst:
    for line in src:
        t = int(line.split(',', 1)[0])  # the first column is the time
        if t < START:
            continue
        if t > END:
            break  # the file is sorted by time, so we can stop here
        dst.write(line)
        kept += 1

print('kept', kept, 'lines from', START, 'to', END, 'seconds')