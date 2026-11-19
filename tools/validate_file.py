import json
import sys

from common.schema import validate_alert
from stream.alert_adapter import normalize_incoming

path = sys.argv[1]
good = 0
bad = 0
with open(path, encoding='utf-8') as f:
    for number, line in enumerate(f, start=1):
        line = line.strip()
        if not line:
            continue
        try:
            alert = json.loads(line)
        except Exception:
            print('line', number, 'is not valid JSON')
            bad += 1
            continue
        alert = normalize_incoming(alert)
        ok, reason = validate_alert(alert)
        if ok:
            good += 1
        else:
            bad += 1
            print('line', number, 'BAD:', reason)
print('good:', good, '| bad:', bad)