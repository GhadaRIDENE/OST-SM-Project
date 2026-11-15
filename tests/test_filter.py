from tests.fake_alerts import make_alert
from stream.alert_filter import AlertFilter

f = AlertFilter(min_score=0.5, cache_size=3)

good = make_alert(label='DoS', stage='model_a', score=0.9)
assert f.check(good) == (True, 'ok')
assert f.check(good) == (False, 'duplicate')

assert f.check(make_alert(label='BENIGN', stage='model_a', score=0.99)) == (False, 'benign')
assert f.check(make_alert(label='DoS', stage='model_a', score=0.2)) == (False, 'low_score')

broken = make_alert(stage='model_a')
del broken['host']
assert f.check(broken) == (False, 'invalid')

# the memory must stay small
for _ in range(10):
    f.check(make_alert(label='DoS', stage='model_a', score=0.9))
assert len(f.seen) <= 3

print('all filter tests passed:', f.kept, 'kept,', f.dropped)