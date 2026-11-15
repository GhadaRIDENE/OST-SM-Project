from common import schema
from tests.fake_alerts import make_alert
from stream.alert_enrich import enrich_alert
from stream.incident_builder import IncidentBuilder

BASE = 1800000000 


def alert_at(host, seconds, label='DoS', stage='model_a', score=0.9):
    alert = make_alert(host=host, label=label, stage=stage, score=score)
    alert['timestamp'] = schema.to_iso(BASE + seconds)
    return enrich_alert(alert)


builder = IncidentBuilder(gap_seconds=300)
i1 = builder.add_alert(alert_at('A', 0))
i2 = builder.add_alert(alert_at('A', 60, stage='model_b'))
i3 = builder.add_alert(alert_at('A', 120, label='PortScan'))
assert i1['incident_id'] == i2['incident_id'] == i3['incident_id']
assert i3['alert_count'] == 3
assert i3['sources'] == {'model_a', 'model_b'}
assert i3['families'] == {'dos', 'reconnaissance'}

other_host = builder.add_alert(alert_at('B', 10))
assert other_host['incident_id'] != i1['incident_id']

later = builder.add_alert(alert_at('A', 1000)) 
assert later['incident_id'] != i1['incident_id']
assert i1['status'] == 'closed'

doc = builder.to_document(i1)
assert doc['alert_count'] == 3
assert doc['duration_seconds'] == 120
assert doc['sources'] == ['model_a', 'model_b']

grouped = alert_at('C', 0)
grouped['count'] = 1621
inc = builder.add_alert(grouped)
assert inc['alert_count'] == 1621, inc['alert_count']

print('all incident tests passed')
print(doc)