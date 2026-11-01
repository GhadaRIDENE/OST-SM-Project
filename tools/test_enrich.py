from tools.fake_alerts import make_alert
from stream.alert_enrich import enrich_alert, ip_type, attack_family, severity_from_points

assert ip_type('192.168.1.5') == 'private'
assert ip_type('8.8.8.8') == 'public'
assert ip_type('') == 'unknown'
assert ip_type('not-an-ip') == 'unknown'

assert attack_family('DDoS') == 'dos'
assert attack_family('DoS Hulk') == 'dos'
assert attack_family('SSH-Patator') == 'credential_access'
assert attack_family('BruteForce') == 'credential_access'
assert attack_family('PortScan') == 'reconnaissance'
assert attack_family('RedTeam') == 'lateral_movement'
assert attack_family('Anomaly') == 'anomaly'
assert attack_family('Something new') == 'other'

assert severity_from_points(10) == 'low'
assert severity_from_points(40) == 'medium'
assert severity_from_points(60) == 'high'
assert severity_from_points(80) == 'critical'

alert = make_alert(label='BruteForce', stage='model_a', score=0.9)
alert['src_ip'] = '8.8.8.8'
alert['dst_ip'] = '192.168.10.50'
enriched = enrich_alert(alert)

# 0.9 * 60 = 54, plus 25 for credential_access, plus 10 for outsider to inside = 89
assert enriched['base_points'] == 89, enriched['base_points']
assert enriched['base_severity'] == 'critical'
assert enriched['day'] == alert['timestamp'][:10]
assert 'enriched_at' in enriched
assert 'base_points' not in alert  # the original is not changed

print('all enrich tests passed')
print(enriched)