import ipaddress

from common import schema

FAMILY_WEIGHT = {
    'lateral_movement': 30,
    'command_and_control': 30,
    'credential_access': 25,
    'dos': 20,
    'web_attack': 20,
    'reconnaissance': 10,
    'anomaly': 10,
    'other': 5,
}


def ip_type(text):
    '''private, public or unknown'''
    if not text:
        return 'unknown'
    try:
        ip = ipaddress.ip_address(str(text))
    except ValueError:
        return 'unknown'
    if ip.is_private or ip.is_loopback or ip.is_link_local:
        return 'private'
    return 'public'


def attack_family(label):
    '''Put the many label names into a few families.'''
    text = str(label).lower()
    if 'dos' in text:
        return 'dos'  # also matches DDoS and DoS Hulk
    if 'patator' in text or 'brute' in text:
        return 'credential_access'
    if 'portscan' in text or 'port scan' in text:
        return 'reconnaissance'
    if 'infiltration' in text or 'redteam' in text or 'lateral' in text:
        return 'lateral_movement'
    if 'bot' in text:
        return 'command_and_control'
    if 'web attack' in text or 'sql' in text or 'xss' in text:
        return 'web_attack'
    if 'anomaly' in text:
        return 'anomaly'
    return 'other'


def severity_from_points(points):
    if points >= 80:
        return 'critical'
    if points >= 60:
        return 'high'
    if points >= 40:
        return 'medium'
    return 'low'


def enrich_alert(alert):
    '''Returns a NEW dict: the original alert plus the extra fields.'''
    result = dict(alert)  # a copy, so the original is never changed
    result['label'] = str(alert['label']).strip()
    result['score'] = float(alert['score'])
    result['src_ip'] = str(alert.get('src_ip') or '')
    result['dst_ip'] = str(alert.get('dst_ip') or '')
    result['src_ip_type'] = ip_type(result['src_ip'])
    result['dst_ip_type'] = ip_type(result['dst_ip'])
    family = attack_family(result['label'])
    result['attack_family'] = family
    points = round(result['score'] * 60) + FAMILY_WEIGHT[family]
    if result['src_ip_type'] == 'public' and result['dst_ip_type'] == 'private':
        points += 10
    points = min(100, int(points))
    result['base_points'] = points
    result['base_severity'] = severity_from_points(points)
    result['day'] = alert['timestamp'][:10]
    result['hour'] = schema.parse_time(alert['timestamp']).hour
    result['enriched_at'] = schema.now_iso()
    return result