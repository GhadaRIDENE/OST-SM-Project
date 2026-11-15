import uuid

ALIASES = {
    'ts': 'timestamp',
    'time': 'timestamp',
    'stage': 'source_stage',
    'prediction': 'label',
    'probability': 'score',
    'src': 'src_ip',
    'dst': 'dst_ip',
    'hostname': 'host',
}


def normalize_incoming(alert):
    '''Rename known alternative field names and make sure there is an alert_id.'''
    fixed = dict(alert)
    for old_name, new_name in ALIASES.items():
        if old_name in fixed and new_name not in fixed:
            fixed[new_name] = fixed.pop(old_name)
    if 'alert_id' not in fixed:
        fixed['alert_id'] = uuid.uuid4().hex[:12]
    return fixed