from datetime import datetime, timezone

SOURCE_STAGES = ['model_a', 'model_b', 'anomaly_a', 'anomaly_b']
DATASETS = ['live', 'cicids2017', 'lanl']
REQUIRED_FIELDS = ['alert_id', 'timestamp', 'source_stage', 'dataset', 'host', 'label', 'score']


def now_iso():
    '''Current time in UTC as text, like 2026-11-03T10:15:30Z'''
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def parse_time(text):
    '''Turn 2026-11-03T10:15:30Z into a Python datetime.'''
    return datetime.strptime(text[:19], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc)


def validate_alert(alert):
    '''Returns (True, '') if the alert is fine, else (False, reason).'''
    for field in REQUIRED_FIELDS:
        if field not in alert or alert[field] in (None, ''):
            return False, 'missing field: ' + field
    if alert['source_stage'] not in SOURCE_STAGES:
        return False, 'unknown source_stage: ' + str(alert['source_stage'])
    try:
        score = float(alert['score'])
    except (TypeError, ValueError):
        return False, 'score is not a number'
    if not 0 <= score <= 1:
        return False, 'score must be between 0 and 1'
    try:
        parse_time(alert['timestamp'])
    except Exception:
        return False, 'timestamp format must be 2026-11-03T10:15:30Z'
<<<<<<< HEAD
    if 'count' in alert:
        try:
            if int(alert['count']) < 1:
                return False, 'count must be at least 1'
        except (TypeError, ValueError):
            return False, 'count must be a whole number'
    return True, ''
=======
        if 'count' in alert:
            try:
                if int(alert['count']) < 1:
                    return False, 'count must be at least 1'
            except (TypeError, ValueError):
                return False, 'count must be a whole number'
>>>>>>> origin/luka
    return True, ''

def to_iso(epoch_seconds):
    '''Turn seconds since 1970 into text like 2026-11-03T10:15:30Z'''
    return datetime.fromtimestamp(epoch_seconds, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')