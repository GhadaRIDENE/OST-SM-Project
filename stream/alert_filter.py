from collections import OrderedDict

from common import config, schema


class AlertFilter:
    '''Decides if an alert is worth keeping.'''

    def __init__(self, min_score=None, cache_size=None):
        self.min_score = config.MIN_SCORE if min_score is None else min_score
        self.cache_size = cache_size or config.DEDUP_CACHE_SIZE
        self.seen = OrderedDict()  # alert ids we have already seen (newest at the end)
        self.kept = 0
        self.dropped = {'invalid': 0, 'benign': 0, 'low_score': 0, 'duplicate': 0}

    def _drop(self, kind):
        self.dropped[kind] += 1
        return False, kind

    def check(self, alert):
        '''Returns (True, 'ok') to keep, or (False, reason) to drop.'''
        is_valid, _reason = schema.validate_alert(alert)
        if not is_valid:
            return self._drop('invalid')
        if str(alert['label']).strip().upper() == 'BENIGN':
            return self._drop('benign')
        if float(alert['score']) < self.min_score:
            return self._drop('low_score')
        alert_id = str(alert['alert_id'])
        if alert_id in self.seen:
            return self._drop('duplicate')
        self.seen[alert_id] = True
        if len(self.seen) > self.cache_size:
            self.seen.popitem(last=False)  # forget the oldest one
        self.kept += 1
        return True, 'ok'