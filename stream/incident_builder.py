import time
import uuid

from common import config, schema

MAX_IDS_PER_INCIDENT = 200  # we do not store endless id lists


class IncidentBuilder:
    '''Collects alerts of the same host into incidents (session windows).'''

    def __init__(self, gap_seconds=None):
        self.gap = config.INCIDENT_GAP_SECONDS if gap_seconds is None else gap_seconds
        self.open = {}      # host -> the incident that is still collecting
        self.changed = {}   # incident_id -> incident that must be saved

    def add_alert(self, alert):
        '''Put one enriched alert into the right incident and return it.'''
        host = alert['host']
        t = schema.parse_time(alert['timestamp']).timestamp()
        incident = self.open.get(host)
        if incident is not None:
            too_early = t < incident['start'] - self.gap
            too_late = t > incident['end'] + self.gap
            if too_early or too_late:
                self._close(incident)  # the old incident is finished
                incident = None
        if incident is None:
            incident = self._new_incident(host, t)
            self.open[host] = incident
        self._update(incident, alert, t)
        self.changed[incident['incident_id']] = incident
        return incident

    def close_idle(self):
        '''Close incidents that got no alert for a long time (by the clock).'''
        now = time.time()
        for host, incident in list(self.open.items()):
            if now - incident['last_seen_wall'] > self.gap:
                self._close(incident)

    def pop_changed(self):
        '''Give all incidents that changed since the last call.'''
        result = list(self.changed.values())
        self.changed = {}
        return result

    def to_document(self, incident):
        '''Make a clean dict that can be saved in Elasticsearch and Kafka.'''
        count = incident['alert_count']
        return {
            'incident_id': incident['incident_id'],
            'host': incident['host'],
            'start_time': schema.to_iso(incident['start']),
            'end_time': schema.to_iso(incident['end']),
            'duration_seconds': int(incident['end'] - incident['start']),
            'alert_count': count,
            'sources': sorted(incident['sources']),
            'labels': sorted(incident['labels']),
            'datasets': sorted(incident['datasets']),
            'families': sorted(incident['families']),
            'alert_ids': incident['alert_ids'],
            'max_score': round(incident['max_score'], 3),
            'avg_score': round(incident['score_sum'] / count, 3) if count else 0.0,
            'status': incident['status'],
        }

    # ---- inner helpers ----

    def _new_incident(self, host, t):
        return {
            'incident_id': 'inc-' + uuid.uuid4().hex[:10],
            'host': host,
            'start': t,
            'end': t,
            'alert_ids': [],
            'sources': set(),
            'labels': set(),
            'datasets': set(),
            'families': set(),
            'alert_count': 0,
            'score_sum': 0.0,
            'max_score': 0.0,
            'max_base_points': 0,
            'status': 'open',
            'last_seen_wall': time.time(),
        }

    def _update(self, incident, alert, t):
        incident['start'] = min(incident['start'], t)
        incident['end'] = max(incident['end'], t)
        incident['alert_count'] += 1
        if len(incident['alert_ids']) < MAX_IDS_PER_INCIDENT:
            incident['alert_ids'].append(alert['alert_id'])
        incident['sources'].add(alert['source_stage'])
        incident['labels'].add(alert['label'])
        incident['datasets'].add(alert['dataset'])
        incident['families'].add(alert.get('attack_family', 'other'))
        incident['score_sum'] += float(alert['score'])
        incident['max_score'] = max(incident['max_score'], float(alert['score']))
        incident['max_base_points'] = max(incident['max_base_points'],
                                          int(alert.get('base_points', 0)))
        incident['last_seen_wall'] = time.time()

    def _close(self, incident):
        incident['status'] = 'closed'
        self.changed[incident['incident_id']] = incident
        if self.open.get(incident['host']) is incident:
            del self.open[incident['host']]