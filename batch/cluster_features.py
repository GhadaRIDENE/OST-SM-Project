import itertools
import math
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
from elasticsearch import helpers

from common import config
from common.es_utils import get_es

FAMILIES = ['dos', 'credential_access', 'reconnaissance', 'lateral_movement',
            'command_and_control', 'web_attack', 'anomaly', 'other']
STAGES = ['model_a', 'model_b', 'anomaly_a', 'anomaly_b']
REQUIRED = ['alert_id', 'timestamp', 'day', 'host', 'source_stage', 'label',
            'score', 'hour', 'attack_family', 'src_ip_type', 'dst_ip_type', 'base_points']


def load_alerts(es, days_back=7, max_rows=50000):
    '''Read stored alerts of the last days into a pandas table.'''
    start = (datetime.now(timezone.utc) - timedelta(days=days_back)).strftime('%Y-%m-%d')
    query = {'query': {'range': {'day': {'gte': start}}}}
    hits = helpers.scan(es, index=config.INDEX_ALERTS, query=query)
    rows = [hit['_source'] for hit in itertools.islice(hits, max_rows)]
    df = pd.DataFrame(rows)
    for column in REQUIRED:
        if column not in df.columns:
            df[column] = np.nan
    return df


def make_features(df):
    '''Turn alerts into numbers. One row of numbers per alert.'''
    features = pd.DataFrame(index=df.index)
    features['score'] = df['score'].astype(float)
    features['base_points'] = df['base_points'].astype(float) / 100.0
    hours = df['hour'].astype(float)
    features['hour_sin'] = np.sin(2 * math.pi * hours / 24.0)
    features['hour_cos'] = np.cos(2 * math.pi * hours / 24.0)
    features['src_public'] = (df['src_ip_type'] == 'public').astype(float)
    features['dst_public'] = (df['dst_ip_type'] == 'public').astype(float)
    for family in FAMILIES:
        features['family_' + family] = (df['attack_family'] == family).astype(float)
    for stage in STAGES:
        features['stage_' + stage] = (df['source_stage'] == stage).astype(float)
    return features


if __name__ == '__main__':
    es = get_es()
    df = load_alerts(es)
    print('alerts loaded:', len(df))
    df = df.dropna(subset=REQUIRED).reset_index(drop=True)
    print('alerts usable:', len(df))
    features = make_features(df)
    print('feature table:', features.shape[0], 'rows,', features.shape[1], 'columns')
    print(features.describe().T[['mean', 'std', 'min', 'max']].round(2))
    print()
    print(features.head(5).round(2).T)