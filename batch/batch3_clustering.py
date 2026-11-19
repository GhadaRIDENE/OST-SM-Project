import argparse

from elasticsearch import helpers
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score
from sklearn.preprocessing import StandardScaler

from common import config, schema
from common.es_utils import get_es
from batch.cluster_features import load_alerts, make_features, REQUIRED


def choose_k(x, k_min=2, k_max=8):
    '''Try several values of k and keep the one with the best silhouette score.'''
    best_k = None
    best_score = -1.0
    upper = min(k_max, len(x) - 1)
    for k in range(k_min, upper + 1):
        labels = KMeans(n_clusters=k, n_init=10, random_state=42).fit_predict(x)
        if len(set(labels)) < 2:
            continue
        score = silhouette_score(x, labels, sample_size=min(5000, len(x)), random_state=42)
        print('  k =', k, '-> silhouette =', round(score, 3))
        if score > best_score:
            best_k = k
            best_score = score
    return best_k, best_score


def describe_cluster(cluster_id, part):
    '''Make a readable name from what is most common inside the cluster.'''
    family = part['attack_family'].mode().iloc[0]
    stage = part['source_stage'].mode().iloc[0]
    average = float(part['score'].mean())
    if average >= 0.8:
        level = 'strong'
    elif average >= 0.6:
        level = 'medium'
    else:
        level = 'weak'
    return 'C' + str(cluster_id) + ' ' + family + ' via ' + stage + ' (' + level + ' signal)'


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--days-back', type=int, default=7)
    parser.add_argument('--max-rows', type=int, default=50000)
    parser.add_argument('--k', type=int, default=0, help='number of clusters, 0 = choose automatically')
    args = parser.parse_args()

    es = get_es()
    df = load_alerts(es, args.days_back, args.max_rows)
    df = df.dropna(subset=REQUIRED).reset_index(drop=True)
    if len(df) < 30:
        print('Only', len(df), 'usable alerts. At least 30 are needed. Send more alerts and run again.')
        return
    print('alerts to cluster:', len(df))

    x = StandardScaler().fit_transform(make_features(df))
    if args.k:
        k = args.k
    else:
        print('choosing the number of clusters:')
        k, best = choose_k(x)
        print('best k:', k, '(silhouette', round(best, 3), ')')

    df['cluster_id'] = KMeans(n_clusters=k, n_init=10, random_state=42).fit_predict(x)
    names = {}
    for cluster_id in sorted(df['cluster_id'].unique()):
        names[cluster_id] = describe_cluster(cluster_id, df[df['cluster_id'] == cluster_id])
    df['cluster_name'] = df['cluster_id'].map(names)

    print()
    print('RESULT with k =', k)
    for cluster_id, name in names.items():
        part = df[df['cluster_id'] == cluster_id]
        print(name, '| alerts:', len(part), '| average score:', round(float(part['score'].mean()), 2),
              '| hosts:', part['host'].nunique())

    run_at = schema.now_iso()
    actions = []
    for row in df.to_dict('records'):
        doc = {
            'alert_id': row['alert_id'],
            'timestamp': row['timestamp'],
            'day': row['day'],
            'host': row['host'],
            'source_stage': row['source_stage'],
            'label': row['label'],
            'score': float(row['score']),
            'hour': int(row['hour']),
            'cluster_id': int(row['cluster_id']),
            'cluster_name': row['cluster_name'],
            'k': int(k),
            'run_at': run_at,
        }
        actions.append({'_index': config.INDEX_CLUSTERS, '_id': row['alert_id'], '_source': doc})
    helpers.bulk(es, actions)
    es.indices.refresh(index=config.INDEX_CLUSTERS)
    print('saved', len(actions), 'cluster assignments to', config.INDEX_CLUSTERS)


if __name__ == '__main__':
    main()