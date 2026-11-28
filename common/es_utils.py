from elasticsearch import Elasticsearch, helpers
from common import config


def get_es():
    return Elasticsearch(config.ES_URL)


def index_one(es, index, doc, doc_id=None):
    '''Save one document. If doc_id is given and already exists, it is replaced.'''
    es.index(index=index, id=doc_id, document=doc)


def bulk_index(es, index, docs, id_field=None):
    '''Save many documents at once (much faster than one by one).'''
    actions = []
    for doc in docs:
        action = {'_index': index, '_source': doc}
        if id_field and id_field in doc:
            action['_id'] = doc[id_field]
        actions.append(action)
    if actions:
        helpers.bulk(es, actions)