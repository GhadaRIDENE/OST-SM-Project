from common.es_utils import get_es, index_one

es = get_es()
index_one(es, 'hello-index', {'message': 'saved from python', 'score': 0.8}, doc_id='1')
es.indices.refresh(index='hello-index')  # make it searchable right now
result = es.get(index='hello-index', id='1')
print(result['_source'])
es.indices.delete(index='hello-index')
print('OK, test index deleted')