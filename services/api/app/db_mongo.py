from pymongo import MongoClient
from common.config import MONGO_URI

_client = None

def get_mongo():
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URI)
    return _client["callintel"]
