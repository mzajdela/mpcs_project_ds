#this file is used to encode, decode objects for storage in redis
#this code taken from assignment pdf
import dill, codecs

def serialize(obj) -> str:
    return codecs.encode(dill.dumps(obj), "base64").decode()

def deserialize(obj: str):
    return dill.loads(codecs.decode(obj.encode(), "base64"))
