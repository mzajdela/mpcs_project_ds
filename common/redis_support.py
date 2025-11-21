#for more on redis: seciton 1.3 of project description
import redis, json

r = redis.Redis(host="localhost", port=6379, decode_responses=True)

def store(id, data):
    r.set(f"task:{id}", json.dumps(data))

def receive(id):
    return json.loads(r.get(f"task:{id}"))
