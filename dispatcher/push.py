import redis
import zmq
import zmq.utils.jsonapi
import time
from common.redis_support import get_task, update_status, save_task_result
from common.data_formatting import CurrStatus
from common.encode import serialize, deserialize

#Made some significant changes here per the assignment asking for the push worker to use the ZMQ DEALER/ROUTER pattern
def run_push_dispatcher(task_port=5556, result_port=None):
    '''
    Push dispatcher:
    Pushes tasks to workers
    Receives results from workers
    Tracks worker registration and heartbeats
    '''
    r = redis.Redis(host="localhost", port=6379, decode_responses=True)
    ctx = zmq.Context()
    
    socket = ctx.socket(zmq.ROUTER)
    socket.bind(f"tcp://*:{task_port}")
    
    print(f"Push dispatcher: ROUTER socket listening on {task_port}")
    
    #subscribe to channel
    pubsub = r.pubsub()
    pubsub.subscribe("tasks")
    
    pending_tasks: list[str] = []
    existingTasks: dict[str, float] = {}
    workers: dict[bytes, dict] = {}
    
    TASK_TIMEOUT = 0.5
    HEARTBEAT_TIMEOUT = 0.2
    while True:
        
        #check for new tasks
        msg = pubsub.get_message()
        
        if msg and msg["type"] == "message":
            task_id = msg["data"]
            pending_tasks.append(task_id)
            print(f"push dispatcher queued task {task_id}")

        #send tasks to available workers
        available_worker_ids = [wid for wid, info in workers.items() if info["status"] == "AVAILABLE"]
        
        if pending_tasks and available_worker_ids:
            task_id = pending_tasks.pop(0)
            task_obj = get_task(task_id)

            if task_obj:
                worker_id = available_worker_ids[0]
                existingTasks[task_id] = time.time()
                update_status(task_id, CurrStatus.RUNNING)
                
                workers[worker_id]["status"] = "BUSY"
                workers[worker_id]["tasks_assigned"] += 1

                socket.send_multipart([
                    worker_id,
                    b'',
                    zmq.utils.jsonapi.dumps({
                        "type": "TASK",
                        "task_id": task_id,
                        "fn_payload": task_obj["fn_payload"],
                        "args": task_obj["param_payload"]
                    })
                ])
                print(f"push dispatcher pushed task {task_id} to worker {worker_id.decode()}")

        #handle messages from workers
        if socket.poll(timeout=2):
            frames = socket.recv_multipart()
            worker_id = frames[0]
            
            if len(frames) >= 3:
                message_data = frames[2]
            elif len(frames) >= 2:
                message_data = frames[1]
            else:
                continue
            
            worker_msg = zmq.utils.jsonapi.loads(message_data.decode('utf-8'))
            
            #process task results
            if worker_msg.get("type") == "RESULT":
                task_id = worker_msg.get("task_id")
                if not task_id:
                    continue
                
                if worker_msg.get("error"):
                    save_task_result(task_id, worker_msg["error"])
                    update_status(task_id, CurrStatus.FAILED)
                else:
                    save_task_result(task_id, worker_msg["result"])
                    update_status(task_id, CurrStatus.COMPLETE)
                
                existingTasks.pop(task_id, None)
                print(f"push dispatcher stored result for {task_id}")
                
                if worker_id in workers:
                    workers[worker_id]["status"] = "AVAILABLE"
                    workers[worker_id]["last_heartbeat"] = time.time()
                
            #register new workers
            elif worker_msg.get("type") == "REGISTER":
                workers[worker_id] = {
                    "status": "AVAILABLE",
                    "last_heartbeat": time.time(),
                    "tasks_assigned": 0,
                    "registration_time": time.time()
                }
                print(f"push dispatcher registered worker {worker_id.decode()}")
                
            #handle worker heartbeats
            elif worker_msg.get("type") == "HEARTBEAT":
                if worker_id in workers:
                    workers[worker_id]["last_heartbeat"] = time.time()
                    if workers[worker_id]["status"] == "DEAD":
                        workers[worker_id]["status"] = "AVAILABLE"
                        print(f"push dispatcher worker {worker_id.decode()} recovered")
                else:
                    workers[worker_id] = {
                        "status": "AVAILABLE",
                        "last_heartbeat": time.time(),
                        "tasks_assigned": 0,
                        "registration_time": time.time()
                    }
                    print(f"push dispatcher auto-registered worker {worker_id.decode()} from heartbeat")
        
        #check for dead workers
        current_time = time.time()
        for worker_id, info in workers.items():
            if current_time - info["last_heartbeat"] > HEARTBEAT_TIMEOUT and info["status"] != "DEAD":
                workers[worker_id]["status"] = "DEAD"
                print(f"push dispatcher marked worker {worker_id.decode()} as DEAD (missed heartbeat)")
        
        #check for expired tasks
        for task_id, start_time in list(existingTasks.items()):
            if time.time() - start_time > TASK_TIMEOUT:
                task_obj = get_task(task_id)
                if task_obj and task_obj["status"] == CurrStatus.RUNNING:
                    update_status(task_id, CurrStatus.FAILED)
                    print(f"push dispatcher marked task {task_id} as FAILED due to timeout")
                existingTasks.pop(task_id, None)
                
        time.sleep(0.05)
