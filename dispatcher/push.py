import redis
import zmq
import zmq.utils.jsonapi
import time
from common.redis_support import get_task, update_status, save_task_result
from common.data_formatting import CurrStatus
from common.encode import serialize, deserialize


def run_push_dispatcher(task_port=5556, result_port=None):
    """
    Push dispatcher:
    Uses ROUTER socket to communicate with DEALER workers
    Handles worker registration, task distribution, and result collection
    """

    r = redis.Redis(host="localhost", port=6379, decode_responses=True)

    ctx = zmq.Context()

    # Single ROUTER socket for bidirectional communication with workers
    socket = ctx.socket(zmq.ROUTER)
    socket.bind(f"tcp://*:{task_port}")

    print(f"Push dispatcher: ROUTER socket listening on {task_port}")
    pubsub = r.pubsub()
    pubsub.subscribe("tasks")

    pending_tasks: list[str] = []
    existingTasks: dict[str, float] = {}
    
    # Worker tracking system
    workers: dict[bytes, dict] = {}  # worker_id -> {status, last_heartbeat, tasks_assigned}
    
    TASK_TIMEOUT = 2.0
    HEARTBEAT_TIMEOUT = 1.0  # Workers must heartbeat within 1 second
    while True:
        #read new tasks from redis
        msg = pubsub.get_message()
        
        #check for new tasks
        if msg and msg["type"] == "message":
            task_id = msg["data"]
            pending_tasks.append(task_id)
            print(f"push dispatcher queued task {task_id}")

        #send tasks to workers (only if we have available workers)
        available_worker_ids = [wid for wid, info in workers.items() if info["status"] == "AVAILABLE"]
        
        if pending_tasks and available_worker_ids:
            task_id = pending_tasks.pop(0)
            task_obj = get_task(task_id)

            # send task if exists and we have available workers
            if task_obj:
                worker_id = available_worker_ids[0]  # Get next available worker
                existingTasks[task_id] = time.time()
                update_status(task_id, CurrStatus.RUNNING)
                
                # Mark worker as busy
                workers[worker_id]["status"] = "BUSY"
                workers[worker_id]["tasks_assigned"] += 1

                # ROUTER socket requires [worker_id, message] format
                socket.send_multipart([
                    worker_id,
                    b'',  # Empty delimiter frame
                    zmq.utils.jsonapi.dumps({
                        "type": "TASK",
                        "task_id": task_id,
                        "fn_payload": task_obj["fn_payload"],
                        "args": task_obj["param_payload"]
                    })
                ])
                print(f"push dispatcher pushed task {task_id} to worker {worker_id.decode()}")

        #receive messages from workers (results, registration, heartbeats)
        if socket.poll(timeout=10):
            # ROUTER socket receives frames from DEALER
            frames = socket.recv_multipart()
            worker_id = frames[0]
            
            # Handle different frame formats (with or without empty delimiter)
            if len(frames) >= 3:
                message_data = frames[2]  # [worker_id, empty_frame, message]
            elif len(frames) >= 2:
                message_data = frames[1]  # [worker_id, message]
            else:
                print(f"push dispatcher received malformed message from {worker_id.decode()}: {len(frames)} frames")
                continue
            
            try:
                worker_msg = zmq.utils.jsonapi.loads(message_data.decode('utf-8'))
                
                if worker_msg.get("type") == "RESULT":
                    task_id = worker_msg.get("task_id")
                    
                    if not task_id:
                        print(f"push dispatcher error: RESULT message missing task_id from worker {worker_id.decode()}")
                        continue
                    
                    # process result
                    if worker_msg.get("error"):
                        save_task_result(task_id, worker_msg["error"])
                        update_status(task_id, CurrStatus.FAILED)
                    else:
                        save_task_result(task_id, worker_msg["result"])
                        update_status(task_id, CurrStatus.COMPLETE)
                    
                    existingTasks.pop(task_id, None)
                    print(f"push dispatcher stored result for {task_id}")
                    
                    # Worker is now available again
                    if worker_id in workers:
                        workers[worker_id]["status"] = "AVAILABLE"
                        workers[worker_id]["last_heartbeat"] = time.time()
                    
                elif worker_msg.get("type") == "REGISTER":
                    # Register new worker
                    workers[worker_id] = {
                        "status": "AVAILABLE",
                        "last_heartbeat": time.time(),
                        "tasks_assigned": 0,
                        "registration_time": time.time()
                    }
                    print(f"push dispatcher registered worker {worker_id.decode()}")
                    
                elif worker_msg.get("type") == "HEARTBEAT":
                    # Update heartbeat timestamp
                    if worker_id in workers:
                        workers[worker_id]["last_heartbeat"] = time.time()
                        # If worker was dead, mark as available again
                        if workers[worker_id]["status"] == "DEAD":
                            workers[worker_id]["status"] = "AVAILABLE"
                            print(f"push dispatcher worker {worker_id.decode()} recovered")
                    else:
                        # Heartbeat from unregistered worker - register it
                        workers[worker_id] = {
                            "status": "AVAILABLE",
                            "last_heartbeat": time.time(),
                            "tasks_assigned": 0,
                            "registration_time": time.time()
                        }
                        print(f"push dispatcher auto-registered worker {worker_id.decode()} from heartbeat")
                    
            except Exception as e:
                print(f"push dispatcher error parsing message from {worker_id.decode()}: {e}")
        
        # Check for dead workers (missed heartbeats)
        current_time = time.time()
        dead_workers = []
        for worker_id, info in workers.items():
            if current_time - info["last_heartbeat"] > HEARTBEAT_TIMEOUT:
                if info["status"] != "DEAD":
                    dead_workers.append(worker_id)
                    
        for worker_id in dead_workers:
            workers[worker_id]["status"] = "DEAD"
            print(f"push dispatcher marked worker {worker_id.decode()} as DEAD (missed heartbeat)")
        
        # Check for expired tasks
        expired_tasks = []
        for task_id, start_time in existingTasks.items():
            if time.time() - start_time > TASK_TIMEOUT:
                expired_tasks.append(task_id)
        for task_id in expired_tasks:
            task_obj = get_task(task_id)
            if task_obj and task_obj["status"] == CurrStatus.RUNNING:
                update_status(task_id, CurrStatus.FAILED)
                print(f"push dispatcher marked task {task_id} as FAILED due to timeout")
            existingTasks.pop(task_id, None)
        time.sleep(0.05)
