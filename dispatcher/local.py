import redis
from multiprocessing import Pool
from common.encode import deserialize, serialize
from common.redis_support import get_task, update_status, save_task_result
from common.data_formatting import CurrStatus
import multiprocessing

r = redis.Redis(host="localhost", port=6379, decode_responses=True)

def run_function(task_id: str, fn_payload: str, param_payload: str):
    """
    Runs in a separate worker process.
    Returns tuple of (task_id, status, serialized_result)
    """
    try:
        #deserialize function + args
        fn = deserialize(fn_payload)
        args = deserialize(param_payload)

        #execute function
        result = fn(*args)

        return task_id, CurrStatus.COMPLETE, serialize(result)

    except Exception as e:
        #error has occured
        return task_id, CurrStatus.FAILED, serialize(e)


def handle_result(result_tuple):
    """
    Runs in main process after worker finishes.
    Updates Redis with result + new status.
    """
    task_id, status, result_payload = result_tuple

    save_task_result(task_id, result_payload)
    update_status(task_id, status)


def run_local_dispatcher(num_workers: int = 4):
    """
    Main local dispatcher loop.
    Listens to Redis tasks channel for new task_ids.
    Dispatches tasks to multiprocessing pool.
    """
    print(f"local dispatcher starting with {num_workers} worker processes")

    #worker processes
    pool = Pool(processes=num_workers)

    #connect to redis pub/sub channel
    pubsub = r.pubsub()
    pubsub.subscribe("tasks")

    print("local dispatcher subscribed to task channel")
    print("local dispatcher waiting for tasks...")

    #continue listening for new task_ids
    for message in pubsub.listen():
        if message["type"] != "message":
            continue

        task_id = message["data"]
        print(f"local dispatcher received task_id: {task_id}")

        #get full task from Redis
        task_obj = get_task(task_id)
        if task_obj is None:
            print(f"local dispatcher error: task {task_id} not found in Redis")
            continue

        #mark as currently running
        update_status(task_id, CurrStatus.RUNNING)

        #send to worker process
        pool.apply_async(run_function, args=(task_id, task_obj["fn_payload"], 
                        task_obj["param_payload"]), callback = handle_result)

        print(f"local dispatcher dispatched task id {task_id}")


if __name__ == "__main__":
    multiprocessing.set_start_method("spawn", force=True)
    run_local_dispatcher()