import argparse
import sys

# importing the dispatcher modes
try:
    from dispatcher.local import run_local_dispatcher
except ImportError:
    # just in case imports break during early development
    run_local_dispatcher = None

try:
    from dispatcher.pull import run_pull_dispatcher
except ImportError:
    run_pull_dispatcher = None

try:
    from dispatcher.push import run_push_dispatcher
except ImportError:
    run_push_dispatcher = None


def main():
    parser = argparse.ArgumentParser(description="FaaS Task Dispatcher")
    
    parser.add_argument("-m", "--mode",
                        choices=["local", "pull", "push"],
                        required=True,
                        help="Dispatcher mode to run (local / pull / push)")
    
    parser.add_argument("-w", "--workers",
                        type=int,
                        default=4,
                        help="Number of worker processes (local mode only)")
    
    parser.add_argument("-p", "--port",
                        type=int,
                        default=5555,
                        help="Port for ZMQ communication (pull/push modes)")

    args = parser.parse_args()

    mode = args.mode

    #start the appropriate dispatcher
    if mode == "local":
        if run_local_dispatcher is None:
            print("Local dispatcher import failed.")
            sys.exit(1)

        print(f"Starting local dispatcher with {args.workers} workers...")
        run_local_dispatcher(num_workers=args.workers)

    elif mode == "pull":
        if run_pull_dispatcher is None:
            print("Pull dispatcher import failed.")
            sys.exit(1)

        print(f"Starting pull dispatcher on port {args.port} ...")
        run_pull_dispatcher(port=args.port)

    elif mode == "push":
        if run_push_dispatcher is None:
            print("Push dispatcher import failed.")
            sys.exit(1)

        print(f"Starting push dispatcher on port {args.port} ...")
        run_push_dispatcher(port=args.port)

    else:
        print("Invalid mode")
        sys.exit(1)


if __name__ == "__main__":
    main()
