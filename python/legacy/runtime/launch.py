from argparse import ArgumentParser
from signal import SIGTERM, signal

from rust_runtime import TaskScope
from rust_runtime.legacy import LegacyRuntime as AIOSKernelRuntime, create_http_server


def main():
    parser = ArgumentParser(description='Launch the AIOS kernel with the legacy HTTP interface')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8000)
    parser.add_argument('--policy', choices=['fifo', 'rr'], default='fifo')
    parser.add_argument('--storage-root', default='root_storage')
    parser.add_argument('--cgroup-root')
    args = parser.parse_args()

    def shutdown(_signal, _frame):
        raise SystemExit(0)

    signal(SIGTERM, shutdown)
    with AIOSKernelRuntime(scheduler_policy=args.policy, storage_root=args.storage_root,
                           cgroup_root=args.cgroup_root, log_mode='console') as kernel:
        with create_http_server(kernel, host=args.host, port=args.port) as server:
            print(f'AIOS Kernel Server listening on http://{args.host}:{server.server_port} (policy={args.policy})',
                  flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass


if __name__ == '__main__':
    main()
