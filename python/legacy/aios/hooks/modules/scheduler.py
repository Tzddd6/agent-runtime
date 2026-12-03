from rust_runtime.legacy import FIFOScheduler, RRScheduler, fifo_scheduler, rr_scheduler


def fifo_scheduler_nonblock(*args, **kwargs):
    return FIFOScheduler(*args, **kwargs)


def rr_scheduler_nonblock(*args, **kwargs):
    return RRScheduler(*args, **kwargs)
