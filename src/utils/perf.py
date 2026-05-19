import logging
import time


logger = logging.getLogger("songbox.perf")


def now_ms():
    return time.perf_counter()


def elapsed_ms(start):
    return round((time.perf_counter() - start) * 1000, 1)


def log_perf(event, **fields):
    payload = " ".join(f"{key}={value}" for key, value in fields.items() if value is not None)
    logger.info("event=%s %s", event, payload)
