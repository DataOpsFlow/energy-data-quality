import logging
import time
from contextlib import contextmanager


def get_logger():
    # "airflow.task" is the logger whose output lands in the task log in the UI
    return logging.getLogger("airflow.task")


@contextmanager
def step(log, label, **ctx):
    """Log START / DONE (with duration) / FAILED (with traceback) around a step."""
    extra = f" {ctx}" if ctx else ""
    t0 = time.perf_counter()
    log.info("▶ START  %s%s", label, extra)
    try:
        yield
    except Exception:
        log.error("✖ FAILED %s after %.2fs", label,
                  time.perf_counter() - t0, exc_info=True)
        raise
    else:
        log.info("✔ DONE   %s in %.2fs", label, time.perf_counter() - t0)
