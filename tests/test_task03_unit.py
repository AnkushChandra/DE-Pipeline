import time
import importlib

def test_throttle_waits(monkeypatch):
    """
    Works whether your throttle uses:
      - PER_HOST_DELAY (threaded version), or
      - SLEEP_BETWEEN_REQUESTS (sequential version)

    Adjust the module name below if needed.
    """
    # If your file is src/tasks/task3.py:
    t3 = importlib.import_module("src.tasks.task3")

    # Pick whichever throttle knob exists
    if hasattr(t3, "PER_HOST_DELAY"):
        monkeypatch.setattr(t3, "PER_HOST_DELAY", 0.2, raising=True)
    elif hasattr(t3, "SLEEP_BETWEEN_REQUESTS"):
        monkeypatch.setattr(t3, "SLEEP_BETWEEN_REQUESTS", 0.2, raising=True)
    else:
        raise AssertionError("No known throttle constant found (PER_HOST_DELAY or SLEEP_BETWEEN_REQUESTS).")

    if not hasattr(t3, "throttle"):
        raise AssertionError("task3 module has no throttle(url) function to test.")

    start = time.time()
    t3.throttle("https://docs.snowflake.com/en/")
    t3.throttle("https://docs.snowflake.com/en/again")
    elapsed = time.time() - start

    assert elapsed >= 0.15
