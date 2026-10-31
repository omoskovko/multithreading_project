"""
01_basics.py — Python Multithreading Fundamentals
===================================================
What you will learn:
    - Create threads (Thread)
    - Start and wait for completion (start / join)
    - Pass arguments to a thread
    - Use thread as a class
    - Daemon threads
"""

import threading
import time
from threading import Timer

# ──────────────────────────────────────────
# 1. Simplest thread
# ──────────────────────────────────────────
def simple_task(name: str, delay: float) -> None:
    print(f"[{name}] Starting work...")
    time.sleep(delay)
    print(f"[{name}] Finished work after {delay}s")


def demo_basic():
    """
    Demonstrates basic thread creation and execution using Python's threading module.

    This function creates two threads (Thread-A and Thread-B) that run concurrently,
    showcasing how parallel execution reduces total runtime compared to sequential execution.

    Thread-A is configured to run for 5 seconds and Thread-B for 1 second.
    Running sequentially would take 6 seconds, but running concurrently takes
    approximately 5 seconds (limited by the longest-running thread).

    Why join() is needed:
        Without join(), the main thread would continue executing immediately after
        calling start(), potentially reaching the elapsed time calculation before
        the worker threads complete. This would result in an incorrect (near-zero)
        elapsed time measurement.

        join() acts as a synchronization barrier:
            - t1.join() blocks the main thread until Thread-A finishes (5s)
            - t2.join() blocks the main thread until Thread-B finishes (already done by this point)

        This ensures the elapsed time is measured only after BOTH threads
        have completed their work, giving an accurate measurement of the
        total concurrent execution time.

    Returns:
        None

    Prints:
        - Section header
        - Output from each thread during execution
        - Total elapsed time for both threads to complete
    """
    print("\n=== 1. Basic threads ===")

    t1 = threading.Thread(target=simple_task, args=("Thread-A", 5))
    t2 = threading.Thread(target=simple_task, args=("Thread-B", 1))

    start = time.time()

    t1.start()
    t2.start()

    # join() blocks the main thread until t1 and t2 complete
    t1.join()
    t2.join()

    elapsed = time.time() - start
    print(f"Completed in {elapsed:.2f}s (sequentially would take 6s)")


# ──────────────────────────────────────────
# 2. Thread as class (Thread subclass)
# ──────────────────────────────────────────
class WorkerThread(threading.Thread):
    def __init__(self, worker_id: int, tasks: list):
        super().__init__(name=f"Worker-{worker_id}")
        self.worker_id = worker_id
        self.tasks = tasks
        self.results = []

    def run(self):
        """run() is called when start() is invoked"""
        for task in self.tasks:
            time.sleep(0.1)  # simulate work
            result = task ** 2
            self.results.append(result)
            print(f"  [{self.name}] {task}² = {result}")


def demo_thread_class():
    print("\n=== 2. Thread as class ===")

    w1 = WorkerThread(1, [1, 2, 3])
    w2 = WorkerThread(2, [4, 5, 6])

    w1.start()
    w2.start()

    w1.join()
    w2.join()

    print(f"  Results from Worker-1: {w1.results}")
    print(f"  Results from Worker-2: {w2.results}")


# ──────────────────────────────────────────
# 3. Daemon threads
# ──────────────────────────────────────────
def background_monitor():
    """Daemon thread — terminates automatically when main thread exits"""
    i = 0
    while True:
        print(f"  [Monitor{i}] System is running...")
        i += 1
        time.sleep(0.5)


def demo_daemon():
    """
    Demonstrates the behavior of a daemon thread in Python.

    A daemon thread is a background thread that automatically terminates
    when the main program (and all non-daemon threads) finish execution.
    This is in contrast to non-daemon (regular) threads, which keep the
    program alive until they complete their own execution.

    In this demo:
        - A background monitor thread is created and marked as daemon=True.
        - The main thread performs 3 steps with 0.5-second intervals.
        - Once the main thread finishes, the daemon thread is killed automatically
          by the Python interpreter, regardless of its current state.

    Why join() is NOT needed for daemon threads:
        - join() is used to block the calling thread until the target thread
          finishes. It is typically used to ensure a thread completes its work
          before the program exits.
        - For daemon threads, the whole point is to let them run silently in
          the background and die automatically when the main program exits.
        - Calling join() on a daemon thread would defeat its purpose, as it
          would force the main thread to wait for the daemon to finish,
          effectively making it behave like a non-daemon thread.
        - The Python interpreter handles daemon thread cleanup at exit,
          so no explicit synchronization is required.

    Note:
        If join() were called on the daemon thread (monitor.join()), the main
        thread would block and wait for background_monitor() to finish,
        which may never happen if it runs an infinite loop.
    """
    print("\n=== 3. Daemon thread ===")

    monitor = threading.Thread(target=background_monitor, daemon=True)
    monitor.start()
    test_timer = Timer(5, lambda: print("Timer is stated in 5 secconds"))
    test_timer.start()

    # Main thread works for 1.5 seconds
    for i in range(3):
        time.sleep(0.5)
        print(f"  [Main] Step {i + 1}/3")

    print("  [Main] Finishing. Daemon will stop automatically.")
    # monitor.join() — NOT needed for daemon


# ──────────────────────────────────────────
# 4. Useful thread properties
# ──────────────────────────────────────────
def demo_thread_info():
    """
    Demonstrates how to retrieve and display information about threads in Python
    using the `threading` module.

    This function spawns 3 named threads, each of which prints its own metadata
    (name, id, daemon status) and sleeps for 1 second. The main thread waits for
    all spawned threads to finish using `join()`.

    After all threads complete:
        - `threading.active_count()` is called to display the number of currently
          alive threads. It returns **2** here because:
            1. The **main thread** is still running (it is always alive for the
               duration of the program).
            2. **One additional background thread** is created internally by
               the `threading` module (e.g., the `_DummyThread` or the
               `threading._MainThread` management thread, depending on the
               Python version/environment).
          The 3 worker threads have already finished (joined), so they are no
          longer counted as active.
        - `threading.main_thread().name` prints the name of the main thread,
          typically `"MainThread"`.

    Args:
        None

    Returns:
        None
    """
    print("\n=== 4. Thread information ===")

    def worker():
        current = threading.current_thread()
        print(f"  Thread: name={current.name!r}, id={current.ident}, daemon={current.daemon}")
        time.sleep(1)

    threads = []
    for i in range(3):
        t = threading.Thread(target=worker, name=f"My-Thread-{i}")
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    print(f"  Active threads now: {threading.active_count()}")
    print(f"  Main thread: {threading.main_thread().name}")


# ──────────────────────────────────────────
if __name__ == "__main__":
    demo_basic()
    demo_thread_class()
    demo_daemon()
    demo_thread_info()

    print("\n✅ Fundamentals learned! Next: 02_race_condition.py")
