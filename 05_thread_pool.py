"""
05_thread_pool.py — ThreadPoolExecutor
=======================================
What you will learn:
    - concurrent.futures.ThreadPoolExecutor
    - submit() and Future objects
    - map() for parallel collection processing
    - as_completed() — handling results as they finish
    - Error handling in threads
"""

import threading
import time
import random
from concurrent.futures import ThreadPoolExecutor, as_completed, Future


# ──────────────────────────────────────────
# 1. Basic ThreadPoolExecutor
# ──────────────────────────────────────────
def slow_square(n: int) -> int:
    time.sleep(random.uniform(0.1, 0.4))
    return n**2


def demo_basic_pool():
    print("=== 1. Basic ThreadPoolExecutor ===")

    numbers = list(range(1, 9))

    # Sequential
    start = time.time()
    sequential = [slow_square(n) for n in numbers]
    seq_time = time.time() - start
    print(f"  Sequential: {sequential} ({seq_time:.2f}s)")

    # Parallel
    start = time.time()
    with ThreadPoolExecutor(max_workers=4) as executor:
        parallel = list(executor.map(slow_square, numbers))
    par_time = time.time() - start
    print(f"  Parallel: {parallel} ({par_time:.2f}s)")
    print(f"  Speedup: {seq_time / par_time:.1f}x ✅")


# ──────────────────────────────────────────
# 2. Future — deferred result
# ──────────────────────────────────────────
def fetch_data(url: str) -> dict:
    """Simulates an HTTP request"""
    delay = random.uniform(0.2, 0.8)
    time.sleep(delay)
    if "bad" in url:
        raise ConnectionError(f"Failed to connect to {url}")
    return {"url": url, "status": 200, "time_ms": int(delay * 1000)}


def demo_futures():
    print("\n=== 2. Future objects ===")

    urls = [
        "https://api.example.com/users",
        "https://api.example.com/products",
        "https://bad.server.com/data",  # will raise an error
        "https://api.example.com/orders",
    ]

    with ThreadPoolExecutor(max_workers=4) as executor:
        # submit() returns a Future immediately (does not wait for execution)
        future_to_url: dict[Future, str] = {
            executor.submit(fetch_data, url): url for url in urls
        }

        print("  All requests sent, waiting for results...\n")

        # as_completed() returns futures in order of completion
        for future in as_completed(future_to_url):
            url = future_to_url[future]
            try:
                result = future.result()
                print(f"  ✅ {url}")
                print(f"     → status {result['status']}, time {result['time_ms']}ms")
            except Exception as e:
                print(f"  ❌ {url}")
                print(f"     → error: {e}")


# ──────────────────────────────────────────
# 3. Callbacks and Future state
# ──────────────────────────────────────────
def demo_future_states():
    print("\n=== 3. Future state and callbacks ===")

    def long_task(name: str, duration: float) -> str:
        time.sleep(duration)
        return f"{name} completed!"

    with ThreadPoolExecutor(max_workers=2) as executor:
        future = executor.submit(long_task, "Task A", 0.3)

        # Add callback — called when the future finishes
        def on_done(f: Future):
            print(f"  [Callback] Received: {f.result()}")

        future.add_done_callback(on_done)

        print(f"  Future running: {future.running()}")
        print(f"  Future done:    {future.done()}")

        time.sleep(0.5)
        print(f"  Future done (after waiting): {future.done()}")


# ──────────────────────────────────────────
# 4. map() with timeout
# ──────────────────────────────────────────
def risky_operation(n: int) -> int:
    if n == 5:
        time.sleep(10)  # simulates a hang
    time.sleep(0.1)
    return n * 10


def demo_map_timeout():
    print("\n=== 4. map() with timeout ===")

    with ThreadPoolExecutor(max_workers=3) as executor:
        try:
            results = list(executor.map(risky_operation, range(8), timeout=1.0))
            print(f"  Results: {results}")
        except Exception as e:
            print(f"  ⏱️  Timeout! Some tasks took too long: {e}")
            print("  (Processing continues for tasks that finished in time)")


# ──────────────────────────────────────────
# 5. Nested ThreadPool + progress
# ──────────────────────────────────────────
def process_batch(batch_id: int, items: list[int]) -> dict:
    results = []
    for item in items:
        time.sleep(0.05)
        results.append(item**2)
    return {"batch": batch_id, "results": results, "sum": sum(results)}


def demo_batched_processing():
    print("\n=== 5. Batch processing with progress ===")

    all_data = list(range(1, 25))
    batch_size = 6
    batches = [
        all_data[i : i + batch_size] for i in range(0, len(all_data), batch_size)
    ]

    completed = 0
    lock = threading.Lock()

    def on_batch_done(future: Future):
        nonlocal completed
        with lock:
            completed += 1
            result = future.result()
            print(
                f"  Batch {result['batch']+1}/{len(batches)} ready, sum: {result['sum']}"
            )

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = []
        for i, batch in enumerate(batches):
            f = executor.submit(process_batch, i, batch)
            f.add_done_callback(on_batch_done)
            futures.append(f)

    total = sum(f.result()["sum"] for f in futures)
    print(f"\n  Total processed: {len(all_data)} items, grand total sum: {total}")


# ──────────────────────────────────────────
if __name__ == "__main__":
    demo_basic_pool()
    demo_futures()
    demo_future_states()
    demo_map_timeout()
    demo_batched_processing()

    print("\n✅ ThreadPoolExecutor mastered! Next: 06_event_barrier.py")
