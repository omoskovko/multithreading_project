"""
03_semaphore.py — Semaphore and BoundedSemaphore
================================================
What you will learn:
    - threading.Semaphore — limiting the number of parallel operations
    - threading.BoundedSemaphore — safe Semaphore
    - "Resource pool" pattern (connection pool)
"""

import threading
import time
import random


# ──────────────────────────────────────────
# 1. Basic Semaphore
# ──────────────────────────────────────────
def demo_basic_semaphore():
    print("=== 1. Basic Semaphore ===")

    # Allow a maximum of 3 concurrent operations
    semaphore = threading.Semaphore(3)
    active_count = 0
    lock = threading.Lock()  # for safe update of active_count

    def worker(worker_id: int):
        nonlocal active_count

        print(f"  Worker-{worker_id}: waiting for permission...")
        with semaphore:  # acquire on entry, release on exit
            with lock:
                active_count += 1
                current_active = active_count

            print(f"  Worker-{worker_id}: ▶ started (active: {current_active})")
            time.sleep(random.uniform(0.3, 0.7))
            print(f"  Worker-{worker_id}: ■ finished")

            with lock:
                active_count -= 1

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print("  Maximum 3 threads worked concurrently ✅")


# ──────────────────────────────────────────
# 2. Connection Pool (real-world pattern)
# ──────────────────────────────────────────
class DatabaseConnectionPool:
    """Simulates a database connection pool"""

    def __init__(self, max_connections: int):
        """
        Initialize the connection pool with a maximum number of concurrent connections.

        Args:
            max_connections (int): The maximum number of simultaneous connections allowed.

        Attributes:
            max_connections (int): Stores the upper limit of concurrent connections.
            _semaphore (threading.BoundedSemaphore): Controls access to the connection pool,
                ensuring no more than `max_connections` threads can acquire a connection
                simultaneously.
            _connections (list): A list of available connection IDs, ranging from 0
                to max_connections - 1.
            _lock (threading.Lock): Ensures thread-safe access to shared resources
                like `_connections` and `_stats`.
            _stats (dict): Tracks pool usage statistics:
                - "peak" (int): The highest number of simultaneous connections observed.
                - "total_requests" (int): The total number of connection requests made.
                - "wait_time" (float): The cumulative time threads have spent waiting
                  for a connection.

        Note:
            threading.BoundedSemaphore is preferred over threading.Semaphore because it
            raises a ValueError if release() is called more times than acquire(), preventing
            accidental over-release bugs. In a connection pool, this is critical — releasing
            a connection that was never acquired (e.g., due to a bug or double-release) would
            silently corrupt the pool state with a regular Semaphore by allowing the internal
            counter to exceed max_connections. BoundedSemaphore enforces the invariant that
            the number of releases never exceeds the number of acquires, making it a safer
            choice for resource management scenarios.
        """
        self.max_connections = max_connections
        self._semaphore = threading.BoundedSemaphore(max_connections)
        self._connections = list(range(max_connections))  # connection IDs
        self._lock = threading.Lock()
        self._stats = {"peak": 0, "total_requests": 0, "wait_time": 0.0}

    def get_connection(self):
        """Get a connection from the pool (blocks if all are busy)"""
        start_wait = time.time()
        self._semaphore.acquire()
        wait = time.time() - start_wait

        with self._lock:
            conn_id = self._connections.pop()
            self._stats["total_requests"] += 1
            self._stats["wait_time"] += wait
            available = len(self._connections)
            peak = self.max_connections - available
            self._stats["peak"] = max(self._stats["peak"], peak)

        return conn_id

    def release_connection(self, conn_id: int):
        """Return a connection to the pool"""
        with self._lock:
            self._connections.append(conn_id)
        self._semaphore.release()

    def stats(self) -> dict:
        return {
            "peak_connections": self._stats["peak"],
            "total_requests": self._stats["total_requests"],
            "avg_wait_ms": round(
                self._stats["wait_time"] / max(self._stats["total_requests"], 1) * 1000,
                2,
            ),
        }


def demo_connection_pool():
    print("\n=== 2. Database Connection Pool ===")

    pool = DatabaseConnectionPool(max_connections=3)

    def simulate_query(query_id: int):
        """
        Simulate a database query using a connection from the connection pool.

        This function acquires a connection from the pool, simulates a query
        by sleeping for a random duration, and ensures the connection is
        always returned to the pool after use.

        Args:
            query_id (int): The unique identifier for the query being simulated.

        Notes:
            The `try/finally` block is used here to guarantee that the connection
            is always released back to the pool, regardless of whether the query
            succeeds or raises an exception. Without it, if an error occurred
            during the simulated query, the connection would never be returned
            to the pool, causing a resource leak and potentially deadlocking
            other queries waiting for an available connection.
        """
        conn = pool.get_connection()
        try:
            duration = random.uniform(0.1, 0.4)
            print(f"  Query-{query_id:2d}: using connection #{conn} ({duration:.2f}s)")
            time.sleep(duration)
        finally:
            pool.release_connection(conn)

    threads = [threading.Thread(target=simulate_query, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    stats = pool.stats()
    print(f"\n  📊 Pool statistics:")
    print(
        f"     Peak active connections: {stats['peak_connections']}/{pool.max_connections}"
    )
    print(f"     Total requests:          {stats['total_requests']}")
    print(f"     Average wait time:       {stats['avg_wait_ms']}ms")


# ──────────────────────────────────────────
# 3. Rate Limiter
# ──────────────────────────────────────────
class RateLimiter:
    """Limits the number of operations per time period (token bucket)"""

    def __init__(self, max_per_second: int):
        self._semaphore = threading.BoundedSemaphore(max_per_second)
        self._max = max_per_second
        self._refill_thread = threading.Thread(target=self._refill_tokens, daemon=True)
        self._refill_thread.start()

    def _refill_tokens(self):
        while True:
            time.sleep(1.0)
            for _ in range(self._max):
                try:
                    self._semaphore.release()
                except ValueError:
                    break  # BoundedSemaphore does not allow exceeding the limit

    def acquire(self) -> bool:
        """Returns True if allowed, False if limit exceeded"""
        return self._semaphore.acquire(blocking=False)


def demo_rate_limiter():
    print("\n=== 3. Rate Limiter (3 requests/sec) ===")

    limiter = RateLimiter(max_per_second=3)
    results = {"allowed": 0, "rejected": 0}
    lock = threading.Lock()

    def make_request(req_id: int):
        if limiter.acquire():
            with lock:
                results["allowed"] += 1
            print(f"  Request-{req_id:2d}: ✅ allowed")
        else:
            with lock:
                results["rejected"] += 1
            print(f"  Request-{req_id:2d}: ❌ rejected (limit exceeded)")

    # Send 8 requests almost simultaneously
    threads = [threading.Thread(target=make_request, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print(f"\n  Allowed: {results['allowed']}, Rejected: {results['rejected']}")


# ──────────────────────────────────────────
if __name__ == "__main__":
    demo_basic_semaphore()
    demo_connection_pool()
    demo_rate_limiter()

    print("\n✅ Semaphore mastered! Next: 04_producer_consumer.py")
