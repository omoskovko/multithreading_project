"""
04_producer_consumer.py — Queue and Producer-Consumer Pattern
=============================================================
What you will learn:
    - queue.Queue — thread-safe queue
    - Producer-Consumer pattern
    - Queue with priorities (PriorityQueue)
    - Poison pill — graceful worker termination
"""

import threading
import queue
import time
import random
from dataclasses import dataclass, field
from typing import Any


# ──────────────────────────────────────────
# 1. Basic Producer-Consumer
# ──────────────────────────────────────────
def demo_basic_queue():
    print("=== 1. Basic Producer-Consumer ===")

    task_queue = queue.Queue(maxsize=5)  # maxsize limits the buffer
    POISON_PILL = None  # termination signal

    def producer(name: str, count: int):
        """
        Produces tasks and places them into a shared queue for consumption.

        Generates a specified number of tasks with sequential identifiers and enqueues
        them into a thread-safe queue. After all tasks are produced, sends a POISON_PILL
        sentinel value to signal consumers that production is complete.

        Args:
            name (str): The identifier name of the producer, used for logging purposes.
            count (int): The number of tasks to produce and enqueue.

        Behavior:
            - Blocks if the queue is full (respects queue's maxsize).
            - Introduces a random delay between 0.05 and 0.15 seconds between each enqueue
              operation to simulate real-world task generation latency.
            - Sends a POISON_PILL sentinel after all tasks are enqueued to signal
              consumers to stop processing.

        Side Effects:
            - Modifies the shared `task_queue` by adding items.
            - Prints progress information to stdout for each enqueued task and
              upon completion.

        Example:
            >>> producer("Producer-1", 5)
            [Producer-1] enqueued: task-0 (in queue: 1)
            [Producer-1] enqueued: task-1 (in queue: 2)
            ...
            [Producer-1] finished producing
        """
        for i in range(count):
            item = f"task-{i}"
            task_queue.put(item)  # blocks if queue is full
            print(f"  [{name}] enqueued: {item} (in queue: {task_queue.qsize()})")
            time.sleep(random.uniform(0.05, 0.15))
        task_queue.put(POISON_PILL)  # termination signal
        print(f"  [{name}] finished producing")

    def consumer(name: str):
        processed = 0
        while True:
            item = task_queue.get()  # blocks if queue is empty
            if item is POISON_PILL:
                task_queue.put(POISON_PILL)  # pass it on for other consumers
                break
            time.sleep(random.uniform(0.1, 0.2))  # processing
            processed += 1
            print(f"  [{name}] processed: {item}")
            task_queue.task_done()  # signal that task is done

        print(f"  [{name}] processed {processed} tasks")

    producer_thread = threading.Thread(target=producer, args=("Producer", 6))
    consumer_threads = [
        threading.Thread(target=consumer, args=(f"Consumer-{i}",)) for i in range(2)
    ]

    producer_thread.start()
    for t in consumer_threads:
        t.start()

    producer_thread.join()
    for t in consumer_threads:
        t.join()


# ──────────────────────────────────────────
# 2. Priority Queue
# ──────────────────────────────────────────
@dataclass(order=True)
class Task:
    priority: int
    name: str = field(compare=False)
    payload: Any = field(compare=False, default=None)

    def __str__(self):
        priority_label = {1: "🔴 CRITICAL", 2: "🟡 MEDIUM", 3: "🟢 LOW"}
        return f"{priority_label.get(self.priority, str(self.priority))} | {self.name}"


def demo_priority_queue():
    print("\n=== 2. Priority Queue ===")

    pq = queue.PriorityQueue()

    # Add tasks with different priorities (lower = higher priority)
    tasks = [
        Task(3, "Generate report"),
        Task(1, "Critical database error"),
        Task(2, "Send email"),
        Task(1, "Server not responding"),
        Task(3, "Update logs"),
        Task(2, "Cache expired"),
    ]

    for task in tasks:
        pq.put(task)
        print(f"  Added: {task}")

    print("\n  Processing order (by priority):")
    while not pq.empty():
        task = pq.get()
        time.sleep(0.05)
        print(f"  ▶ Processing: {task}")


# ──────────────────────────────────────────
# 3. Pipeline (chain of queues)
# ──────────────────────────────────────────
def demo_pipeline():
    print("\n=== 3. Pipeline (3 processing stages) ===")

    # Three queues between four stages
    raw_queue = queue.Queue()
    processed_queue = queue.Queue()
    output_queue = queue.Queue()
    DONE = "DONE"

    def stage_1_fetch(count: int):
        """Stage 1: 'fetch' data"""
        for i in range(count):
            data = {"id": i, "value": random.randint(1, 100)}
            raw_queue.put(data)
            time.sleep(0.05)
        raw_queue.put(DONE)

    def stage_2_process():
        """Stage 2: process data"""
        while True:
            item = raw_queue.get()
            if item == DONE:
                processed_queue.put(DONE)
                break
            result = {**item, "squared": item["value"] ** 2}
            processed_queue.put(result)
            time.sleep(0.03)

    def stage_3_filter():
        """Stage 3: filter (even ids only)"""
        while True:
            item = processed_queue.get()
            if item == DONE:
                output_queue.put(DONE)
                break
            if item["id"] % 2 == 0:
                output_queue.put(item)

    def stage_4_output():
        """Stage 4: output results"""
        count = 0
        while True:
            item = output_queue.get()
            if item == DONE:
                break
            print(f"  Result: id={item['id']}, {item['value']}² = {item['squared']}")
            count += 1
        print(f"  Total results: {count}")

    threads = [
        threading.Thread(target=stage_1_fetch, args=(6,)),
        threading.Thread(target=stage_2_process),
        threading.Thread(target=stage_3_filter),
        threading.Thread(target=stage_4_output),
    ]

    for t in threads:
        t.start()
    for t in threads:
        t.join()


# ──────────────────────────────────────────
# 4. Queue.join() and task_done()
# ──────────────────────────────────────────
def demo_queue_join():
    print("\n=== 4. Queue.join() — wait for all tasks to complete ===")

    work_queue = queue.Queue()

    def worker():
        while True:
            item = work_queue.get()
            time.sleep(0.1)  # processing
            work_queue.task_done()  # MUST be called!
            print(f"  Worker processed: {item}")
            if item == "stop":
                break

    # Start 3 workers
    workers = [threading.Thread(target=worker, daemon=True) for _ in range(3)]
    for w in workers:
        w.start()

    # Add tasks
    for i in range(9):
        work_queue.put(f"item-{i}")
    for _ in range(3):
        work_queue.put("stop")

    work_queue.join()  # blocks until all task_done() calls are made
    print("  ✅ All tasks processed! (queue.join() triggered)")


# ──────────────────────────────────────────
if __name__ == "__main__":
    demo_basic_queue()
    demo_priority_queue()
    demo_pipeline()
    demo_queue_join()

    print("\n✅ Queue and Producer-Consumer mastered! Next: 05_thread_pool.py")
