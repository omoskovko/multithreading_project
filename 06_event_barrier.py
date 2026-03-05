"""
06_event_barrier.py — Event, Condition and Barrier
===================================================
What you will learn:
    - threading.Event — signaling between threads
    - threading.Condition — wait/notify pattern
    - threading.Barrier — synchronization of a group of threads
    - threading.Timer — delayed execution
"""

import threading
import time
import random


# ──────────────────────────────────────────
# 1. Event — simple signal between threads
# ──────────────────────────────────────────
def demo_event():
    print("=== 1. threading.Event ===")

    ready_event = threading.Event()
    stop_event = threading.Event()

    def data_producer():
        print("  [Producer] Preparing data...")
        time.sleep(1.0)
        ready_event.set()  # signal that data is ready
        print("  [Producer] Data is ready! (event set)")

        time.sleep(1.5)
        stop_event.set()  # signal completion
        print("  [Producer] Stopping the system (stop event set)")

    def data_consumer(consumer_id: int):
        print(f"  [Consumer-{consumer_id}] Waiting for data...")
        ready_event.wait()  # blocks until event is set()
        print(f"  [Consumer-{consumer_id}] Data received! Starting processing...")

        # Process until stop signal arrives
        count = 0
        while not stop_event.wait(timeout=0.2):  # check every 0.2s
            count += 1

        print(f"  [Consumer-{consumer_id}] Stopping. Completed {count} iterations.")

    threads = [
        threading.Thread(target=data_producer),
        threading.Thread(target=data_consumer, args=(1,)),
        threading.Thread(target=data_consumer, args=(2,)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


# ──────────────────────────────────────────
# 2. Condition — wait/notify
# ──────────────────────────────────────────
class BoundedBuffer:
    """Fixed-size buffer with wait/notify synchronization"""

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.buffer: list = []
        self._condition = threading.Condition()

    def put(self, item):
        with self._condition:
            while len(self.buffer) >= self.capacity:
                print(f"  [Buffer] Full! Producer is waiting...")
                self._condition.wait()  # releases lock and waits

            self.buffer.append(item)
            print(f"  [Buffer] Added {item!r} ({len(self.buffer)}/{self.capacity})")
            self._condition.notify_all()  # wakes up waiting consumers

    def get(self):
        with self._condition:
            while not self.buffer:
                print(f"  [Buffer] Empty! Consumer is waiting...")
                self._condition.wait()

            item = self.buffer.pop(0)
            print(f"  [Buffer] Taken {item!r} ({len(self.buffer)}/{self.capacity})")
            self._condition.notify_all()  # wakes up waiting producers
            return item


def demo_condition():
    print("\n=== 2. Condition (wait/notify) ===")

    buffer = BoundedBuffer(capacity=3)

    def producer():
        items = ["A", "B", "C", "D", "E"]
        for item in items:
            time.sleep(random.uniform(0.05, 0.15))
            buffer.put(item)

    def consumer(name: str, count: int):
        for _ in range(count):
            time.sleep(random.uniform(0.1, 0.3))
            buffer.get()

    t_prod = threading.Thread(target=producer)
    t_cons1 = threading.Thread(target=consumer, args=("C1", 3))
    t_cons2 = threading.Thread(target=consumer, args=("C2", 2))

    t_prod.start()
    t_cons1.start()
    t_cons2.start()

    t_prod.join()
    t_cons1.join()
    t_cons2.join()


# ──────────────────────────────────────────
# 3. Barrier — all threads wait for each other
# ──────────────────────────────────────────
def demo_barrier():
    print("\n=== 3. threading.Barrier ===")

    NUM_WORKERS = 4
    # All threads must reach barrier.wait() before continuing
    barrier = threading.Barrier(NUM_WORKERS)

    def worker(worker_id: int):
        # Phase 1: initialization (varying time)
        init_time = random.uniform(0.1, 0.5)
        time.sleep(init_time)
        print(f"  [Worker-{worker_id}] Initialization complete ({init_time:.2f}s)")

        barrier.wait()  # wait until all are initialized
        print(f"  [Worker-{worker_id}] ✅ All ready! Starting phase 2.")

        # Phase 2: main work
        time.sleep(random.uniform(0.1, 0.3))

        barrier.wait()  # synchronize again
        print(f"  [Worker-{worker_id}] ✅ Phase 2 complete.")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(NUM_WORKERS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print("  All Workers completed both phases synchronously ✅")


# ──────────────────────────────────────────
# 4. Timer — delayed execution
# ──────────────────────────────────────────
def demo_timer():
    print("\n=== 4. threading.Timer ===")

    def delayed_task(message: str):
        print(f"  [Timer] {message}")

    print("  Starting timers...")

    t1 = threading.Timer(0.5, delayed_task, args=("Executed after 0.5s",))
    t2 = threading.Timer(1.0, delayed_task, args=("Executed after 1.0s",))
    t3 = threading.Timer(0.3, delayed_task, args=("Executed after 0.3s",))

    t1.start()
    t2.start()
    t3.start()

    # A timer can be cancelled before it fires
    t4 = threading.Timer(2.0, delayed_task, args=("This will NOT execute",))
    t4.start()
    t4.cancel()
    print("  t4 cancelled!")

    t1.join()
    t2.join()
    t3.join()


# ──────────────────────────────────────────
# 5. Practical example: notification system
# ──────────────────────────────────────────
class EventBus:
    """Simple event bus between threads"""

    def __init__(self):
        self._subscribers: dict[str, list] = {}
        self._lock = threading.Lock()

    def subscribe(self, event_type: str, callback):
        with self._lock:
            self._subscribers.setdefault(event_type, []).append(callback)

    def publish(self, event_type: str, data=None):
        with self._lock:
            callbacks = list(self._subscribers.get(event_type, []))

        for cb in callbacks:
            threading.Thread(target=cb, args=(data,), daemon=True).start()


def demo_event_bus():
    print("\n=== 5. Event Bus (Pub/Sub pattern) ===")

    bus = EventBus()
    results = []
    lock = threading.Lock()

    def on_user_login(data):
        time.sleep(0.05)
        msg = f"Logger: user '{data['name']}' logged in"
        with lock:
            results.append(msg)
        print(f"  {msg}")

    def on_user_login_email(data):
        time.sleep(0.1)
        msg = f"Email: welcome letter → {data['email']}"
        with lock:
            results.append(msg)
        print(f"  {msg}")

    def on_order_placed(data):
        time.sleep(0.05)
        msg = f"Warehouse: order #{data['id']} sent for processing"
        with lock:
            results.append(msg)
        print(f"  {msg}")

    bus.subscribe("user.login", on_user_login)
    bus.subscribe("user.login", on_user_login_email)
    bus.subscribe("order.placed", on_order_placed)

    print("  Publishing events...")
    bus.publish("user.login", {"name": "John", "email": "john@example.com"})
    bus.publish("order.placed", {"id": 42, "total": 1500})

    time.sleep(0.3)
    print(f"  Total events processed: {len(results)}")


# ──────────────────────────────────────────
if __name__ == "__main__":
    demo_event()
    demo_condition()
    demo_barrier()
    demo_timer()
    demo_event_bus()

    print("\n✅ Event, Condition, Barrier mastered! Next: 07_real_project.py")
