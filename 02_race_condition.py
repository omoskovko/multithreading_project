"""
02_race_condition.py — Race Condition and Lock
==============================================
What you will learn:
    - What a race condition is and why it's dangerous
    - threading.Lock — basic locking
    - threading.RLock — reentrant locking
    - context manager (with lock)
"""

import threading
import time


# ──────────────────────────────────────────
# 1. PROBLEM: Race Condition
# ──────────────────────────────────────────
class UnsafeBankAccount:
    def __init__(self, balance: float):
        self.balance = balance

    def deposit(self, amount: float):
        # BUG: between read and write another thread can change balance
        current = self.balance
        time.sleep(0.0001)  # simulate delay (enough to trigger the bug)
        self.balance = current + amount

    def withdraw(self, amount: float):
        current = self.balance
        time.sleep(0.0001)
        self.balance = current - amount


def demo_race_condition():
    print("=== 1. Race Condition (DANGEROUS!) ===")
    account = UnsafeBankAccount(1000)

    def make_deposits():
        for _ in range(100):
            account.deposit(10)

    def make_withdrawals():
        for _ in range(100):
            account.withdraw(10)

    threads = [
        threading.Thread(target=make_deposits),
        threading.Thread(target=make_deposits),
        threading.Thread(target=make_withdrawals),
        threading.Thread(target=make_withdrawals),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # We expect 1000, but due to race condition the result is unpredictable
    print(f"  Expected: 1000.0 | Got: {account.balance}")
    if account.balance != 1000.0:
        print("  ⚠️  Race condition! Balance is corrupted!")
    else:
        print("  (Got lucky this time, but the bug exists!)")


# ──────────────────────────────────────────
# 2. SOLUTION: threading.Lock
# ──────────────────────────────────────────
class SafeBankAccount:
    def __init__(self, balance: float):
        self.balance = balance
        self._lock = threading.Lock()

    def deposit(self, amount: float):
        with self._lock:  # automatically acquire + release
            current = self.balance
            time.sleep(0.0001)
            self.balance = current + amount

    def withdraw(self, amount: float):
        with self._lock:
            current = self.balance
            time.sleep(0.0001)
            self.balance = current - amount

    def transfer(self, other: "SafeBankAccount", amount: float):
        # Note: acquire in the correct order to avoid deadlock
        with self._lock:
            self.balance -= amount
        with other._lock:
            other.balance += amount


def demo_lock():
    print("\n=== 2. Lock (SAFE) ===")
    account = SafeBankAccount(1000)
    account2 = SafeBankAccount(0)

    def make_deposits():
        for _ in range(100):
            account.deposit(10)

    def make_withdrawals():
        for _ in range(100):
            account.withdraw(10)

    def make_transfers():
        for _ in range(100):
            account.transfer(account2, 10)

    threads = [
        threading.Thread(target=make_deposits),
        threading.Thread(target=make_deposits),
        threading.Thread(target=make_withdrawals),
        threading.Thread(target=make_withdrawals),
        threading.Thread(target=make_transfers),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print(f"  Expected: 1000.0 | Got: {account2.balance}")
    assert account2.balance == 1000.0, "Lock did not work!"
    print("  ✅ Balance is correct!")


# ──────────────────────────────────────────
# 3. RLock — reentrant locking
# ──────────────────────────────────────────
class TreeNode:
    """RLock allows the same thread to acquire the lock multiple times"""

    def __init__(self, value: int):
        self.value = value
        self.children: list["TreeNode"] = []
        self._lock = threading.RLock()  # RLock instead of Lock

    def add_child(self, node: "TreeNode"):
        with self._lock:
            self.children.append(node)

    def add_children_safe(self, nodes: list["TreeNode"]):
        with self._lock:  # first acquisition
            for node in nodes:
                self.add_child(
                    node
                )  # second acquisition by the same thread — OK with RLock!
                # with a regular Lock — DEADLOCK!


def demo_rlock():
    print("\n=== 3. RLock (reentrant lock) ===")
    root = TreeNode(0)
    children = [TreeNode(i) for i in range(1, 5)]

    root.add_children_safe(children)
    print(f"  Added {len(root.children)} child nodes without deadlock ✅")


# ──────────────────────────────────────────
# 4. Deadlock — how NOT to do it
# ──────────────────────────────────────────
def demo_deadlock_example():
    print("\n=== 4. Deadlock (demonstration + prevention) ===")

    lock_a = threading.Lock()
    lock_b = threading.Lock()

    def thread_1_bad():
        with lock_a:
            time.sleep(0.05)
            # Tries to acquire lock_b while thread_2 holds lock_b and waits for lock_a
            if lock_b.acquire(timeout=0.2):
                print("  Thread-1: acquired both locks")
                lock_b.release()
            else:
                print("  Thread-1: ⚠️  Deadlock! Could not acquire lock_b")

    def thread_2_bad():
        with lock_b:
            time.sleep(0.05)
            if lock_a.acquire(timeout=0.2):
                print("  Thread-2: acquired both locks")
                lock_a.release()
            else:
                print("  Thread-2: ⚠️  Deadlock! Could not acquire lock_a")

    t1 = threading.Thread(target=thread_1_bad)
    t2 = threading.Thread(target=thread_2_bad)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    print("\n  Solution: always acquire locks in the same order!")

    def thread_safe(first_lock, second_lock, name):
        with first_lock:  # same order for all threads
            time.sleep(0.05)
            with second_lock:
                print(f"  {name}: ✅ acquired both locks safely")

    t1 = threading.Thread(target=thread_safe, args=(lock_a, lock_b, "Thread-1"))
    t2 = threading.Thread(target=thread_safe, args=(lock_a, lock_b, "Thread-2"))
    t1.start()
    t2.start()
    t1.join()
    t2.join()


# ──────────────────────────────────────────
if __name__ == "__main__":
    demo_race_condition()
    demo_lock()
    demo_rlock()
    demo_deadlock_example()

    print("\n✅ Race Condition and Lock covered! Next: 03_semaphore.py")
