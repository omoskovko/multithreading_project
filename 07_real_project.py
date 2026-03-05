"""
07_real_project.py — Real Project: Parallel Web Scraper (simulation)
=========================================================================
Combining all concepts:
    ✅ ThreadPoolExecutor — worker pool
    ✅ Queue — URL queue for processing
    ✅ Lock — shared state protection
    ✅ Event — graceful shutdown
    ✅ Semaphore — limiting parallel requests
    ✅ Condition — notifications about new results

Simulates loading and processing web pages without real HTTP requests.
"""

import threading
import queue
import time
import random
import json
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Optional


# ──────────────────────────────────────────
# Data Models
# ──────────────────────────────────────────
@dataclass
class PageResult:
    url: str
    status_code: int
    content_length: int
    load_time_ms: int
    links: list[str] = field(default_factory=list)
    error: Optional[str] = None

    @property
    def success(self) -> bool:
        return self.error is None and self.status_code == 200


@dataclass
class ScraperStats:
    total_fetched: int = 0
    total_errors: int = 0
    total_bytes: int = 0
    total_time_ms: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def update(self, result: PageResult):
        with self._lock:
            if result.success:
                self.total_fetched += 1
                self.total_bytes += result.content_length
                self.total_time_ms += result.load_time_ms
            else:
                self.total_errors += 1

    def report(self) -> str:
        avg_time = self.total_time_ms / max(self.total_fetched, 1)
        return (
            f"Fetched: {self.total_fetched} | "
            f"Errors: {self.total_errors} | "
            f"Traffic: {self.total_bytes / 1024:.1f}KB | "
            f"Avg time: {avg_time:.0f}ms"
        )


# ──────────────────────────────────────────
# HTTP Simulation
# ──────────────────────────────────────────
MOCK_SITE = {
    "/": {"links": ["/about", "/products", "/blog"], "size": 8000},
    "/about": {"links": ["/", "/team"], "size": 4000},
    "/products": {
        "links": ["/products/1", "/products/2", "/products/3"],
        "size": 12000,
    },
    "/products/1": {"links": ["/products", "/cart"], "size": 6000},
    "/products/2": {"links": ["/products", "/cart"], "size": 5500},
    "/products/3": {"links": ["/products"], "size": 7000},
    "/blog": {"links": ["/blog/post-1", "/blog/post-2"], "size": 9000},
    "/blog/post-1": {"links": ["/blog"], "size": 3000},
    "/blog/post-2": {"links": ["/blog"], "size": 3500},
    "/team": {"links": ["/about"], "size": 5000},
    "/cart": {"links": ["/products", "/checkout"], "size": 4500},
    "/checkout": {"links": ["/cart"], "size": 6000, "slow": True},
    "/bad-page": {"error": True},
}


def simulate_fetch(url: str) -> PageResult:
    """Simulates an HTTP GET request"""
    path = url.split("example.com")[-1] or "/"
    page_data = MOCK_SITE.get(path, {"size": 2000, "links": []})

    # Simulate network delay
    base_delay = 0.1
    if page_data.get("slow"):
        base_delay = 0.4
    delay = random.uniform(base_delay, base_delay + 0.2)
    time.sleep(delay)

    if page_data.get("error") or random.random() < 0.05:  # 5% random errors
        return PageResult(
            url=url,
            status_code=500,
            content_length=0,
            load_time_ms=int(delay * 1000),
            error="Internal Server Error",
        )

    links = [f"https://example.com{link}" for link in page_data.get("links", [])]
    return PageResult(
        url=url,
        status_code=200,
        content_length=page_data.get("size", 2000) + random.randint(-500, 500),
        load_time_ms=int(delay * 1000),
        links=links,
    )


# ──────────────────────────────────────────
# Parallel Scraper
# ──────────────────────────────────────────
class ParallelScraper:
    def __init__(
        self,
        max_workers: int = 4,
        max_concurrent_requests: int = 3,
        max_pages: int = 20,
    ):
        self.max_workers = max_workers
        self.max_pages = max_pages

        # URL queue for processing
        self.url_queue: queue.Queue = queue.Queue()

        # Set of visited URLs (protected by lock)
        self.visited: set[str] = set()
        self.visited_lock = threading.Lock()

        # Results
        self.results: list[PageResult] = []
        self.results_lock = threading.Lock()
        self.results_condition = threading.Condition(self.results_lock)

        # Semaphore to limit parallel requests
        self.request_semaphore = threading.Semaphore(max_concurrent_requests)

        # Statistics
        self.stats = ScraperStats()

        # Shutdown signal
        self.stop_event = threading.Event()

        # Active task counter
        self.active_tasks = 0
        self.active_lock = threading.Lock()

    def _should_visit(self, url: str) -> bool:
        with self.visited_lock:
            if url in self.visited:
                return False
            if len(self.visited) >= self.max_pages:
                return False
            self.visited.add(url)
            return True

    def _fetch_page(self, url: str) -> Optional[PageResult]:
        with self.request_semaphore:  # limit parallel requests
            if self.stop_event.is_set():
                return None
            return simulate_fetch(url)

    def _worker(self):
        while not self.stop_event.is_set():
            try:
                url = self.url_queue.get(timeout=0.5)
            except queue.Empty:
                # If queue is empty and no active tasks — stop
                with self.active_lock:
                    if self.active_tasks == 0 and self.url_queue.empty():
                        break
                continue

            with self.active_lock:
                self.active_tasks += 1

            try:
                result = self._fetch_page(url)
                if result:
                    self.stats.update(result)

                    # Save result and notify readers
                    with self.results_condition:
                        self.results.append(result)
                        self.results_condition.notify_all()

                    # Add new links to the queue
                    if result.success:
                        for link in result.links:
                            if self._should_visit(link):
                                self.url_queue.put(link)

                    status = "✅" if result.success else "❌"
                    print(
                        f"  {status} {url.split('example.com')[-1] or '/'} "
                        f"({result.load_time_ms}ms, {result.content_length}b)"
                    )
            finally:
                with self.active_lock:
                    self.active_tasks -= 1
                self.url_queue.task_done()

    def _progress_monitor(self):
        """Separate thread for displaying progress"""
        while not self.stop_event.is_set():
            time.sleep(1.0)
            with self.visited_lock:
                visited_count = len(self.visited)
            print(
                f"\n  📊 Progress: {visited_count}/{self.max_pages} pages | {self.stats.report()}\n"
            )

    def scrape(self, start_url: str) -> list[PageResult]:
        print(f"  🕷️  Starting scrape from {start_url}")
        print(
            f"  Settings: {self.max_workers} workers, " f"max {self.max_pages} pages\n"
        )

        if self._should_visit(start_url):
            self.url_queue.put(start_url)

        # Start progress monitor
        monitor = threading.Thread(target=self._progress_monitor, daemon=True)
        monitor.start()

        start_time = time.time()

        # ThreadPoolExecutor for workers
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = [executor.submit(self._worker) for _ in range(self.max_workers)]
            for f in as_completed(futures):
                try:
                    f.result()
                except Exception as e:
                    print(f"  Worker error: {e}")

        self.stop_event.set()
        elapsed = time.time() - start_time

        print(f"\n  ✅ Scraping completed in {elapsed:.1f}s")
        return self.results


# ──────────────────────────────────────────
# Entry Point
# ──────────────────────────────────────────
def main():
    print("=" * 60)
    print("  PARALLEL WEB SCRAPER")
    print("=" * 60)

    scraper = ParallelScraper(
        max_workers=4,
        max_concurrent_requests=3,
        max_pages=12,
    )

    results = scraper.scrape("https://example.com/")

    # Summary
    print("\n" + "=" * 60)
    print("  SUMMARY")
    print("=" * 60)
    print(f"  {scraper.stats.report()}")

    successful = [r for r in results if r.success]
    failed = [r for r in results if not r.success]

    if successful:
        slowest = max(successful, key=lambda r: r.load_time_ms)
        largest = max(successful, key=lambda r: r.content_length)
        print(
            f"\n  Slowest: {slowest.url.split('example.com')[-1]} ({slowest.load_time_ms}ms)"
        )
        print(
            f"  Largest: {largest.url.split('example.com')[-1]} ({largest.content_length}b)"
        )

    if failed:
        print(f"\n  Errors ({len(failed)}):")
        for r in failed:
            print(f"    ❌ {r.url.split('example.com')[-1]}: {r.error}")

    # Save results
    output = {
        "stats": {
            "total_fetched": scraper.stats.total_fetched,
            "total_errors": scraper.stats.total_errors,
            "total_bytes": scraper.stats.total_bytes,
        },
        "pages": [
            {
                "url": r.url,
                "status": r.status_code,
                "bytes": r.content_length,
                "ms": r.load_time_ms,
            }
            for r in results
        ],
    }
    with open("scraper_results.json", "w", encoding="utf-8") as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    print("\n  💾 Results saved to scraper_results.json")
    print("\n🎉 Congratulations! You have mastered Python Multithreading!")


if __name__ == "__main__":
    main()
