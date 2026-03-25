import os
import time
import random
import multiprocessing as mp
from typing import Callable, Dict, List, Tuple

from .utils import hash_url, split_urls
from .worker import Worker

class TaskScheduler:
    def __init__(self, num_workers: int, task_queue: mp.Queue, result_queue: mp.Queue):
        self.num_workers = num_workers
        self.task_queue = task_queue
        self.result_queue = result_queue
        self.workers = [Worker(task_queue, result_queue) for _ in range(num_workers)]
        self.active_tasks: Dict[str, Tuple[Callable, List[str]]] = {}

    def start(self):
        for worker in self.workers:
            worker.start()

    def schedule_task(self, task_fn: Callable, urls: List[str]):
        task_id = hash_url(','.join(urls))
        self.active_tasks[task_id] = (task_fn, urls)
        for url in urls:
            self.task_queue.put((task_id, url))

    def monitor_tasks(self):
        while True:
            result = self.result_queue.get()
            task_id, url, data = result
            if task_id in self.active_tasks:
                task_fn, urls = self.active_tasks[task_id]
                task_fn(url, data)
                urls.remove(url)
                if not urls:
                    del self.active_tasks[task_id]

def main():
    num_workers = os.cpu_count() or 4
    task_queue = mp.Queue()
    result_queue = mp.Queue()
    scheduler = TaskScheduler(num_workers, task_queue, result_queue)
    scheduler.start()

    # Example usage
    def scrape_website(url, data):
        print(f'Scraped data from {url}: {data}')

    urls = split_urls(['https://example.com', 'https://example.org', 'https://example.net'])
    scheduler.schedule_task(scrape_website, urls)

    try:
        while True:
            scheduler.monitor_tasks()
            time.sleep(1)
    except KeyboardInterrupt:
        for worker in scheduler.workers:
            worker.terminate()
