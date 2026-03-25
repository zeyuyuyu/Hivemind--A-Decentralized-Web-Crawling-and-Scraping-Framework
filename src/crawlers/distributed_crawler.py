import redis
import requests
from urllib.parse import urljoin
from bs4 import BeautifulSoup
from typing import Set, Dict, List
import time
import json

class DistributedCrawler:
    def __init__(self, redis_host: str = 'localhost', redis_port: int = 6379):
        """Initialize distributed crawler with Redis backend for coordination."""
        self.redis_client = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
        self.visited_key = 'hivemind:visited_urls'
        self.queue_key = 'hivemind:url_queue'
        self.results_key = 'hivemind:results'

    def add_seed_urls(self, urls: List[str]) -> None:
        """Add initial seed URLs to the crawling queue."""
        for url in urls:
            self.redis_client.lpush(self.queue_key, url)

    def is_visited(self, url: str) -> bool:
        """Check if URL has been visited using Redis SET."""
        return self.redis_client.sismember(self.visited_key, url)

    def mark_visited(self, url: str) -> None:
        """Mark URL as visited in Redis SET."""
        self.redis_client.sadd(self.visited_key, url)

    def extract_links(self, html: str, base_url: str) -> Set[str]:
        """Extract all links from HTML content."""
        soup = BeautifulSoup(html, 'html.parser')
        links = set()
        for a_tag in soup.find_all('a', href=True):
            url = urljoin(base_url, a_tag['href'])
            links.add(url)
        return links

    def process_page(self, url: str) -> Dict:
        """Process a single page and extract relevant data."""
        try:
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            html = response.text
            
            # Extract data using BeautifulSoup
            soup = BeautifulSoup(html, 'html.parser')
            title = soup.title.string if soup.title else ''
            text = ' '.join([p.text for p in soup.find_all('p')])
            
            # Extract new links
            new_links = self.extract_links(html, url)
            
            return {
                'url': url,
                'title': title,
                'text': text,
                'timestamp': time.time(),
                'links': list(new_links)
            }
        except Exception as e:
            return {
                'url': url,
                'error': str(e),
                'timestamp': time.time()
            }

    def crawl(self, batch_size: int = 10, max_retries: int = 3) -> None:
        """Main crawling loop that processes URLs from the Redis queue."""
        while True:
            # Get batch of URLs to process
            urls = []
            for _ in range(batch_size):
                url = self.redis_client.rpop(self.queue_key)
                if not url:
                    break
                urls.append(url)

            if not urls:
                break

            for url in urls:
                if not self.is_visited(url):
                    result = self.process_page(url)
                    
                    # Store results in Redis
                    self.redis_client.hset(
                        self.results_key,
                        url,
                        json.dumps(result)
                    )

                    # Add new URLs to queue
                    if 'links' in result:
                        for link in result['links']:
                            if not self.is_visited(link):
                                self.redis_client.lpush(self.queue_key, link)

                    self.mark_visited(url)

    def get_results(self) -> Dict:
        """Retrieve all crawling results from Redis."""
        results = {}
        for url in self.redis_client.hkeys(self.results_key):
            result_json = self.redis_client.hget(self.results_key, url)
            results[url] = json.loads(result_json)
        return results

    def clear_all(self) -> None:
        """Clear all Redis keys used by the crawler."""
        self.redis_client.delete(self.visited_key)
        self.redis_client.delete(self.queue_key)
        self.redis_client.delete(self.results_key)