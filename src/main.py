import os
import asyncio
from hivemind.core.agent import Agent
from hivemind.core.swarm import Swarm
from hivemind.protocols.scraping import ScrapeProtocol

# Initialize the Hivemind agent
agent = Agent()

# Create a new scraping swarm
scrape_swarm = Swarm(agent, ScrapeProtocol)

# Add worker agents to the swarm
async def recruit_workers():
    for _ in range(100):
        worker = Agent()
        await scrape_swarm.add_worker(worker)

asyncio.create_task(recruit_workers())

# Start the scraping process
async def start_scraping():
    await scrape_swarm.start()
    await scrape_swarm.wait_until_complete()

asyncio.create_task(start_scraping())

# Keep the main thread alive
asyncio.get_event_loop().run_forever()