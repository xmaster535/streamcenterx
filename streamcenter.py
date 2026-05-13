"""
StreamCenter Scraper - Outputs JSON in specific format
"""

import asyncio
import json
import logging
from datetime import datetime
from typing import Optional

import aiohttp
from selectolax.parser import HTMLParser
from pathlib import Path

# Logger Setup
def get_logger(name):
    logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')
    return logging.getLogger(name)

log = get_logger(__name__)

TAG = "STRMCNTR"
OUTPUT_FILE = Path("streams_output.json")

API_URL = "https://backend.streamcenter.live/api/Parties"

CATEGORIES = {
    4: "Basketball",
    9: "Football",
    13: "Baseball",
    15: "Motor Sport",
    16: "Hockey",
    17: "Fight MMA",
    18: "Boxing",
    20: "WWE",
    21: "Tennis",
}

USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36 Edg/134.0.0.0"
REFERER = "https://streamcenter.xyz"
ORIGIN = "https://streamcenter.xyz"


def generate_streaming_link(video_id: str, name: str = "DlSports") -> dict:
    """Generate streaming link with User-Agent, Referer, Origin in link string"""
    m3u8_url = f"https://mainstreams.pro/hls/{video_id}.m3u8"

    # Concatenate all params with | separator and & for additional params
    link_with_params = f"{m3u8_url}|User-Agent={USER_AGENT}&Referer={REFERER}&Origin={ORIGIN}"

    return {
        "api": "",
        "link": link_with_params,
        "name": name,
        "tokenApi": ""
    }


async def process_event(url: str, url_num: int, log) -> Optional[str]:
    """Process a single event URL and extract video ID"""
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=15) as response:
                if response.status != 200:
                    return None

                content = await response.text()
                soup = HTMLParser(content)
                iframe = soup.css_first("iframe")

                if not iframe or not (iframe_src := iframe.attributes.get("src")):
                    return None

                # Extract video ID from iframe src
                video_id = iframe_src.rsplit("=", 1)[-1] if "=" in iframe_src else iframe_src
                return video_id
    except Exception as e:
        log.warning(f"URL {url_num}) Failed to load url: {e}")
        return None


async def get_events() -> list[dict]:
    """Fetch events from API"""
    events = []

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                API_URL,
                params={"pageNumber": 1, "pageSize": 500},
                timeout=15
            ) as response:
                if response.status != 200:
                    return events

                api_data = await response.json()
    except Exception as e:
        log.error(f"Failed to fetch events: {e}")
        return events

    now = datetime.utcnow()

    for stream_group in api_data:
        category_id = stream_group.get("categoryId")
        name = stream_group.get("gameName")
        iframe = stream_group.get("videoUrl")
        event_time = stream_group.get("beginPartie")

        if not (name and category_id and iframe and event_time):
            continue

        # Parse time
        try:
            event_dt = datetime.fromisoformat(event_time.replace("Z", ""))
        except ValueError:
            event_dt = now

        # Filter today's events only
        if event_dt.date() != now.date():
            continue

        if not (sport := CATEGORIES.get(category_id)):
            continue

        events.append({
            "sport": sport,
            "event": name,
            "link": iframe.split("<")[0],
            "event_time": event_dt
        })

    return events


async def scrape() -> list[dict]:
    """Main scraper function - returns list of stream events in required format"""
    output_streams: list[dict] = []

    log.info('Scraping from "https://streamcenter.xyz"')

    if not (events := await get_events()):
        log.info("No events found")
        return output_streams

    log.info(f"Processing {len(events)} URL(s)")

    # Process URLs concurrently
    semaphore = asyncio.Semaphore(10)

    async def process_with_semaphore(url: str, url_num: int):
        async with semaphore:
            return await process_event(url, url_num, log)

    tasks = []
    for i, ev in enumerate(events, start=1):
        tasks.append(process_with_semaphore(ev["link"], i))

    results = await asyncio.gather(*tasks)

    for ev, video_id in zip(events, results):
        if not video_id:
            continue

        sport = ev["sport"]
        event_name = ev["event"]

        streaming_link = generate_streaming_link(video_id, sport)

        stream_output = {
            "category": "Live Events",
            "categoryLogo": "",
            "date": "",
            "end_date": "",
            "end_time": "",
            "eventLogo": "",
            "eventName": event_name,
            "link_names": ["DlSports"],
            "show_noti": False,
            "streaming_links": [streaming_link],
            "teamAFlag": "",
            "teamAName": "",
            "teamBFlag": "",
            "teamBName": "",
            "time": "",
            "visible": True
        }

        output_streams.append(stream_output)

    log.info(f"Collected {len(output_streams)} event(s)")

    return output_streams


def save_output(streams: list[dict], filepath: Path = OUTPUT_FILE):
    """Save output to JSON file"""
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(streams, f, indent=2, ensure_ascii=False)

    log.info(f"Saved {len(streams)} events to {filepath}")


async def main():
    """Main entry point"""
    streams = await scrape()
    save_output(streams)
    return streams


if __name__ == "__main__":
    asyncio.run(main())
