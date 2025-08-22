import time
import asyncio
import aiohttp
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from threading import Lock
import os
from dotenv import load_dotenv

load_dotenv()

WATCH_FILE = os.getenv('WATCH_FILE')
CFG_FILE = os.getenv('CFG_FILE')
API_URL = 'https://bible-api.com/data/web/random' # Replace with any text returning api but then you need to change line 26
QUOTE_FETCH_COUNT = 5 # How many quotes to queue up

quotes = []
lock = Lock()

async def fetch_quotes(n=QUOTE_FETCH_COUNT):
    new_quotes = []
    async with aiohttp.ClientSession() as session:
        for _ in range(n):
            try:
                async with session.get(API_URL) as response:
                    data = await response.json()
                    text = data.get('random_verse', {}).get('text', '').strip()
                    if text:
                        safe_text = text.replace("\n", " ").replace("\\n", " ").replace('"', '\"')
                        new_quotes.append(safe_text)
            except Exception as e:
                print("Error fetching quote:", e)
    with lock:
        quotes.extend(new_quotes)
    print(f"Fetched {len(new_quotes)} new quotes")

async def quote_refill_task():
    while True:
        await asyncio.sleep(5)
        with lock:
            need_refill = len(quotes) < 3
        if need_refill:
            print("Refilling quotes list...")
            await fetch_quotes()

def write_cfg(quote_text, key="f9", cfg_name="1"):
    """
    content sets bind for 3 commands.
    1 - "say" puts the quote in chat, 
    "host_writeconfig" writes the file we listen for
    "exec 1" executes the cfg file to update our bind
    """
    content = f'bind "{key}" "say {quote_text}; host_writeconfig; exec {cfg_name}"\n' # Change here if you want a different name for the cfg

    with open(CFG_FILE, 'w', encoding='utf-8') as f:
        f.write(content)
    print(f"Updated cfg with quote: {quote_text}")

class ConfigFileHandler(FileSystemEventHandler):
    def on_modified(self, event):
        if event.src_path.lower() == WATCH_FILE.lower():
            print(f"{WATCH_FILE} modified")
            with lock:
                if quotes:
                    quote = quotes.pop(0)
                    write_cfg(quote)

if __name__ == "__main__":
    import threading
    write_cfg("Y'all need some Jesus!")
    def start_observer():
        event_handler = ConfigFileHandler()
        observer = Observer()
        observer.schedule(event_handler, path=WATCH_FILE.rsplit('\\', 1)[0], recursive=False)
        observer.start()
        print(f"Watching file: {WATCH_FILE}")
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            observer.stop()
        observer.join()

    print("Starting initial quote fetch...")
    loop = asyncio.get_event_loop()
    loop.run_until_complete(fetch_quotes())
    threading.Thread(target=start_observer, daemon=True).start()
    loop.run_until_complete(quote_refill_task())
