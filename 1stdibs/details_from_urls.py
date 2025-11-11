import asyncio
import csv
import json
import random
import os
from bs4 import BeautifulSoup
from playwright.async_api import async_playwright, TimeoutError as PlaywrightTimeoutError
from tqdm import tqdm

# --- CONFIG ---
INPUT_CSV = "1stdibs/products_list.csv"
OUTPUT_CSV = "1stdibs/product_details.csv"
FAILED_CSV = "1stdibs/failed_urls.csv"

MAX_RETRIES = 3
CONCURRENT_PAGES = 5
INITIAL_WAIT = 2
RETRY_WAIT = 6

lock = asyncio.Lock()

async def extract_product_details(page, row, retry=False):
    url = row["URL"]
    wait_time = RETRY_WAIT if retry else INITIAL_WAIT

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            await page.goto(url, timeout=60000)
            await page.wait_for_load_state("domcontentloaded", timeout=60000)
            await asyncio.sleep(wait_time + random.uniform(0.3, 0.6))

            content = await page.content()
            soup = BeautifulSoup(content, "html.parser")

            details = {}
            details_container = soup.find(attrs={"data-tn": "pdp-details"}) or soup.find("section", {"data-test": "item-details"})

            if not details_container:
                return None

            # Extract detail pairs
            for li in details_container.find_all("li"):
                try:
                    text = li.get_text(" ", strip=True)
                    if ":" in text:
                        key, val = text.split(":", 1)
                        details[key.strip()] = val.strip()
                    else:
                        details[text.strip()] = ""
                except:
                    continue

            # Direct known fields
            for attr in [
                "data-tn:pdp-spec-metal",
                "data-tn:pdp-spec-stone",
                "data-tn:pdp-spec-stone-cut",
                "data-tn:pdp-spec-ring-size"
            ]:
                el = soup.find(attrs={"data-tn": attr})
                if el:
                    details[attr] = el.get_text(strip=True)

            if not details:
                return None

            return {
                "name": row.get("Title", ""),
                "price": row.get("Price", ""),
                "url": url,
                "details": json.dumps(details, ensure_ascii=False)
            }

        except PlaywrightTimeoutError:
            print(f"⏱ Timeout: {url} attempt {attempt}")
        except Exception as e:
            print(f"❌ {url} attempt {attempt} failed: {e}")
        await asyncio.sleep(random.uniform(1, 2))

    return None

async def worker(task_queue, writer, failed_writer, pbar, retry=False):
    async with async_playwright() as p:
        browser = await p.chromium.launch(headless=True)
        pages = [await browser.new_page() for _ in range(CONCURRENT_PAGES)]

        while task_queue:
            tasks, current_rows = [], []
            for page in pages:
                if not task_queue:
                    break
                row = task_queue.pop(0)
                current_rows.append(row)
                tasks.append(extract_product_details(page, row, retry))

            results = await asyncio.gather(*tasks)

            async with lock:
                for row, result in zip(current_rows, results):
                    if result:
                        writer.writerow(result)
                    else:
                        failed_writer.writerow(row)
                    pbar.update(1)
        await browser.close()

async def process_csv(csv_file, output_file, failed_file, retry=False):
    if not os.path.exists(csv_file) or os.path.getsize(csv_file) == 0:
        print(f"⚠️ Skipping {csv_file}, missing or empty")
        return

    with open(csv_file, newline="", encoding="utf-8") as f:
        reader = list(csv.DictReader(f))
    if not reader:
        print(f"⚠️ No rows in {csv_file}")
        return

    task_queue = reader.copy()

    os.makedirs(os.path.dirname(output_file) or ".", exist_ok=True)
    os.makedirs(os.path.dirname(failed_file) or ".", exist_ok=True)

    with open(output_file, "a", newline="", encoding="utf-8") as out_f, \
         open(failed_file, "w", newline="", encoding="utf-8") as fail_f:

        fieldnames = ["name", "price", "url", "details"]
        writer = csv.DictWriter(out_f, fieldnames=fieldnames)
        failed_writer = csv.DictWriter(fail_f, fieldnames=reader[0].keys())

        if out_f.tell() == 0:
            writer.writeheader()
        failed_writer.writeheader()

        pbar = tqdm(total=len(reader), desc=f"Processing {os.path.basename(csv_file)}", ncols=100)
        await worker(task_queue, writer, failed_writer, pbar, retry)
        pbar.close()

async def main():
    await process_csv(INPUT_CSV, OUTPUT_CSV, FAILED_CSV, retry=False)

    attempt = 1
    while os.path.exists(FAILED_CSV) and os.path.getsize(FAILED_CSV) > 0:
        print(f"\n🔁 Retry attempt {attempt} for failed URLs...")
        await process_csv(FAILED_CSV, OUTPUT_CSV, FAILED_CSV, retry=True)
        attempt += 1
        if attempt > 5:
            print("⚠️ Max retries reached. Some URLs may still fail.")
            break

    print(f"\n✅ Done! Details saved → {OUTPUT_CSV}, remaining failed → {FAILED_CSV}")

if __name__ == "__main__":
    asyncio.run(main())
