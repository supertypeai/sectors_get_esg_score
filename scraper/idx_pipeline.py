import argparse
import os
import threading
import json
import random
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Optional
from datetime import datetime, timezone

# We use curl_cffi instead of cloudscraper for advanced Cloudflare/WAF bypass.
from idx_fetch import IdxBlocked, IdxNotFound, idx_get
from dotenv import load_dotenv
from supabase import create_client, Client

# --- Configuration ---
load_dotenv()  # Load variables from .env file

# API Configuration
# ESG_BASE_URL lets a local mock/replay stand in for the live API (default is unchanged)
BASE_URL = os.getenv("ESG_BASE_URL", "https://sustainability.idx.co.id/api")
TICKER_LIST_URL = f"{BASE_URL}/esg-score-title"
ESG_SCORE_URL_TEMPLATE = f"{BASE_URL}/esg-scores/{{ticker}}?lang=en"
# Pacing between ticker calls. Tunable so a run can trade politeness for wall-clock time.
MIN_DELAY = float(os.getenv("ESG_MIN_DELAY", "1.5"))
MAX_DELAY = float(os.getenv("ESG_MAX_DELAY", "4.0"))
WORKERS = int(os.getenv("ESG_WORKERS", "1"))
# A run of blocked tickers means the route is gone; stop instead of burning the job timeout
MAX_CONSECUTIVE_BLOCKS = 5

# Environment Variables (Including GitHub Secrets)
SUPABASE_URL = os.getenv("SUPABASE_URL")
SUPABASE_KEY = os.getenv("SUPABASE_KEY")
PROXY = os.getenv("PROXY")  # Load the PROXY secret


def _proxies() -> dict | None:
    """The proxy the pipeline has always used; None keeps the direct runner route."""
    return {"http": PROXY, "https": PROXY} if PROXY else None
TABLE_NAME = "idx_esg_score"

HEADERS = {
    # Browser UA: the plain-requests rung in idx_fetch needs one, the impersonated client
    # strips it and lets curl_cffi set its own.
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/119.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9,id;q=0.8",
    "Referer": "https://sustainability.idx.co.id/",
    "Origin": "https://sustainability.idx.co.id",
    "Connection": "keep-alive",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-origin",
}

# --- Helper Functions for Data Transformation ---


def _to_float(value: Optional[str]) -> Optional[float]:
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def _to_int(value: Optional[str]) -> Optional[int]:
    if value is None:
        return None
    try:
        return int(float(value))
    except (ValueError, TypeError):
        return None


# --- Scraper Functions ---


def get_all_tickers() -> Optional[List[Dict]]:
    """Ticker list through the shared IDX ladder (proxy first, then direct)."""
    print("Fetching the list of all company tickers...")
    try:
        body = idx_get(TICKER_LIST_URL, kind="json", proxies=_proxies(), headers=HEADERS,
                       timeout=(10, 30), rounds=1)
    except (IdxBlocked, IdxNotFound) as error:
        raise SystemExit(
            f"sustainability.idx.co.id blocked every route: {str(error)[:300]}"
        ) from error

    data = json.loads(body)
    if data.get("status") == "success" and "data" in data:
        print(f"Successfully fetched {len(data['data'])} tickers.")
        return data["data"]
    print("Error: Could not find 'data' in the ticker list API response.")
    return None

def get_esg_data_for_ticker(ticker_code: str) -> Optional[Dict]:
    url = ESG_SCORE_URL_TEMPLATE.format(ticker=ticker_code)
    delay = random.uniform(MIN_DELAY, MAX_DELAY)
    print(f"Waiting for {delay:.2f} seconds before fetching data for {ticker_code}...")
    time.sleep(delay)

    try:
        body = idx_get(url, kind="json", proxies=_proxies(), headers=HEADERS,
                       timeout=(10, 30), raise_on_404=True)
    except IdxNotFound:
        print(f"Warning: ESG data not found for ticker {ticker_code} (404 Error).")
        return None

    data = json.loads(body)
    if data.get("status") == "success" and "data" in data:
        print(f"Successfully fetched ESG data for {ticker_code}.")
        return data["data"]
    print(f"Warning: No data found for ticker {ticker_code} in the API response.")
    return None

def fetch_all(tickers: List[Dict], workers: int = 1) -> List[Dict]:
    """Walk every ticker, but stop the run when the ladder starts failing in a row.

    A single blocked ticker can be transient, so it is skipped; MAX_CONSECUTIVE_BLOCKS in a
    row means the proxy/fingerprint route is gone and continuing would only burn the job
    timeout. `workers` > 1 runs the per-ticker calls concurrently (each call builds its own
    session in idx_fetch, so there is no shared mutable state there).
    """
    records: List[Dict] = []
    blocks = {"run": 0, "total": 0}
    lock = threading.Lock()
    aborted = threading.Event()

    def work(ticker_code: str) -> Optional[Dict]:
        if aborted.is_set():
            return None
        try:
            esg_data = get_esg_data_for_ticker(ticker_code)
        except IdxBlocked as error:
            with lock:
                blocks["run"] += 1
                blocks["total"] += 1
                streak = blocks["run"]
                print(f"Blocked on {ticker_code} ({streak}/{MAX_CONSECUTIVE_BLOCKS} in a row)")
                if streak >= MAX_CONSECUTIVE_BLOCKS:
                    aborted.set()
            if streak >= MAX_CONSECUTIVE_BLOCKS:
                raise SystemExit(
                    f"sustainability.idx.co.id blocked {streak} tickers in a row; "
                    f"aborting instead of grinding: {str(error)[:200]}"
                )
            return None
        with lock:
            blocks["run"] = 0
        if not esg_data:
            return None
        esg_data["ticker_code"] = ticker_code
        return transform_data(esg_data)

    codes = [t.get("ticker_code") for t in tickers if t.get("ticker_code")]
    if workers <= 1:
        for code in codes:
            record = work(code)
            if record:
                records.append(record)
        return records

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(work, code) for code in codes]
        for future in as_completed(futures):
            record = future.result()
            if record:
                records.append(record)
    print(f"fetched {len(records)} record(s) from {len(codes)} ticker(s) with {workers} worker(s), "
          f"{blocks['total']} block(s)")
    return records

def transform_data(api_data: Dict) -> Optional[Dict]:
    sustainalytics_data = api_data.get("sustainalytics")
    if not sustainalytics_data:
        return None

    esg_score = _to_float(sustainalytics_data.get("esg_score"))
    controversy_risk = _to_int(sustainalytics_data.get("controversy_risk_level"))

    if esg_score is None:
        ticker = api_data.get("ticker_code", "Unknown")
        print(f"Skipping ticker {ticker} due to missing required data (esg_score).")
        return None

    updated_on_timestamp = datetime.now(timezone.utc).isoformat()

    transformed_record = {
        "symbol": f"{api_data.get('ticker_code', '').upper()}.JK",
        "esg_score": esg_score,
        "controversy_risk": controversy_risk,
        "environment_risk": _to_float(
            sustainalytics_data.get("environment_risk_score")
        ),
        "social_risk": _to_float(sustainalytics_data.get("social_risk_score")),
        "governance_risk": _to_float(sustainalytics_data.get("governance_risk_score")),
        "management": sustainalytics_data.get("esg_risk_category"),
        "industry_group": sustainalytics_data.get("sector"),
        "last_esg_update_date": sustainalytics_data.get("updated_at"),
        "updated_on": updated_on_timestamp,
    }
    return transformed_record


# --- Main Execution ---

if __name__ == "__main__":
    print("Starting ESG data pipeline for IDX.")

    parser = argparse.ArgumentParser(description="IDX ESG score pipeline")
    parser.add_argument("--dry-run", action="store_true",
                        help="fetch and print what would be written; touch nothing")
    parser.add_argument("--limit", type=int, default=0,
                        help="only the first N tickers (0 = all), handy for a smoke run")
    parser.add_argument("--workers", type=int, default=WORKERS,
                        help="concurrent ticker workers (default ESG_WORKERS or 1)")
    args = parser.parse_args()

    if not SUPABASE_URL or not SUPABASE_KEY:
        print(
            "Error: SUPABASE_URL and SUPABASE_KEY must be set in the environment variables."
        )
        exit(1)

    supabase: Optional[Client] = None
    if args.dry_run:
        print("Dry run: Supabase writes disabled.")
    else:
        try:
            supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
            print("Successfully connected to Supabase.")
        except Exception as e:
            print(f"Error connecting to Supabase: {e}")
            exit(1)

    tickers = get_all_tickers()
    if tickers and args.limit:
        print(f"Limiting to the first {args.limit} of {len(tickers)} tickers.")
        tickers = tickers[: args.limit]

    if tickers:
        records_to_upsert = fetch_all(tickers, workers=args.workers)

        if args.dry_run:
            print(f"\nDry run: {len(records_to_upsert)} record(s) would be upserted.")
            for record in records_to_upsert[:5]:
                print("   ", json.dumps(record, ensure_ascii=False)[:160])
            print("Dry run finished; nothing written.")
            raise SystemExit(0)

        if records_to_upsert:
            print(
                f"\nAttempting to upsert {len(records_to_upsert)} valid records to Supabase table '{TABLE_NAME}'..."
            )
            try:
                data, count = (
                    supabase.table(TABLE_NAME)
                    .upsert(records_to_upsert, on_conflict="symbol")
                    .execute()
                )
                print(f"Successfully upserted data.")
            except Exception as e:
                print(f"An error occurred during the Supabase upsert operation: {e}")
        else:
            print("\nNo valid data was collected to upsert.")

    print("\nPipeline process finished.")
