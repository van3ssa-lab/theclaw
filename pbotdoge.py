# pbotdoge.py - DOGE Only Buy UP + Fast 90s Entry
# Adapted from pbotbull.py for Dogecoin 5m Up/Down markets on Polymarket
# Reverted to previous working version + DOGE-specific slug & price feed

import os
import time
import asyncio
import requests
import json
import logging
from decimal import Decimal, getcontext
from collections import deque

from py_clob_client_v2 import ClobClient, OrderArgs, OrderType, Side, PartialCreateOrderOptions, ApiCreds, SignatureTypeV2, BalanceAllowanceParams, AssetType
from dotenv import load_dotenv
import websockets

load_dotenv()
getcontext().prec = 28

# ================== LOGGING ==================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)s | %(message)s',
    handlers=[
        logging.FileHandler("pbotdoge.log", mode='a', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

for lib in ["urllib3", "requests", "httpx", "py_clob_client_v2", "websockets"]:
    logging.getLogger(lib).setLevel(logging.WARNING)

# ================== CONFIG ==================
DEPOSIT_WALLET = os.getenv("DEPOSIT_WALLET")
TRADE_SIZE = 7
MIN_BUY_PRICE = 0.70
MAX_BUY_PRICE = 0.89
ENABLE_TRADING = False

# Volume-based dist (DOGE markets often have lower volume than BTC — tune as needed)
BASE_DIST_PERCENT = 0.001
HIGH_VOL_DIST_PERCENT = 0.003

DOGE_VOL_THRESHOLD = 800          # Lowered from BTC's 1500; adjust based on observed DOGE 5m volume
VOLUME_CHECK_INTERVAL_EARLY = 60
VOLUME_CHECK_INTERVAL_MID = 30
VOLUME_CHECK_INTERVAL_LATE = 12

RECENT_VOL_WINDOW = 180

MIN_SCORE_UP = 3.0
LATE_MIN_SCORE_UP = 5.5
MIN_IMBALANCE = 0.58
LATE_MIN_IMBALANCE = 0.65

CLOB_HOST = "https://clob.polymarket.com"
GAMMA_HOST = "https://gamma-api.polymarket.com"

daily_pnl = 0.0

# ================== PTB FEED (DOGE) ==================
class PrecisePTBFeed:
    def __init__(self):
        self.last_price = None
        self.ptb = None
        self.ptb_ts = None
        self.last_window_start = None

    async def run_feed(self):
        while True:
            try:
                async with websockets.connect("wss://ws-live-data.polymarket.com", ping_interval=20, ping_timeout=30) as ws:
                    logger.info("Chainlink WS connected (DOGE)")
                    sub = {"action": "subscribe", "subscriptions": [{"topic": "crypto_prices_chainlink", "type": "*", "filters": '{"symbol":"doge/usd"}'}]}
                    await ws.send(json.dumps(sub))
                    async for message in ws:
                        try:
                            data = json.loads(message)
                            if data.get("topic") == "crypto_prices_chainlink" and data.get("type") == "update":
                                self.last_price = float(data["payload"]["value"])
                        except:
                            pass
            except Exception as e:
                logger.warning(f"WS error: {e}. Reconnecting in 3s...")
                await asyncio.sleep(3)

    async def capture_ptb(self, first_run=False):
        now = int(time.time())

        if first_run or self.last_window_start is None:
            next_window_ts = ((now // 300) + 1) * 300
            wait = max(0, next_window_ts - now)
            if wait > 0:
                logger.info(f"⏳ Initial wait {wait}s for clean window start...")
                await asyncio.sleep(wait)
            target_window = next_window_ts
        else:
            target_window = self.last_window_start + 300
            wait = max(0, target_window - now)
            if wait > 0:
                if wait > 10:
                    logger.info(f"Waiting {wait}s to next window...")
                await asyncio.sleep(wait)

        logger.info(f"Capturing PTB around boundary {target_window}...")

        for offset in [-1, 0, 1]:
            check_time = target_window + offset
            start_poll = time.time()
            while time.time() - start_poll < 4:
                if self.last_price is not None:
                    self.ptb = self.last_price
                    self.ptb_ts = int(time.time())
                    logger.info(f"[OK] PTB ANCHORED (Chainlink DOGE): ${self.ptb:,.4f} | Window: {target_window} (offset {offset}s)")
                    self.last_window_start = target_window
                    return self.ptb, target_window
                await asyncio.sleep(0.2)

        logger.warning("Using last known price for PTB")
        self.ptb = self.last_price or 0.18   # Reasonable DOGE fallback (~$0.18 range)
        self.ptb_ts = int(time.time())
        self.last_window_start = target_window
        return self.ptb, target_window

    def get_dist(self):
        if not self.ptb or not self.last_price:
            return 0.0
        return (self.last_price - self.ptb) / self.ptb * 100

    def get_window_progress(self):
        if not self.ptb_ts:
            return 0, 300
        secs_into = int(time.time()) - self.ptb_ts
        return secs_into, max(0, 300 - secs_into)


ptb_feed = PrecisePTBFeed()

# ================== GLOBALS & HELPERS ==================
active_yes_id = active_no_id = None
gamma_up = gamma_down = 0.5
clob = None
last_traded_slug = None
last_direction = None
recent_volumes = deque(maxlen=20)

def get_market_volume(slug):
    try:
        r = requests.get(f"{GAMMA_HOST}/events?slug={slug}", timeout=6)
        if r.status_code == 200:
            data = r.json()
            if data and isinstance(data, list) and len(data) > 0:
                vol = data[0].get('volume', 0)
                return float(vol)
    except:
        pass
    return 0.0

def update_volume_history(slug):
    vol = get_market_volume(slug)
    recent_volumes.append(vol)
    return vol

def get_avg_volume():
    if not recent_volumes:
        return 0.0
    return sum(recent_volumes) / len(recent_volumes)

def is_high_volume(current_vol, avg_vol):
    if avg_vol < 100:
        return current_vol > 500
    return current_vol > DOGE_VOL_THRESHOLD or current_vol > avg_vol * 2.5

def get_effective_min_dist(current_vol, avg_vol):
    return HIGH_VOL_DIST_PERCENT if is_high_volume(current_vol, avg_vol) else BASE_DIST_PERCENT

def get_imbalance(yes_token, no_token):
    try:
        yes_book = clob.get_order_book(yes_token)
        no_book = clob.get_order_book(no_token)
        yes_bids = sum(float(b["price"]) * float(b["size"]) for b in yes_book.get("bids", [])[:300] if isinstance(b, dict))
        no_bids = sum(float(b["price"]) * float(b["size"]) for b in no_book.get("bids", [])[:300] if isinstance(b, dict))
        total = yes_bids + no_bids
        return (yes_bids - no_bids) / total if total > 0 else 0.0
    except Exception as e:
        logger.warning(f"Imbalance failed: {e}")
        return 0.0

def fetch_market_robust(slug, max_retries=10):
    endpoints = [f"{GAMMA_HOST}/markets?slug={slug}", f"{GAMMA_HOST}/events?slug={slug}"]
    for attempt in range(max_retries):
        for ep in endpoints:
            try:
                r = requests.get(ep, timeout=12)
                if r.status_code == 200:
                    data = r.json()
                    if isinstance(data, list) and data:
                        data = data[0]
                    if isinstance(data, dict) and (data.get("slug") or data.get("id")):
                        return data
            except:
                pass
        if attempt < max_retries - 1:
            time.sleep(8)
    logger.error("Failed to fetch market")
    return None

def extract_tokens_and_gamma(market):
    global gamma_up, gamma_down
    if not market:
        return None, None
    data = market
    if isinstance(market.get("events"), list) and market["events"]:
        data = market["events"][0]

    clob_str = data.get("clobTokenIds") or data.get("clob_token_ids") or market.get("clobTokenIds")
    try:
        if isinstance(clob_str, str):
            tokens = json.loads(clob_str.replace("'", '"'))
        else:
            tokens = clob_str
        yes_id = str(tokens[0])
        no_id = str(tokens[1])
    except:
        return None, None

    prices = data.get("outcomePrices") or market.get("outcomePrices")
    if isinstance(prices, str):
        try: prices = json.loads(prices.replace("'", '"'))
        except: prices = [0.5, 0.5]
    gamma_up = float(prices[0])
    gamma_down = float(prices[1])
    return yes_id, no_id

def get_rest_midpoint(token_id):
    try:
        r = requests.get(f"{CLOB_HOST}/midpoint?token_id={token_id}", timeout=6)
        if r.status_code == 200:
            data = r.json()
            for k in ["midpoint", "mid_price", "mid", "price"]:
                if (val := data.get(k)) is not None:
                    return float(val)
    except:
        pass
    return None

def get_smart_midpoint(token_id, gamma_fallback):
    mid = get_rest_midpoint(token_id)
    return mid if mid is not None and mid != 0.5 else gamma_fallback

async def check_balance_and_positions():
    global daily_pnl
    logger.info("=== BALANCE CHECK ===")
    pusd = Decimal(0)
    try:
        bal = clob.get_balance_allowance(BalanceAllowanceParams(asset_type=AssetType.COLLATERAL, signature_type=SignatureTypeV2.POLY_1271))
        pusd = Decimal(bal.get('balance', 0)) / 1_000_000
        logger.info(f"Available pUSD: ${pusd:,.2f}")
    except Exception as e:
        logger.error(f"pUSD error: {e}")
    logger.info(f"SUMMARY → pUSD: ${float(pusd):,.2f} | Daily PnL: ${daily_pnl:+.2f}")
    return float(pusd)

def get_outcome(slug):
    try:
        r = requests.get(f"{GAMMA_HOST}/events?slug={slug}", timeout=8)
        if r.status_code == 200:
            data = r.json()
            if data and isinstance(data, list) and len(data) > 0:
                market = data[0].get('markets', [{}])[0]
                prices = market.get('outcomePrices')
                closed = market.get('closed', False)
                if prices and len(prices) == 2:
                    up_price = float(prices[0])
                    result = "UP" if up_price > 0.5 else "DOWN" if up_price < 0.5 else "UNRESOLVED"
                    return result, closed
    except Exception as e:
        logger.warning(f"Outcome check failed for {slug}: {e}")
    return None, False

async def place_order(token_id, price=None, slug=None):
    global last_traded_slug, last_direction
    emoji = "🟢"

    if price is None:
        price = 0.5
    adj = min(max(price, MIN_BUY_PRICE), MAX_BUY_PRICE)

    logger.info(f"{emoji} [{slug}] Going UP {TRADE_SIZE:,.2f} @ ~{adj:.4f}")

    if not ENABLE_TRADING:
        logger.info(f"[{slug}] Trading disabled - would have placed UP order")
        last_traded_slug = slug
        last_direction = "UP"
        return True

    try:
        clob.approve_allowance(amount=int(TRADE_SIZE * 1_000_000 * 2))
    except:
        pass

    try:
        clob.create_and_post_order(
            order_args=OrderArgs(token_id=token_id, price=adj, size=TRADE_SIZE, side=Side.BUY),
            options=PartialCreateOrderOptions(tick_size="0.01", neg_risk=False),
            order_type=OrderType.GTC
        )
        logger.info(f"{emoji} [{slug}] Order placed successfully")
        last_traded_slug = slug
        last_direction = "UP"
        return True
    except Exception as e:
        logger.error(f"[{slug}] Order failed: {e}")
        return False

def calculate_score(imbalance):
    dist = ptb_feed.get_dist()
    return (dist * 6.5) + (imbalance * 5.0)

# ================== MAIN ==================
async def main():
    global clob, active_yes_id, active_no_id, daily_pnl
    logger.info("=== pbotdoge Only-UP mode - Fast entry at 90s (DOGE 5m) ===")

    api_creds = ApiCreds(api_key=os.getenv("CLOB_API_KEY"), api_secret=os.getenv("CLOB_SECRET"), api_passphrase=os.getenv("CLOB_PASSPHRASE"))
    clob = ClobClient(host=CLOB_HOST, chain_id=137, key=os.getenv("PRIVATE_KEY"), creds=api_creds, signature_type=SignatureTypeV2.POLY_1271, funder=DEPOSIT_WALLET)

    asyncio.create_task(ptb_feed.run_feed())
    await asyncio.sleep(8)

    first_run = True
    while True:
        ptb, window_start_ts = await ptb_feed.capture_ptb(first_run=first_run)
        first_run = False
        slug = f"doge-updown-5m-{window_start_ts}"
        logger.info(f"--- NEW WINDOW: {slug} ---")

        current_vol = update_volume_history(slug)
        avg_vol = get_avg_volume()
        effective_min_dist = get_effective_min_dist(current_vol, avg_vol)

        logger.info(f"Volume: ${current_vol:,.0f} (avg=${avg_vol:,.0f}) | dist req={effective_min_dist:.3f}")

        market = None
        while not market:
            market = fetch_market_robust(slug)
            if not market:
                await asyncio.sleep(8)

        yes_id, no_id = extract_tokens_and_gamma(market)
        if not yes_id or not no_id:
            logger.error("Could not extract tokens")
            await asyncio.sleep(10)
            continue

        active_yes_id = yes_id
        active_no_id = no_id
        logger.info(f"Gamma bias: UP={gamma_up:.4f} | DOWN={gamma_down:.4f}")

        traded_this_window = False
        window_end = window_start_ts + 300
        last_vol_check = time.time()

        while time.time() < window_end - 3:
            secs_into, seconds_left = ptb_feed.get_window_progress()
            yes_p = get_smart_midpoint(active_yes_id, gamma_up)

            imbalance = get_imbalance(active_yes_id, active_no_id)
            dist = ptb_feed.get_dist()
            score = calculate_score(imbalance)

            if seconds_left <= 60:
                check_interval = VOLUME_CHECK_INTERVAL_LATE
            elif seconds_left <= 120:
                check_interval = VOLUME_CHECK_INTERVAL_MID
            else:
                check_interval = VOLUME_CHECK_INTERVAL_EARLY

            if time.time() - last_vol_check > check_interval:
                current_vol = update_volume_history(slug)
                avg_vol = get_avg_volume()
                effective_min_dist = get_effective_min_dist(current_vol, avg_vol)
                logger.info(f"Volume calm: ${current_vol:,.0f} | dist req={effective_min_dist:.3f}")
                last_vol_check = time.time()

            if seconds_left > 96:
                if int(time.time()) % 30 < 3:
                    logger.info(f"QUIET | UP={yes_p:.4f} | Dist={dist:+.2f}% | Imb={imbalance:+.2f} | Score={score:+.2f} | Left={seconds_left:.0f}s")
            else:
                logger.info(f"UP={yes_p:.4f} | Score={score:+.2f} | Imb={imbalance:+.2f} | Dist={dist:+.2f}% | Left={seconds_left:.0f}s")

            if not traded_this_window and seconds_left <= 90:
                is_late = seconds_left <= 50
                min_score = LATE_MIN_SCORE_UP if is_late else MIN_SCORE_UP
                min_imb = LATE_MIN_IMBALANCE if is_late else MIN_IMBALANCE

                if (score > min_score and
                    imbalance > min_imb and
                    abs(dist) > effective_min_dist and
                    MIN_BUY_PRICE <= yes_p <= MAX_BUY_PRICE):

                    logger.info(f"EXECUTING -> Going UP @ {yes_p:.4f} | Score={score:+.2f} | Slug={slug} | Dist req={effective_min_dist:.3f}")
                    await place_order(active_yes_id, yes_p, slug=slug)
                    traded_this_window = True

            await asyncio.sleep(2 if seconds_left <= 90 else 10)

        logger.info(f"Window closed: {slug}")

        await asyncio.sleep(10)
        outcome, closed = get_outcome(slug)
        if outcome:
            logger.info(f"RESULT → {slug} | Resolved {outcome}")
        else:
            logger.info(f"RESULT → {slug} | Outcome check pending")

        await check_balance_and_positions()


if __name__ == "__main__":
    asyncio.run(main())
