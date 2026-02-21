from dotenv import load_dotenv
load_dotenv()

"""
HL CopyBot - Production Grade Hyperliquid Perp Copy Trading System
All features enabled via feature flags in Google Sheets SETTINGS tab.
"""

import os, json, time, asyncio, datetime, logging, math
from collections import defaultdict, deque
from typing import Optional
import requests
import websockets
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK
from eth_account import Account
from supabase import create_client
from concurrent.futures import ThreadPoolExecutor

# ─────────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
log = logging.getLogger("copybot")

# ─────────────────────────────────────────────────
# ENVIRONMENT
# ─────────────────────────────────────────────────
SUPABASE_URL          = os.environ["SUPABASE_URL"]
SUPABASE_SERVICE_ROLE = os.environ["SUPABASE_SERVICE_ROLE"]
HL_PRIVATE_KEY        = os.environ["HL_PRIVATE_KEY"]
SHEETS_WEBHOOK_URL    = os.environ.get("SHEETS_WEBHOOK_URL", "")
SHEETS_SECRET         = os.environ.get("SHEETS_SECRET", "")
GEMINI_API_KEY        = os.environ.get("GEMINI_API_KEY", "")
GEMINI_MODEL          = os.environ.get("GEMINI_MODEL", "gemini-2.0-flash")
WA_TOKEN              = os.environ.get("WA_TOKEN", "")
WA_PHONE_NUMBER_ID    = os.environ.get("WA_PHONE_NUMBER_ID", "")
WA_TO_PHONE           = os.environ.get("WA_TO_PHONE", "")
NETWORK               = os.environ.get("HL_NETWORK", "mainnet").lower()

# ─────────────────────────────────────────────────
# CLIENTS
# ─────────────────────────────────────────────────
sb = create_client(SUPABASE_URL, SUPABASE_SERVICE_ROLE)
wallet = Account.from_key(HL_PRIVATE_KEY)
MY_ADDRESS = wallet.address

if NETWORK == "testnet":
    BASE_URL = "https://api.hyperliquid-testnet.xyz"
    WS_URL   = "wss://api.hyperliquid-testnet.xyz/ws"
else:
    BASE_URL = "https://api.hyperliquid.xyz"
    WS_URL   = "wss://api.hyperliquid.xyz/ws"

from hyperliquid.info import Info
from hyperliquid.exchange import Exchange
from hyperliquid.utils import constants

hl_info     = Info(base_url=BASE_URL, skip_ws=True)
hl_exchange = Exchange(wallet=wallet, base_url=BASE_URL)

executor = ThreadPoolExecutor(max_workers=4)

def now_iso():
    return datetime.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"

def now_ts():
    return time.time()

# ─────────────────────────────────────────────────
# IN-MEMORY STATE
# ─────────────────────────────────────────────────
class BotState:
    def __init__(self):
        self.settings       = {}
        self.traders        = []          # list of trader dicts from Sheets
        self.allowlist      = set()       # set of coin strings
        self.trader_ids     = {}          # wallet -> supabase trader_id
        self.processed      = set()       # in-memory dedup (backed by DB)
        self.subscribed     = set()       # wallet addrs currently subscribed
        self.last_cfg_ts    = 0.0
        self.last_snap_ts   = 0.0
        self.last_rank_ts   = 0.0

        # position tracking: trader_pos[wallet][coin] = signed float
        self.trader_pos     = defaultdict(lambda: defaultdict(float))
        # bot positions: bot_pos[coin] = signed float
        self.bot_pos        = defaultdict(float)

        # fill history per trader for health scoring
        # fills_history[wallet] = deque of {ts, coin, side, pnl_est, sz, lev}
        self.fills_history  = defaultdict(lambda: deque(maxlen=500))

        # price cache: last_price[coin] = float
        self.last_price     = {}

        # market features cache: features[coin] = dict
        self.features       = {}

        # cluster mapping
        self.clusters = {
            "BTC": "MAJORS", "ETH": "MAJORS",
            "SOL": "L1", "AVAX": "L1", "SUI": "L1", "APT": "L1",
            "BNB": "L1", "NEAR": "L1", "DOT": "L1", "ADA": "L1",
            "ARB": "L2", "OP": "L2", "MATIC": "L2", "MANTA": "L2",
            "DOGE": "MEMES", "SHIB": "MEMES", "PEPE": "MEMES", "WIF": "MEMES",
            "BONK": "MEMES", "FLOKI": "MEMES",
        }

state = BotState()

# ─────────────────────────────────────────────────
# DEFAULT SETTINGS (used before Sheets loads)
# ─────────────────────────────────────────────────
DEFAULT_SETTINGS = {
    "trading_enabled": True,
    "mode": "SHADOW",
    "risk_mode": "NORMAL",
    "order_style": "HYBRID",
    "enable_regime": True,
    "enable_trader_health": True,
    "enable_correlation": True,
    "enable_liquidity_checks": True,
    "enable_news_filter": False,
    "snapshot_minutes": 60,
    "config_refresh_seconds": 120,
    "max_leverage": 3,
    "max_position_pct_equity": 5.0,
    "max_total_exposure_pct_equity": 25.0,
    "max_daily_drawdown_pct": 5.0,
    "max_exposure_per_cluster_pct_equity": 15.0,
    "slippage_cap_pct": 2.0,
    "spread_max_bps": 50.0,
    "allowlist": set(),
}

def get(key, default=None):
    return state.settings.get(key, DEFAULT_SETTINGS.get(key, default))

# ─────────────────────────────────────────────────
# WHATSAPP
# ─────────────────────────────────────────────────
def wa_send(text: str):
    if not (WA_TOKEN and WA_PHONE_NUMBER_ID and WA_TO_PHONE):
        log.info(f"[WA] {text}")
        return
    try:
        url = f"https://graph.facebook.com/v20.0/{WA_PHONE_NUMBER_ID}/messages"
        headers = {"Authorization": f"Bearer {WA_TOKEN}", "Content-Type": "application/json"}
        payload = {
            "messaging_product": "whatsapp",
            "to": WA_TO_PHONE,
            "type": "text",
            "text": {"body": text[:4096]}
        }
        r = requests.post(url, headers=headers, json=payload, timeout=20)
        if r.status_code != 200:
            log.warning(f"WA send failed: {r.text[:200]}")
    except Exception as e:
        log.warning(f"WA error: {e}")

# ─────────────────────────────────────────────────
# GOOGLE SHEETS
# ─────────────────────────────────────────────────
def sheets_get_config() -> Optional[dict]:
    if not (SHEETS_WEBHOOK_URL and SHEETS_SECRET):
        return None
    try:
        r = requests.get(SHEETS_WEBHOOK_URL, params={"secret": SHEETS_SECRET}, timeout=25)
        r.raise_for_status()
        j = r.json()
        return j if j.get("ok") else None
    except Exception as e:
        log.warning(f"Sheets GET failed: {e}")
        return None

def sheets_post(payload: dict):
    if not (SHEETS_WEBHOOK_URL and SHEETS_SECRET):
        return
    try:
        payload = dict(payload)
        payload["secret"] = SHEETS_SECRET
        requests.post(SHEETS_WEBHOOK_URL, json=payload, timeout=20)
    except Exception as e:
        log.warning(f"Sheets POST failed: {e}")

# ─────────────────────────────────────────────────
# CONFIG PARSING
# ─────────────────────────────────────────────────
def parse_config(cfg: dict):
    s = cfg.get("settings", {})

    def gbool(k, d=False):
        return str(s.get(k, DEFAULT_SETTINGS.get(k, d))).strip().lower() in ("true", "1", "yes")
    def gnum(k, d=0.0):
        try: return float(s.get(k, DEFAULT_SETTINGS.get(k, d)))
        except: return float(DEFAULT_SETTINGS.get(k, d))
    def gstr(k, d=""):
        return str(s.get(k, DEFAULT_SETTINGS.get(k, d))).strip()

    allow = {a["coin"].upper() for a in cfg.get("allowlist", []) if a.get("enabled")}

    return {
        "trading_enabled": gbool("trading_enabled", True),
        "mode": gstr("mode", "SHADOW").upper(),
        "risk_mode": gstr("risk_mode", "NORMAL").upper(),
        "order_style": gstr("order_style", "HYBRID").upper(),
        "enable_regime": gbool("enable_regime", True),
        "enable_trader_health": gbool("enable_trader_health", True),
        "enable_correlation": gbool("enable_correlation", True),
        "enable_liquidity_checks": gbool("enable_liquidity_checks", True),
        "enable_news_filter": gbool("enable_news_filter", False),
        "snapshot_minutes": int(gnum("snapshot_minutes", 60)),
        "config_refresh_seconds": int(gnum("config_refresh_seconds", 120)),
        "max_leverage": int(gnum("max_leverage", 3)),
        "max_position_pct_equity": gnum("max_position_pct_equity", 5.0),
        "max_total_exposure_pct_equity": gnum("max_total_exposure_pct_equity", 25.0),
        "max_daily_drawdown_pct": gnum("max_daily_drawdown_pct", 5.0),
        "max_exposure_per_cluster_pct_equity": gnum("max_exposure_per_cluster_pct_equity", 15.0),
        "slippage_cap_pct": gnum("slippage_cap_pct", 2.0),
        "spread_max_bps": gnum("spread_max_bps", 50.0),
        "allowlist": allow,
    }

# ─────────────────────────────────────────────────
# SUPABASE HELPERS
# ─────────────────────────────────────────────────
def db(table: str):
    return sb.schema("copybot").table(table)

def upsert_trader(wallet_addr: str, label: str = "") -> Optional[int]:
    try:
        res = db("traders").upsert(
            {"wallet": wallet_addr, "label": label or wallet_addr, "enabled": True},
            on_conflict="wallet"
        ).execute()
        return res.data[0]["trader_id"] if res.data else None
    except Exception as e:
        log.error(f"upsert_trader: {e}")
        return None

def load_processed_keys():
    """On startup, load recent fill keys from DB to avoid double-processing after restart."""
    try:
        cutoff = (datetime.datetime.utcnow() - datetime.timedelta(hours=24)).isoformat() + "Z"
        res = db("trader_fills").select("unique_fill_key").gte("created_at", cutoff).execute()
        keys = {r["unique_fill_key"] for r in res.data}
        log.info(f"Loaded {len(keys)} recent fill keys from DB")
        return keys
    except Exception as e:
        log.warning(f"load_processed_keys failed: {e}")
        return set()

def load_bot_positions():
    """On startup, load bot positions from DB."""
    try:
        res = db("bot_position_state").select("*").execute()
        for r in res.data:
            state.bot_pos[r["coin"]] = float(r["net_position"])
        log.info(f"Loaded bot positions: {dict(state.bot_pos)}")
    except Exception as e:
        log.warning(f"load_bot_positions failed: {e}")

def load_trader_positions():
    """On startup, load last-known trader positions from DB."""
    try:
        res = db("trader_position_state").select("*").execute()
        for r in res.data:
            tid = r["trader_id"]
            # find wallet for this trader_id
            w = next((t["wallet"] for t in state.traders if state.trader_ids.get(t["wallet"]) == tid), None)
            if w:
                state.trader_pos[w][r["coin"]] = float(r["net_position"])
        log.info("Loaded trader positions from DB")
    except Exception as e:
        log.warning(f"load_trader_positions failed: {e}")

def save_bot_position(coin: str, net: float):
    try:
        db("bot_position_state").upsert({
            "coin": coin,
            "net_position": net,
            "last_update_ts": now_iso()
        }, on_conflict="coin").execute()
    except Exception as e:
        log.error(f"save_bot_position: {e}")

def save_trader_position(trader_id: int, coin: str, net: float):
    try:
        db("trader_position_state").upsert({
            "trader_id": trader_id,
            "coin": coin,
            "net_position": net,
            "last_update_ts": now_iso()
        }, on_conflict="trader_id,coin").execute()
    except Exception as e:
        log.error(f"save_trader_position: {e}")

def insert_fill(trader_id: int, ts: str, coin: str, side: str, price, size, unique_key: str, raw: dict) -> bool:
    try:
        db("trader_fills").insert({
            "trader_id": trader_id, "ts": ts, "coin": coin,
            "side": side, "price": price, "size": size,
            "unique_fill_key": unique_key, "raw_json": raw
        }).execute()
        return True
    except Exception:
        return False  # duplicate key = already processed

def insert_decision(row: dict) -> Optional[int]:
    try:
        res = db("decisions").insert(row).execute()
        return res.data[0]["decision_id"]
    except Exception as e:
        log.error(f"insert_decision: {e}")
        return None

def insert_execution(row: dict):
    try:
        db("executions").insert(row).execute()
    except Exception as e:
        log.error(f"insert_execution: {e}")

def insert_snapshot(row: dict):
    try:
        db("snapshots").insert(row).execute()
    except Exception as e:
        log.error(f"insert_snapshot: {e}")

def upsert_market_features(coin: str, bucket: str, features: dict):
    try:
        db("market_features").upsert({
            "ts_bucket": bucket,
            "coin": coin,
            **features
        }, on_conflict="ts_bucket,coin").execute()
    except Exception as e:
        log.error(f"upsert_market_features: {e}")

def upsert_trader_metrics(trader_id: int, date: str, metrics: dict):
    try:
        db("trader_metrics_daily").upsert({
            "trader_id": trader_id,
            "date": date,
            **metrics
        }, on_conflict="trader_id,date").execute()
    except Exception as e:
        log.error(f"upsert_trader_metrics: {e}")

# ─────────────────────────────────────────────────
# GEMINI AI GATE (async, non-blocking)
# ─────────────────────────────────────────────────
GEMINI_SCHEMA = {
    "type": "object",
    "properties": {
        "action":              {"type": "string", "enum": ["COPY", "COPY_REDUCED", "REJECT", "PAUSE"]},
        "size_multiplier":     {"type": "number", "minimum": 0, "maximum": 1},
        "leverage_cap":        {"type": "number", "minimum": 0, "maximum": 50},
        "comment":             {"type": "string"},
        "why_tags":            {"type": "array", "items": {"type": "string"}, "minItems": 0, "maxItems": 6},
        "reason":              {"type": "string"},
        "confidence":          {"type": "number", "minimum": 0, "maximum": 1}
    },
    "required": ["action", "size_multiplier", "leverage_cap", "comment", "why_tags", "reason", "confidence"]
}

def _gemini_call_sync(context: dict) -> dict:
    if not GEMINI_API_KEY:
        return _ai_fallback("No Gemini API key configured", ["no-key"])

    url = (f"https://generativelanguage.googleapis.com/v1beta/models/"
           f"{GEMINI_MODEL}:generateContent?key={GEMINI_API_KEY}")

    risk_mode = context.get("risk_mode", "NORMAL")
    regime    = context.get("regime_state", "UNKNOWN")
    health    = context.get("trader_health_state", "UNKNOWN")

    system_prompt = (
        "You are a strict risk gate for a perp copy-trading bot on Hyperliquid. "
        "Your job is NOT to generate alpha — it is to FILTER risk. "
        f"Current risk mode: {risk_mode}. Regime: {regime}. Trader health: {health}. "
        "In FROZEN regime: always REJECT. In DEFENSIVE: prefer COPY_REDUCED or REJECT. "
        "Be conservative. Keep comment under 120 chars. Use 2-4 why_tags. "
        "Return ONLY valid JSON matching the schema — no markdown, no extra text."
    )

    payload = {
        "contents": [{"role": "user", "parts": [{"text": system_prompt + "\n\nCONTEXT:\n" + json.dumps(context)}]}],
        "generationConfig": {
            "response_mime_type": "application/json",
            "response_schema": GEMINI_SCHEMA,
            "temperature": 0.15
        }
    }

    try:
        r = requests.post(url, json=payload, timeout=30)
        r.raise_for_status()
        data = r.json()
        txt = data["candidates"][0]["content"]["parts"][0]["text"]
        result = json.loads(txt)
        # validate required fields
        for key in ["action", "size_multiplier", "leverage_cap", "comment", "why_tags", "reason", "confidence"]:
            if key not in result:
                raise ValueError(f"Missing key: {key}")
        return result
    except Exception as e:
        log.warning(f"Gemini error: {e}")
        return _ai_fallback(f"AI error: {str(e)[:80]}", ["ai-error"])

def _ai_fallback(reason: str, tags: list) -> dict:
    return {
        "action": "REJECT", "size_multiplier": 0.0, "leverage_cap": 0,
        "comment": reason[:120], "why_tags": tags, "reason": reason, "confidence": 0.0
    }

async def gemini_decide(context: dict) -> dict:
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(executor, _gemini_call_sync, context)

# ─────────────────────────────────────────────────
# MARKET DATA (Hyperliquid REST)
# ─────────────────────────────────────────────────
def fetch_market_data(coins: list) -> dict:
    """Fetch L2 book + funding for listed coins. Returns features dict."""
    features = {}
    try:
        meta = hl_info.meta()
        all_mids = hl_info.all_mids()
        funding_data = {}
        try:
            # funding via meta_and_asset_ctxs
            ctxs = hl_info.meta_and_asset_ctxs()
            if ctxs and len(ctxs) > 1:
                asset_ctxs = ctxs[1]
                universe = ctxs[0].get("universe", [])
                for i, u in enumerate(universe):
                    name = u.get("name", "")
                    if i < len(asset_ctxs) and asset_ctxs[i]:
                        funding_data[name] = float(asset_ctxs[i].get("funding", 0) or 0)
        except Exception:
            pass

        for coin in coins:
            mid = float(all_mids.get(coin, 0) or 0)
            state.last_price[coin] = mid if mid > 0 else state.last_price.get(coin, 0)

            spread_bps = 0.0
            depth_score = 1.0
            try:
                book = hl_info.l2_snapshot(coin)
                bids = book.get("levels", [[], []])[0]
                asks = book.get("levels", [[], []])[1]
                if bids and asks:
                    best_bid = float(bids[0][0]["px"])
                    best_ask = float(asks[0][0]["px"])
                    if best_bid > 0:
                        spread_bps = ((best_ask - best_bid) / best_bid) * 10000
                    bid_depth = sum(float(b["sz"]) for b in bids[:5]) if bids else 0
                    ask_depth = sum(float(a["sz"]) for a in asks[:5]) if asks else 0
                    depth_score = min(bid_depth, ask_depth)
            except Exception:
                pass

            funding = funding_data.get(coin, 0.0)
            features[coin] = {
                "mid": mid,
                "spread_bps": spread_bps,
                "depth_score": depth_score,
                "funding": funding,
                "thin_liquidity": spread_bps > get("spread_max_bps", 50.0),
            }

    except Exception as e:
        log.warning(f"fetch_market_data error: {e}")

    return features

# ─────────────────────────────────────────────────
# REGIME ENGINE
# ─────────────────────────────────────────────────
def compute_regime(coin: str, features: dict) -> str:
    """
    Returns: NORMAL / DEFENSIVE / AGGRESSIVE / FROZEN
    Uses spread, funding extremes, depth as proxies.
    Richer regime (EMA/ATR) added as market_features accumulate in DB.
    """
    if not get("enable_regime", True):
        return get("risk_mode", "NORMAL")

    f = features.get(coin, {})
    spread   = f.get("spread_bps", 0)
    funding  = abs(f.get("funding", 0))
    thin     = f.get("thin_liquidity", False)

    # FROZEN conditions
    if spread > 100 or funding > 0.005:   # >0.5% per 8h = extreme
        return "FROZEN"

    # DEFENSIVE conditions
    if thin or spread > get("spread_max_bps", 50) or funding > 0.002:
        return "DEFENSIVE"

    # Market looks normal
    return "NORMAL"

# ─────────────────────────────────────────────────
# TRADER HEALTH ENGINE
# ─────────────────────────────────────────────────
def compute_trader_health(wallet_addr: str) -> tuple[float, str]:
    """
    Returns (health_score 0-1, health_state GOOD/WATCH/BAD)
    Uses in-memory fill history.
    """
    if not get("enable_trader_health", True):
        return 1.0, "GOOD"

    history = list(state.fills_history[wallet_addr])
    if len(history) < 5:
        return 0.75, "WATCH"   # not enough data yet

    # win rate (estimate: more closes with positive net than negative)
    # We track fills not closed PnL directly, so we use size consistency as proxy
    sizes = [h["sz"] for h in history]
    avg_sz = sum(sizes) / len(sizes) if sizes else 1
    sz_std = math.sqrt(sum((s - avg_sz)**2 for s in sizes) / len(sizes)) if len(sizes) > 1 else 0
    size_vol = sz_std / avg_sz if avg_sz > 0 else 1.0   # coefficient of variation

    # behavior change: compare last 5 vs previous 10
    recent_sz  = sum(h["sz"] for h in history[-5:]) / 5
    older_sz   = sum(h["sz"] for h in history[-15:-5]) / 10 if len(history) >= 15 else recent_sz
    behavior_change = abs(recent_sz - older_sz) / (older_sz + 1e-9)

    # frequency: fills per day
    if len(history) >= 2:
        span_hours = (now_ts() - history[0]["ts"]) / 3600
        freq = len(history) / max(span_hours, 1) * 24
    else:
        freq = 1.0

    # health score (simple composite)
    score = 1.0
    if size_vol > 2.0:    score -= 0.3    # erratic sizing
    if behavior_change > 1.5: score -= 0.3   # sudden behavior shift
    if freq > 50:         score -= 0.2    # overtrading
    score = max(0.0, min(1.0, score))

    if score >= 0.7:
        state_label = "GOOD"
    elif score >= 0.4:
        state_label = "WATCH"
    else:
        state_label = "BAD"

    return round(score, 3), state_label

# ─────────────────────────────────────────────────
# CORRELATION / EXPOSURE ENGINE
# ─────────────────────────────────────────────────
def get_cluster(coin: str) -> str:
    return state.clusters.get(coin.upper(), "OTHER")

def compute_exposure(equity: float) -> dict:
    """Compute current bot exposure by coin and cluster."""
    by_coin = {}
    by_cluster = defaultdict(float)

    for coin, net in state.bot_pos.items():
        if net == 0:
            continue
        price = state.last_price.get(coin, 0)
        notional = abs(net) * price
        pct = (notional / equity * 100) if equity > 0 else 0
        by_coin[coin] = {"notional": notional, "pct": pct, "net": net}
        cluster = get_cluster(coin)
        by_cluster[cluster] += pct

    return {"by_coin": by_coin, "by_cluster": dict(by_cluster)}

def check_exposure_limits(coin: str, delta: float, equity: float) -> tuple[bool, str]:
    """
    Returns (ok, reason). ok=True means trade is within exposure limits.
    """
    if not get("enable_correlation", True):
        return True, ""

    if equity <= 0:
        return False, "equity_unknown"

    price = state.last_price.get(coin, 0)
    if price <= 0:
        return True, ""  # can't check without price, allow

    new_net = state.bot_pos.get(coin, 0) + delta
    new_notional = abs(new_net) * price
    new_pct = new_notional / equity * 100

    max_pos_pct = get("max_position_pct_equity", 5.0)
    if new_pct > max_pos_pct:
        return False, f"pos_cap_{coin}_{new_pct:.1f}pct_gt_{max_pos_pct}pct"

    # cluster cap
    cluster = get_cluster(coin)
    exposure = compute_exposure(equity)
    cluster_pct = exposure["by_cluster"].get(cluster, 0)
    # approximate new cluster exposure
    current_coin_pct = exposure["by_coin"].get(coin, {}).get("pct", 0)
    new_cluster_pct = cluster_pct - current_coin_pct + new_pct
    max_cluster = get("max_exposure_per_cluster_pct_equity", 15.0)
    if new_cluster_pct > max_cluster:
        return False, f"cluster_cap_{cluster}_{new_cluster_pct:.1f}pct_gt_{max_cluster}pct"

    # total exposure cap
    total = sum(v["pct"] for v in exposure["by_coin"].values())
    total_new = total - exposure["by_coin"].get(coin, {}).get("pct", 0) + new_pct
    max_total = get("max_total_exposure_pct_equity", 25.0)
    if total_new > max_total:
        return False, f"total_cap_{total_new:.1f}pct_gt_{max_total}pct"

    return True, ""

# ─────────────────────────────────────────────────
# POSITION MIRROR ENGINE
# ─────────────────────────────────────────────────
def compute_mirror_delta(wallet_addr: str, coin: str, trader_cfg: dict,
                          health_score: float, regime: str, ai_confidence: float) -> float:
    """
    Target-based mirror: delta = B_target - B_current
    B_target = T_pos * multiplier * health * regime_factor * ai_confidence
    """
    t_pos = state.trader_pos[wallet_addr].get(coin, 0)
    multiplier = float(trader_cfg.get("size_multiplier", 0.1))

    regime_factor = {
        "NORMAL": 1.0,
        "DEFENSIVE": 0.5,
        "AGGRESSIVE": 1.0,  # we don't size up beyond 1.0 for safety
        "FROZEN": 0.0,
    }.get(regime, 1.0)

    health_factor = max(0.0, min(1.0, health_score))
    conf_factor   = max(0.0, min(1.0, ai_confidence))

    b_target = t_pos * multiplier * health_factor * regime_factor * conf_factor
    b_current = state.bot_pos.get(coin, 0)
    delta = b_target - b_current

    return delta

# ─────────────────────────────────────────────────
# EQUITY FETCH
# ─────────────────────────────────────────────────
def fetch_equity() -> float:
    try:
        state_data = hl_info.user_state(MY_ADDRESS)
        return float(state_data.get("marginSummary", {}).get("accountValue", 0) or 0)
    except Exception as e:
        log.warning(f"fetch_equity failed: {e}")
        return 0.0

# ─────────────────────────────────────────────────
# EXECUTION ENGINE
# ─────────────────────────────────────────────────
def execute_order(decision_id: int, coin: str, side: str, size: float,
                   leverage: int, order_style: str, fill_px: float) -> str:
    """
    Returns client_order_id. Handles MARKET and LIMIT styles.
    """
    client_order_id = f"cb_{decision_id}_{coin}_{side}_{int(now_ts())}"
    is_buy = (side == "BUY")
    mode = get("mode", "SHADOW")

    if mode != "LIVE":
        insert_execution({
            "decision_id": decision_id,
            "client_order_id": client_order_id,
            "ts_sent": now_iso(),
            "status": "SHADOW",
            "fills_json": {"shadow": True},
            "avg_fill_price": fill_px,
            "error": None
        })
        log.info(f"[SHADOW] {side} {size:.6f} {coin} @ ~{fill_px}")
        return client_order_id

    # LIVE execution
    try:
        if leverage > 0:
            hl_exchange.update_leverage(leverage, coin, is_cross=True)

        price = state.last_price.get(coin, 0)
        slippage_cap = get("slippage_cap_pct", 2.0) / 100

        if order_style == "LIMIT" and price > 0:
            # Post limit slightly inside spread
            limit_px = price * (1 + 0.0002) if is_buy else price * (1 - 0.0002)
            resp = hl_exchange.order(
                coin, is_buy, size, limit_px,
                {"limit": {"tif": "Gtc"}},
                reduce_only=False
            )
        else:
            # Market with slippage cap
            resp = hl_exchange.market_open(coin, is_buy, size, slippage=slippage_cap)

        insert_execution({
            "decision_id": decision_id,
            "client_order_id": client_order_id,
            "ts_sent": now_iso(),
            "status": "SENT",
            "fills_json": resp if isinstance(resp, dict) else {"raw": str(resp)},
            "avg_fill_price": None,
            "error": None
        })

        log.info(f"[LIVE] Executed {side} {size:.6f} {coin}")
        wa_send(f"✅ EXECUTED {side} {size:.6f} {coin}\nOrder: {client_order_id}")

    except Exception as e:
        log.error(f"Execution error: {e}")
        insert_execution({
            "decision_id": decision_id,
            "client_order_id": client_order_id,
            "ts_sent": now_iso(),
            "status": "ERROR",
            "fills_json": {},
            "avg_fill_price": None,
            "error": str(e)[:500]
        })
        wa_send(f"🚨 EXEC ERROR {coin} {side}: {str(e)[:100]}")

    return client_order_id

# ─────────────────────────────────────────────────
# CORE DECISION PIPELINE
# ─────────────────────────────────────────────────
async def process_fill(wallet_addr: str, fill: dict, trader_cfg: dict):
    """
    Full pipeline for a single trader fill:
    ingest → mirror delta → regime → health → exposure → AI → execute
    """
    coin = (fill.get("coin") or "").upper()
    side = "BUY" if str(fill.get("side", "")).upper().startswith("B") else "SELL"
    px   = float(fill.get("px") or 0)
    sz   = float(fill.get("sz") or 0)
    ts   = now_iso()

    if sz <= 0:
        return

    # Allowlist check
    allowlist = get("allowlist", set())
    if allowlist and coin not in allowlist:
        log.debug(f"Skipping {coin} - not in allowlist")
        return

    trader_id = state.trader_ids.get(wallet_addr)
    if not trader_id:
        return

    # Update trader position state
    signed_sz = sz if side == "BUY" else -sz
    state.trader_pos[wallet_addr][coin] += signed_sz
    save_trader_position(trader_id, coin, state.trader_pos[wallet_addr][coin])

    # Track for health scoring
    state.fills_history[wallet_addr].append({
        "ts": now_ts(), "coin": coin, "side": side, "sz": sz
    })

    # Update price cache
    if px > 0:
        state.last_price[coin] = px

    # ── Regime ──────────────────────────────────
    regime = compute_regime(coin, state.features)
    global_risk = get("risk_mode", "NORMAL")
    # Use stricter of global setting vs regime
    severity = ["NORMAL", "DEFENSIVE", "AGGRESSIVE", "FROZEN"]
    eff_regime = regime if severity.index(regime) >= severity.index(global_risk) else global_risk
    if eff_regime == "AGGRESSIVE":
        eff_regime = "NORMAL"  # never auto-upgrade to aggressive without explicit user override

    # ── Trader Health ────────────────────────────
    health_score, health_state = compute_trader_health(wallet_addr)

    # ── Mirror Delta ─────────────────────────────
    equity = await asyncio.get_event_loop().run_in_executor(executor, fetch_equity)

    # ── Build AI Context ─────────────────────────
    f = state.features.get(coin, {})
    context = {
        "ts": ts,
        "trader_wallet": wallet_addr,
        "trader_label": trader_cfg.get("label", ""),
        "coin": coin,
        "side": side,
        "fill_px": px,
        "fill_sz": sz,
        "trader_net_pos": state.trader_pos[wallet_addr].get(coin, 0),
        "bot_net_pos": state.bot_pos.get(coin, 0),
        "regime_state": eff_regime,
        "global_risk_mode": global_risk,
        "trader_health_score": health_score,
        "trader_health_state": health_state,
        "spread_bps": f.get("spread_bps", 0),
        "funding": f.get("funding", 0),
        "thin_liquidity": f.get("thin_liquidity", False),
        "bot_equity_usd": equity,
        "cluster": get_cluster(coin),
        "size_multiplier_cfg": float(trader_cfg.get("size_multiplier", 0.1)),
        "max_leverage_cfg": int(trader_cfg.get("max_leverage", 3)),
        "bot_mode": get("mode", "SHADOW"),
    }

    # ── AI Gate ──────────────────────────────────
    ai = await gemini_decide(context)
    ai_action     = ai.get("action", "REJECT")
    ai_conf       = float(ai.get("confidence", 0))
    ai_mult       = float(ai.get("size_multiplier", 0))
    ai_lev        = int(float(ai.get("leverage_cap", 0)))
    ai_comment    = ai.get("comment", "")
    ai_tags       = ai.get("why_tags", [])

    # ── Hard Overrides ────────────────────────────
    if not get("trading_enabled", True):
        ai_action = "PAUSE"
        ai_mult   = 0.0

    if eff_regime == "FROZEN":
        ai_action = "REJECT"
        ai_mult   = 0.0

    if health_state == "BAD":
        ai_action = "REJECT"
        ai_mult   = 0.0

    # ── Final sizing ──────────────────────────────
    final_action = ai_action
    delta = compute_mirror_delta(wallet_addr, coin, trader_cfg, health_score, eff_regime, ai_conf * ai_mult)
    final_sz = abs(delta)
    exec_side = "BUY" if delta > 0 else "SELL"
    final_lev = min(ai_lev if ai_lev > 0 else int(trader_cfg.get("max_leverage", 3)),
                    get("max_leverage", 3))

    # ── Liquidity check ───────────────────────────
    rule_overrides = {}
    if get("enable_liquidity_checks", True) and f.get("thin_liquidity", False):
        final_action = "REJECT"
        final_sz = 0.0
        rule_overrides["liquidity_block"] = True

    # ── Exposure check ────────────────────────────
    if final_action in ("COPY", "COPY_REDUCED") and final_sz > 0:
        ok, exp_reason = check_exposure_limits(coin, delta, equity)
        if not ok:
            final_action = "REJECT"
            final_sz = 0.0
            rule_overrides["exposure_block"] = exp_reason

    # ── Persist decision ──────────────────────────
    decision_id = insert_decision({
        "ts": ts,
        "trader_id": trader_id,
        "coin": coin,
        "side": exec_side,
        "event_ref": f"{fill.get('time')}|{coin}|{fill.get('tid')}|{fill.get('hash')}",
        "context_json": context,
        "ai_json": ai,
        "ai_action": ai_action,
        "ai_confidence": ai_conf,
        "ai_comment": ai_comment,
        "ai_tags": ai_tags,
        "final_action": final_action,
        "final_size": final_sz,
        "final_leverage": final_lev,
        "final_order_style": get("order_style", "HYBRID"),
        "risk_mode": eff_regime,
        "rule_overrides": rule_overrides
    })

    # ── Log to Sheets ─────────────────────────────
    sheets_post({
        "ts": ts,
        "type": "DECISION",
        "trader": wallet_addr,
        "coin": coin,
        "side": exec_side,
        "fill_px": px,
        "fill_sz": sz,
        "final_action": final_action,
        "final_sz": final_sz,
        "mode": get("mode", "SHADOW"),
        "risk_mode": eff_regime,
        "ai_comment": ai_comment,
        "ai_tags": ai_tags,
        "reason": ai.get("reason", ""),
    })

    # ── WhatsApp alert ────────────────────────────
    emoji = "✅" if final_action.startswith("COPY") else ("⏸" if final_action == "PAUSE" else "🛑")
    wa_send(
        f"{emoji} {final_action} | {coin} {exec_side}\n"
        f"Trader: {trader_cfg.get('label', wallet_addr[:10])}\n"
        f"Size: {final_sz:.5f} | Lev: {final_lev}x\n"
        f"Regime: {eff_regime} | Health: {health_state}\n"
        f"AI: {ai_comment}\nTags: {', '.join(ai_tags[:4])}"
    )

    log.info(f"Decision: {final_action} {coin} {exec_side} sz={final_sz:.6f} regime={eff_regime} health={health_state}")

    # ── Execute ───────────────────────────────────
    if final_action in ("COPY", "COPY_REDUCED") and final_sz > 0 and decision_id:
        execute_order(decision_id, coin, exec_side, final_sz, final_lev, get("order_style", "HYBRID"), px)

        # Update bot position state
        signed_exec = final_sz if exec_side == "BUY" else -final_sz
        state.bot_pos[coin] = state.bot_pos.get(coin, 0) + signed_exec
        save_bot_position(coin, state.bot_pos[coin])

# ─────────────────────────────────────────────────
# SNAPSHOT SCHEDULER
# ─────────────────────────────────────────────────
async def run_snapshot():
    equity = await asyncio.get_event_loop().run_in_executor(executor, fetch_equity)
    exposure = compute_exposure(equity)
    risk_mode = get("risk_mode", "NORMAL")
    mode = get("mode", "SHADOW")

    row = {
        "ts": now_iso(),
        "equity": equity,
        "pnl_1h": None,
        "pnl_24h": None,
        "drawdown_24h": None,
        "exposure_by_coin": exposure["by_coin"],
        "exposure_by_cluster": exposure["by_cluster"],
        "risk_mode": risk_mode,
        "mode": mode,
        "notes": f"active_traders={len(state.traders)}"
    }

    insert_snapshot(row)

    sheets_post({
        "type": "SNAPSHOT",
        "ts": now_iso(),
        "equity": equity,
        "pnl_1h": None,
        "pnl_24h": None,
        "drawdown_24h": None,
        "mode": mode,
        "risk_mode": risk_mode,
        "exposure_by_coin": exposure["by_coin"],
        "exposure_by_cluster": exposure["by_cluster"],
        "notes": row["notes"]
    })

    coins_str = ", ".join(f"{c}:{v['net']:.4f}" for c, v in exposure["by_coin"].items()) or "none"
    wa_send(
        f"📊 SNAPSHOT | {mode} | Equity: ${equity:,.2f}\n"
        f"Risk: {risk_mode} | Traders: {len(state.traders)}\n"
        f"Positions: {coins_str}"
    )
    log.info(f"Snapshot: equity={equity:.2f} mode={mode}")

# ─────────────────────────────────────────────────
# RANKING SCHEDULER
# ─────────────────────────────────────────────────
async def run_trader_rankings():
    today = datetime.date.today().isoformat()
    for t in state.traders:
        wallet_addr = t["wallet"]
        trader_id = state.trader_ids.get(wallet_addr)
        if not trader_id:
            continue
        health_score, health_state = compute_trader_health(wallet_addr)
        fills = list(state.fills_history[wallet_addr])
        sizes = [h["sz"] for h in fills]
        avg_sz = sum(sizes) / len(sizes) if sizes else 0
        sz_vol = 0.0
        if len(sizes) > 1:
            mean = avg_sz
            sz_vol = math.sqrt(sum((s - mean)**2 for s in sizes) / len(sizes)) / (mean + 1e-9)

        metrics = {
            "health_score": health_score,
            "rank_score": health_score,   # simple for now; enriched as history grows
            "pnl": None,
            "drawdown": None,
            "winrate": None,
            "expectancy": None,
            "avg_rr": None,
            "size_volatility": round(sz_vol, 4),
            "leverage_variance": None,
            "behavior_change_score": None,
        }
        await asyncio.get_event_loop().run_in_executor(
            executor, upsert_trader_metrics, trader_id, today, metrics
        )

    # Push rankings to Sheets
    try:
        res = sb.schema("copybot").table("v_trader_latest_rank").select("*").execute()
        if res.data:
            for i, r in enumerate(res.data, 1):
                sheets_post({
                    "type": "RANKING",
                    "ts": now_iso(),
                    "rank": i,
                    "wallet": r.get("wallet"),
                    "label": r.get("label"),
                    "rank_score": r.get("rank_score"),
                    "health_score": r.get("health_score"),
                    "pnl": r.get("pnl"),
                    "drawdown": r.get("drawdown"),
                    "winrate": r.get("winrate"),
                    "expectancy": r.get("expectancy"),
                    "avg_rr": r.get("avg_rr"),
                    "behavior_change_score": r.get("behavior_change_score"),
                })
    except Exception as e:
        log.warning(f"Rankings push failed: {e}")

    log.info("Trader rankings updated")

# ─────────────────────────────────────────────────
# MARKET FEATURES REFRESH
# ─────────────────────────────────────────────────
async def refresh_market_features():
    coins = list({f["wallet"] for f in state.traders})  # not coins, fix:
    tracked_coins = set()
    for fills_d in state.fills_history.values():
        for f in fills_d:
            tracked_coins.add(f["coin"])
    # Also add allowlist
    tracked_coins |= get("allowlist", set())
    if not tracked_coins:
        tracked_coins = {"BTC", "ETH", "SOL"}

    features = await asyncio.get_event_loop().run_in_executor(
        executor, fetch_market_data, list(tracked_coins)
    )
    state.features.update(features)

    bucket = datetime.datetime.utcnow().replace(minute=0, second=0, microsecond=0).isoformat() + "Z"
    for coin, f in features.items():
        await asyncio.get_event_loop().run_in_executor(executor, upsert_market_features, coin, bucket, {
            "spread_bps": f.get("spread_bps"),
            "depth_score": f.get("depth_score"),
            "funding": f.get("funding"),
        })

# ─────────────────────────────────────────────────
# CONFIG REFRESH
# ─────────────────────────────────────────────────
async def refresh_config(ws):
    cfg = await asyncio.get_event_loop().run_in_executor(executor, sheets_get_config)
    if not cfg:
        log.warning("Config fetch failed, using last known settings")
        return

    state.settings = parse_config(cfg)
    new_traders = [t for t in cfg.get("traders", []) if t.get("enabled")]

    # Upsert traders to DB and cache IDs
    for t in new_traders:
        tid = await asyncio.get_event_loop().run_in_executor(
            executor, upsert_trader, t["wallet"], t.get("label", "")
        )
        state.trader_ids[t["wallet"]] = tid

    # Subscribe to new wallets
    for t in new_traders:
        if t["wallet"] not in state.subscribed:
            await ws.send(json.dumps({
                "method": "subscribe",
                "subscription": {"type": "userFills", "user": t["wallet"], "aggregateByTime": True}
            }))
            state.subscribed.add(t["wallet"])
            log.info(f"Subscribed to fills for {t['wallet'][:12]}...")

    # Unsubscribe from removed wallets
    new_wallets = {t["wallet"] for t in new_traders}
    for old_wallet in list(state.subscribed):
        if old_wallet not in new_wallets:
            await ws.send(json.dumps({
                "method": "unsubscribe",
                "subscription": {"type": "userFills", "user": old_wallet}
            }))
            state.subscribed.discard(old_wallet)
            log.info(f"Unsubscribed from {old_wallet[:12]}")

    state.traders = new_traders
    state.last_cfg_ts = now_ts()
    log.info(f"Config refreshed: {len(state.traders)} traders, mode={state.settings.get('mode')}, risk={state.settings.get('risk_mode')}")

# ─────────────────────────────────────────────────
# MAIN WEBSOCKET LOOP (with reconnect)
# ─────────────────────────────────────────────────
RECONNECT_DELAYS = [5, 10, 30, 60, 120]   # progressive backoff seconds

async def run_bot():
    attempt = 0
    while True:
        delay = RECONNECT_DELAYS[min(attempt, len(RECONNECT_DELAYS) - 1)]
        if attempt > 0:
            log.warning(f"Reconnecting in {delay}s (attempt {attempt})...")
            wa_send(f"⚠️ CopyBot reconnecting in {delay}s (attempt {attempt})")
            await asyncio.sleep(delay)

        try:
            log.info(f"Connecting to {WS_URL}...")
            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=30,
                close_timeout=10,
                max_size=2**23
            ) as ws:
                attempt = 0   # reset on successful connect
                log.info("WebSocket connected")
                wa_send(f"✅ CopyBot online | {NETWORK} | {MY_ADDRESS[:12]}...")

                # Initial setup
                await refresh_config(ws)
                await refresh_market_features()
                load_bot_positions()

                last_market_refresh = now_ts()
                last_snapshot = now_ts()
                last_ranking  = now_ts()

                while True:
                    now = now_ts()

                    # Config refresh
                    refresh_secs = state.settings.get("config_refresh_seconds", 120)
                    if now - state.last_cfg_ts > refresh_secs:
                        await refresh_config(ws)

                    # Market features refresh (every 5 min)
                    if now - last_market_refresh > 300:
                        await refresh_market_features()
                        last_market_refresh = now

                    # Snapshot
                    snap_secs = state.settings.get("snapshot_minutes", 60) * 60
                    if now - last_snapshot > snap_secs:
                        await run_snapshot()
                        last_snapshot = now

                    # Rankings (every 6h)
                    if now - last_ranking > 21600:
                        await run_trader_rankings()
                        last_ranking = now

                    # Wait for message (with timeout so we can run schedulers)
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=10)
                    except asyncio.TimeoutError:
                        # Send ping every 10s to keep connection alive
                        try:
                            await ws.send(json.dumps({"method": "ping"}))
                        except Exception:
                            break
                        continue

                    try:
                        msg = json.loads(raw)
                    except Exception:
                        continue

                    channel = msg.get("channel")

                    # Skip pings and non-fill messages
                    if channel != "userFills":
                        continue

                    data = msg.get("data", {})
                    if data.get("isSnapshot"):
                        continue

                    user  = (data.get("user") or "").lower()
                    fills = data.get("fills") or []

                    trader_cfg = next(
                        (t for t in state.traders if t["wallet"].lower() == user), None
                    )
                    if not trader_cfg:
                        continue

                    for fill in fills:
                        # Dedup
                        ukey = f"{fill.get('time')}|{fill.get('coin')}|{fill.get('tid')}|{fill.get('hash')}"
                        if ukey in state.processed:
                            continue
                        state.processed.add(ukey)

                        # Store fill
                        tid = state.trader_ids.get(trader_cfg["wallet"])
                        if tid:
                            stored = await asyncio.get_event_loop().run_in_executor(
                                executor, insert_fill,
                                tid, now_iso(),
                                (fill.get("coin") or "").upper(),
                                "BUY" if str(fill.get("side", "")).upper().startswith("B") else "SELL",
                                fill.get("px"), float(fill.get("sz") or 0),
                                ukey, fill
                            )
                            if not stored:
                                continue  # DB says duplicate

                        # Full pipeline (non-blocking)
                        asyncio.create_task(process_fill(trader_cfg["wallet"], fill, trader_cfg))

        except (ConnectionClosedError, ConnectionClosedOK, OSError) as e:
            log.warning(f"WS connection lost: {e}")
            attempt += 1
        except Exception as e:
            log.error(f"Unexpected error in main loop: {e}", exc_info=True)
            attempt += 1

# ─────────────────────────────────────────────────
# ENTRYPOINT
# ─────────────────────────────────────────────────
if __name__ == "__main__":
    log.info("=" * 60)
    log.info("  HL CopyBot starting up")
    log.info(f"  Network:  {NETWORK}")
    log.info(f"  Address:  {MY_ADDRESS}")
    log.info(f"  Sheets:   {'connected' if SHEETS_WEBHOOK_URL else 'not configured'}")
    log.info(f"  WhatsApp: {'connected' if WA_TOKEN else 'not configured'}")
    log.info(f"  Gemini:   {'connected' if GEMINI_API_KEY else 'not configured'}")
    log.info("=" * 60)

    # Pre-load dedup keys from DB (restart safety)
    state.processed = load_processed_keys()

    asyncio.run(run_bot())