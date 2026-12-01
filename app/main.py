import asyncio
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import smtplib
import sqlite3
import time
import threading
import unicodedata
from email.message import EmailMessage
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
import psycopg
from cryptography.fernet import Fernet, InvalidToken
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse
from starlette.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

ROOT = Path(__file__).resolve().parent
DB_PATH = os.getenv("DATABASE_PATH", str(ROOT.parent / "market-search.db"))
DATABASE_URL = os.getenv("DATABASE_URL", "").replace("postgres://", "postgresql://", 1)
USE_POSTGRES = DATABASE_URL.startswith(("postgres://", "postgresql://"))
PLATFORMS = ["Vinted", "Plick", "Sellpy", "Tradera", "Depop", "Grailed", "Ekvinta"]
PLATFORM_KEYS = {"Vinted":"VINTED", "Plick":"PLICK", "Sellpy":"SELLPY", "Depop":"DEPOP", "Grailed":"GRAILED"}
MARKET_TO_PLATFORM = {"vinted sverige":"Vinted","plick sverige":"Plick","sellpy sverige":"Sellpy","tradera sverige":"Tradera","depop":"Depop","depop uk":"Depop","depop us":"Depop","grailed":"Grailed","ekvinta":"Ekvinta","ekvinta eu":"Ekvinta"}
PLATFORM_TO_MARKET = {"Vinted":"Vinted Sverige","Plick":"Plick Sverige","Sellpy":"Sellpy Sverige","Tradera":"Tradera Sverige","Depop":"Depop","Grailed":"Grailed","Ekvinta":"Ekvinta"}
DB_LOCK = asyncio.Lock()
SCHEDULER_GROUP_SEMAPHORE = asyncio.Semaphore(3)
LAST_METRIC_PRUNE = 0.0
FX_CACHE: dict[str,tuple[float,float]] = {}
VINTED_SESSION = None
VINTED_SESSION_LOCK = threading.Lock()
VINTED_FACET_CACHE: dict[tuple[str,str],tuple[float,list[dict[str,Any]]]] = {}
VINTED_CATALOG_CACHE: tuple[float,list[dict[str,Any]]] | None = None
PLICK_OPTION_CACHE: tuple[float,dict[str,list[dict[str,str]]]] | None = None
PLICK_SIZE_OPTION_CACHE: dict[tuple[str,...],tuple[float,list[dict[str,str]]]] = {}
SELLPY_FACET_CACHE: dict[str,tuple[float,dict[str,list[str]]]] = {}
TRADERA_CATEGORY_CACHE: tuple[float,list[dict[str,Any]]] | None = None
TRADERA_CATEGORY_TTL = 86400
SELLPY_DEFAULTS = {"application_id":"M6WNFR0LVI","search_key":"313e09c3b00b6e2da5dbe382cd1c8f4b"}
GRAILED_DEFAULTS = {"application_id":"MNRWEFSS2Q","search_key":"c89dbaddf15fe70e1941a109bf7c2a3d"}
GRAILED_FACET_CACHE: dict[str,tuple[float,dict[str,dict[str,int]]]] = {}
DEPOP_SIZE_CACHE: tuple[float,dict[str,list[str]]] | None = None
EKVINTA_API_BASE = "https://ekvinta.com/wp-json/wc/store/v1"
EKVINTA_CATALOG_CACHE: tuple[float,dict[str,Any]] | None = None
SELLPY_INDEXES = {"newest":"prod_marketItem_se_saleStartedAt_desc","cheapest":"prod_marketItem_se_price_asc","expensive":"prod_marketItem_se_price_desc_virtual"}
GRAILED_INDEXES = {"newest":"Listing_by_date_added_production","cheapest":"Listing_by_low_price_production","expensive":"Listing_by_high_price_production"}
CATEGORY_GROUPS = [
    ("Tröjor & hoodies", ("tröja", "tröjor", "tjocktröja", "tjocktröjor", "hoodie", "hoodies", "sweatshirt", "sweatshirts", "sweater", "jumper", "kofta", "koftor", "stickat", "cardigan", "knitwear", "sweaters", "knits", "crewnecks", "pullovers")),
    ("Jeans & byxor", ("jeans", "denim", "byxa", "byxor", "trousers", "pants", "chinos", "leggings", "bottoms", "joggers")),
    ("Skjortor & blusar", ("skjorta", "skjortor", "shirt", "shirts", "blus", "blusar", "blouse", "blouses", "button ups", "button up", "polos", "polo shirts")),
    ("T-shirts & toppar", ("t-shirt", "t-shirts", "tshirt", "tshirts", "toppar", "topp", "tops", "tank tops", "sleeveless", "short sleeve shirts", "jerseys")),
    ("Jackor & ytterkläder", ("jacka", "jackor", "jacket", "jackets", "ytterkläder", "outerwear", "kappa", "kappor", "coat", "coats", "parka", "väst", "västar", "light jackets", "bombers", "bomber jackets", "leather jackets", "blazers", "suits", "tuxedos")),
    ("Klänningar", ("klänning", "klänningar", "dress", "dresses")),
    ("Kjolar", ("kjol", "kjolar", "skirt", "skirts", "maxi", "midi", "mini")),
    ("Shorts", ("shorts", "short")),
    ("Skor", ("skor", "sko", "shoes", "shoe", "sneakers", "sneaker", "boots", "stövlar", "stövel", "kängor", "känga", "sandaler", "sandal", "loafers", "pumps", "ballerinaskor", "tofflor", "footwear", "flats", "heels", "mules", "platforms", "slip ons")),
    ("Väskor", ("väskor", "väska", "bags", "bag", "handväskor", "ryggsäckar", "backpacks", "plånböcker", "clutches", "messengers satchels", "luggage travel")),
    ("Accessoarer", ("accessoarer", "accessories", "smycken", "jewelry", "klockor", "watches", "halsdukar", "hattar", "bälten", "solglasögon", "belts", "glasses", "gloves", "scarves", "hats", "sunglasses", "necklaces", "rings", "wallets", "ties pocketsquares")),
    ("Underkläder", ("underkläder", "underwear", "lingerie", "bh", "bh:ar", "strumpor")),
    ("Badkläder", ("badkläder", "swimwear", "bikini", "bikinis", "baddräkt")),
    ("Sportkläder", ("sportkläder", "sportswear", "activewear", "träningskläder", "sportkläder", "fotbollsskor")),
    ("Hem & inredning", ("hem", "home", "inredning", "möbler", "furniture", "textilier", "homeware")),
    ("Elektronik", ("elektronik", "electronics", "mobiltelefoner", "datorer", "hörlurar", "kameror", "spel & konsoler")),
    ("Skönhet", ("skönhet", "beauty", "smink", "makeup", "parfym", "hudvård")),
    ("Böcker & media", ("böcker", "books", "media", "filmer", "musik")),
    ("Leksaker & spel", ("leksaker", "toys", "spel", "games", "samlarobjekt", "samlarobjekt")),
]
GENERAL_DEFAULTS = {"theme": "dark", "default_interval_seconds": 300}


class PostgresConnection:
    """Keep the existing small SQL layer usable with PostgreSQL."""
    def __init__(self, connection):
        self.connection = connection

    def execute(self, statement, params=()):
        statement = statement.replace("?", "%s")
        return self.connection.execute(statement, params)

    def __getattr__(self, name):
        return getattr(self.connection, name)


class HybridRow:
    def __init__(self, values, names):
        self.values=tuple(values)
        self.names=tuple(names)
        self.index={name:i for i,name in enumerate(self.names)}

    def __getitem__(self, key):
        return self.values[self.index[key]] if isinstance(key,str) else self.values[key]

    def __iter__(self): return iter(self.values)
    def __len__(self): return len(self.values)
    def keys(self): return self.names


def hybrid_row_factory(cursor):
    names=[column.name for column in cursor.description] if cursor.description else []
    return lambda values: HybridRow(values,names)


@contextmanager
def db():
    if USE_POSTGRES:
        conn = PostgresConnection(psycopg.connect(DATABASE_URL, row_factory=hybrid_row_factory))
    else:
        Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    if USE_POSTGRES:
        with db() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS app_users(
                id BIGSERIAL PRIMARY KEY, code_hash TEXT UNIQUE NOT NULL, display_name TEXT NOT NULL,
                email TEXT NOT NULL DEFAULT '', is_admin INTEGER NOT NULL DEFAULT 0,
                email_digest_last_attempt_at TEXT NOT NULL DEFAULT '',
                is_active INTEGER NOT NULL DEFAULT 1, min_interval_seconds INTEGER NOT NULL DEFAULT 300,
                max_searches INTEGER NOT NULL DEFAULT 3, created_at TEXT NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS user_sessions(
                token_hash TEXT PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,
                expires_at TEXT NOT NULL, created_at TEXT NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS searches(
                id BIGSERIAL PRIMARY KEY, user_id BIGINT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,
                name TEXT NOT NULL, filters TEXT NOT NULL, platforms TEXT NOT NULL, markets TEXT NOT NULL,
                sort TEXT NOT NULL DEFAULT 'newest', interval_seconds INTEGER NOT NULL DEFAULT 300,
                email_notifications_enabled INTEGER NOT NULL DEFAULT 1, last_poll DOUBLE PRECISION NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS items(
                id BIGSERIAL PRIMARY KEY, search_id BIGINT NOT NULL REFERENCES searches(id) ON DELETE CASCADE,
                platform TEXT NOT NULL, source_id TEXT NOT NULL, title TEXT NOT NULL, price DOUBLE PRECISION,
                currency TEXT NOT NULL DEFAULT 'SEK', image TEXT, url TEXT NOT NULL, brand TEXT, size TEXT,
                condition TEXT, color TEXT, material TEXT, status TEXT NOT NULL DEFAULT 'unknown',
                first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, notified INTEGER NOT NULL DEFAULT 0,
                UNIQUE(search_id,platform,source_id))""")
            c.execute("CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL)")
            c.execute("""CREATE TABLE IF NOT EXISTS connector_status(
                platform TEXT PRIMARY KEY,state TEXT NOT NULL,message TEXT NOT NULL,checked_at TEXT NOT NULL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS email_outbox(
                id BIGSERIAL PRIMARY KEY, search_id BIGINT NOT NULL REFERENCES searches(id) ON DELETE CASCADE,
                item_id BIGINT NOT NULL UNIQUE, created_at TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,sent_at TEXT)""")
            c.execute("""CREATE TABLE IF NOT EXISTS api_request_metrics(
                id BIGSERIAL PRIMARY KEY, platform TEXT NOT NULL, endpoint TEXT NOT NULL,
                duration_ms INTEGER NOT NULL, status_code INTEGER, error_type TEXT,
                limit_value INTEGER, remaining_value INTEGER, retry_after TEXT, checked_at TEXT NOT NULL,
                metric_kind TEXT NOT NULL DEFAULT 'http', diagnostic TEXT NOT NULL DEFAULT '')""")
            c.execute("""CREATE TABLE IF NOT EXISTS api_limits(
                platform TEXT PRIMARY KEY, requests_per_minute INTEGER, requests_per_day INTEGER,
                slow_threshold_ms INTEGER NOT NULL DEFAULT 5000)""")
            c.execute("""CREATE TABLE IF NOT EXISTS api_failure_logs(
                id BIGSERIAL PRIMARY KEY, platform TEXT NOT NULL, endpoint TEXT NOT NULL,
                occurred_at TEXT NOT NULL, duration_ms INTEGER NOT NULL, status_code INTEGER,
                error_type TEXT NOT NULL, diagnostic TEXT NOT NULL DEFAULT '')""")
            c.execute("CREATE INDEX IF NOT EXISTS idx_api_failure_logs_order ON api_failure_logs(id DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_api_failure_logs_platform_id ON api_failure_logs(platform,id DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_searches_due ON searches(last_poll,interval_seconds)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_items_search_seen ON items(search_id,first_seen)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_items_search_status_seen ON items(search_id,status,first_seen DESC,id DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_items_search_status_price ON items(search_id,status,price,id)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_items_search_last_seen ON items(search_id,last_seen,id)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_api_metrics_checked ON api_request_metrics(checked_at)")
            c.execute("ALTER TABLE api_request_metrics ADD COLUMN IF NOT EXISTS metric_kind TEXT NOT NULL DEFAULT 'http'")
            c.execute("ALTER TABLE api_request_metrics ADD COLUMN IF NOT EXISTS diagnostic TEXT NOT NULL DEFAULT ''")
            c.execute("ALTER TABLE app_users ADD COLUMN IF NOT EXISTS last_active_at TEXT NOT NULL DEFAULT ''")
            c.execute("ALTER TABLE app_users ADD COLUMN IF NOT EXISTS email_digest_last_attempt_at TEXT NOT NULL DEFAULT ''")
        bootstrap_admin()
        return

    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS searches(id INTEGER PRIMARY KEY, name TEXT NOT NULL, filters TEXT NOT NULL, platforms TEXT NOT NULL, markets TEXT NOT NULL, sort TEXT NOT NULL DEFAULT 'newest', interval_seconds INTEGER NOT NULL DEFAULT 300, email_notifications_enabled INTEGER NOT NULL DEFAULT 1, last_poll REAL NOT NULL DEFAULT 0, created_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY, search_id INTEGER NOT NULL, platform TEXT NOT NULL, source_id TEXT NOT NULL, title TEXT NOT NULL, price REAL, currency TEXT NOT NULL DEFAULT 'SEK', image TEXT, url TEXT NOT NULL, brand TEXT, size TEXT, condition TEXT, color TEXT, material TEXT, status TEXT NOT NULL DEFAULT 'unknown', first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, notified INTEGER NOT NULL DEFAULT 0, UNIQUE(platform,source_id));
        CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS connector_status(platform TEXT PRIMARY KEY,state TEXT NOT NULL,message TEXT NOT NULL,checked_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS email_outbox(id INTEGER PRIMARY KEY,search_id INTEGER NOT NULL,item_id INTEGER NOT NULL UNIQUE,created_at TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT,sent_at TEXT);
        """)
        columns={r[1] for r in c.execute("PRAGMA table_info(searches)")}
        if "email_notifications_enabled" not in columns:
            c.execute("ALTER TABLE searches ADD COLUMN email_notifications_enabled INTEGER NOT NULL DEFAULT 1")
        sql=c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='items'").fetchone()[0]
        if "UNIQUE(platform,source_id)" in sql.replace(" ",""):
            c.executescript("""
            ALTER TABLE items RENAME TO items_old;
            CREATE TABLE items(id INTEGER PRIMARY KEY, search_id INTEGER NOT NULL, platform TEXT NOT NULL, source_id TEXT NOT NULL, title TEXT NOT NULL, price REAL, currency TEXT NOT NULL DEFAULT 'SEK', image TEXT, url TEXT NOT NULL, brand TEXT, size TEXT, condition TEXT, color TEXT, material TEXT, status TEXT NOT NULL DEFAULT 'unknown', first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, notified INTEGER NOT NULL DEFAULT 0, UNIQUE(search_id,platform,source_id));
            INSERT INTO items SELECT * FROM items_old;
            DROP TABLE items_old;
            """)
        c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('general',?)", (json.dumps(GENERAL_DEFAULTS),))
        for row in c.execute("SELECT id,markets,platforms FROM searches").fetchall():
            try: old_markets=json.loads(row["markets"])
            except (TypeError,ValueError): old_markets=[]
            try: old_platforms=json.loads(row["platforms"])
            except (TypeError,ValueError): old_platforms=[]
            cleaned_markets=[]
            cleaned_platforms=[]
            for market in old_markets:
                platform=MARKET_TO_PLATFORM.get(str(market).casefold())
                canonical=PLATFORM_TO_MARKET.get(platform or "")
                if canonical and canonical not in cleaned_markets:
                    cleaned_markets.append(canonical)
                    cleaned_platforms.append(platform)
            if not cleaned_platforms:
                for platform in old_platforms:
                    if platform in PLATFORMS and platform not in cleaned_platforms:
                        cleaned_platforms.append(platform)
                        cleaned_markets.append(PLATFORM_TO_MARKET[platform])
            if cleaned_markets!=old_markets or cleaned_platforms!=old_platforms:
                c.execute("UPDATE searches SET markets=?,platforms=? WHERE id=?",(json.dumps(cleaned_markets),json.dumps(cleaned_platforms),row["id"]))
        c.execute(f"DELETE FROM items WHERE platform NOT IN ({','.join('?' for _ in PLATFORMS)})",tuple(PLATFORMS))
        unsupported_prefixes=("VESTIAIRE","UNMARKET","LOOPI","NUCHA","THRIFTPLUS","EKVINTA")
        for prefix in unsupported_prefixes:
            c.execute("DELETE FROM settings WHERE key LIKE ?",(f"secret:{prefix}_%",))
        c.execute("DELETE FROM connector_status WHERE platform NOT IN ("+",".join("?" for _ in PLATFORMS)+")",tuple(PLATFORMS))
        c.execute("CREATE TABLE IF NOT EXISTS app_users(id INTEGER PRIMARY KEY,code_hash TEXT UNIQUE NOT NULL,display_name TEXT NOT NULL,email TEXT NOT NULL DEFAULT '',is_admin INTEGER NOT NULL DEFAULT 0,is_active INTEGER NOT NULL DEFAULT 1,min_interval_seconds INTEGER NOT NULL DEFAULT 300,max_searches INTEGER NOT NULL DEFAULT 3,created_at TEXT NOT NULL,email_digest_last_attempt_at TEXT NOT NULL DEFAULT '')")
        if "email_digest_last_attempt_at" not in {r[1] for r in c.execute("PRAGMA table_info(app_users)")}:
            c.execute("ALTER TABLE app_users ADD COLUMN email_digest_last_attempt_at TEXT NOT NULL DEFAULT ''")
        c.execute("CREATE TABLE IF NOT EXISTS user_sessions(token_hash TEXT PRIMARY KEY,user_id INTEGER NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,expires_at TEXT NOT NULL,created_at TEXT NOT NULL)")
        c.execute("CREATE TABLE IF NOT EXISTS api_request_metrics(id INTEGER PRIMARY KEY,platform TEXT NOT NULL,endpoint TEXT NOT NULL,duration_ms INTEGER NOT NULL,status_code INTEGER,error_type TEXT,limit_value INTEGER,remaining_value INTEGER,retry_after TEXT,checked_at TEXT NOT NULL,metric_kind TEXT NOT NULL DEFAULT 'http',diagnostic TEXT NOT NULL DEFAULT '')")
        c.execute("CREATE TABLE IF NOT EXISTS api_failure_logs(id INTEGER PRIMARY KEY,platform TEXT NOT NULL,endpoint TEXT NOT NULL,occurred_at TEXT NOT NULL,duration_ms INTEGER NOT NULL,status_code INTEGER,error_type TEXT NOT NULL,diagnostic TEXT NOT NULL DEFAULT '')")
        c.execute("CREATE INDEX IF NOT EXISTS idx_api_failure_logs_order ON api_failure_logs(id DESC)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_api_failure_logs_platform_id ON api_failure_logs(platform,id DESC)")
        c.execute("CREATE TABLE IF NOT EXISTS api_limits(platform TEXT PRIMARY KEY,requests_per_minute INTEGER,requests_per_day INTEGER,slow_threshold_ms INTEGER NOT NULL DEFAULT 5000)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_api_metrics_checked ON api_request_metrics(checked_at)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_items_search_seen ON items(search_id,first_seen DESC,id DESC)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_items_search_status_seen ON items(search_id,status,first_seen DESC,id DESC)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_items_search_status_price ON items(search_id,status,price,id)")
        c.execute("CREATE INDEX IF NOT EXISTS idx_items_search_last_seen ON items(search_id,last_seen,id)")
        if "last_active_at" not in {r[1] for r in c.execute("PRAGMA table_info(app_users)")}:
            c.execute("ALTER TABLE app_users ADD COLUMN last_active_at TEXT NOT NULL DEFAULT ''")
        metrics_columns={r[1] for r in c.execute("PRAGMA table_info(api_request_metrics)")}
        if "metric_kind" not in metrics_columns: c.execute("ALTER TABLE api_request_metrics ADD COLUMN metric_kind TEXT NOT NULL DEFAULT 'http'")
        if "diagnostic" not in metrics_columns: c.execute("ALTER TABLE api_request_metrics ADD COLUMN diagnostic TEXT NOT NULL DEFAULT ''")
        search_columns={r[1] for r in c.execute("PRAGMA table_info(searches)")}
        if "user_id" not in search_columns:
            c.execute("ALTER TABLE searches ADD COLUMN user_id INTEGER REFERENCES app_users(id)")
    bootstrap_admin()


def bootstrap_admin():
    code=os.getenv("BOOTSTRAP_ADMIN_CODE", "").strip()
    with db() as c:
        row=c.execute("SELECT id FROM app_users WHERE is_admin=1 ORDER BY id LIMIT 1").fetchone()
        if not row and code:
            c.execute("INSERT INTO app_users(code_hash,display_name,is_admin,min_interval_seconds,max_searches,created_at) VALUES(?,?,1,60,100000,?) ON CONFLICT(code_hash) DO NOTHING",(code_digest(code),"Admin",now()))
            row=c.execute("SELECT id FROM app_users WHERE code_hash=?",(code_digest(code),)).fetchone()
        if row:
            c.execute("UPDATE searches SET user_id=? WHERE user_id IS NULL",(row["id"],))
        row=c.execute("SELECT value FROM settings WHERE key='general'").fetchone()
        if not row:
            c.execute("INSERT INTO settings(key,value) VALUES('general',?) ON CONFLICT(key) DO NOTHING",(json.dumps(GENERAL_DEFAULTS),))


def login_pepper() -> bytes:
    configured=os.getenv("LOGIN_CODE_PEPPER")
    if configured: return configured.encode()
    configured=os.getenv("APP_ENCRYPTION_KEY")
    key_path=Path(DB_PATH).parent/".app-encryption-key"
    if configured:
        value=configured.encode()
    else:
        key_path.parent.mkdir(parents=True,exist_ok=True)
        if not key_path.exists(): key_path.write_bytes(Fernet.generate_key())
        value=key_path.read_bytes().strip()
    import base64
    try: return base64.urlsafe_b64decode(value)
    except Exception: return value


def code_digest(code: str) -> str:
    return hmac.new(login_pepper(),code.encode(),hashlib.sha256).hexdigest()


def session_digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def current_user(request: Request):
    token=request.cookies.get("market_session","")
    if not token: return None
    with db() as c:
        row=c.execute("""SELECT u.id,u.display_name,u.email,u.is_admin,u.is_active,
            u.min_interval_seconds,u.max_searches FROM user_sessions s
            JOIN app_users u ON u.id=s.user_id WHERE s.token_hash=? AND s.expires_at>?""",
            (session_digest(token),now())).fetchone()
    if not row or not row["is_active"]: return None
    return dict(row)


def require_user(request: Request):
    user=current_user(request)
    if not user: raise HTTPException(401,"Logga in för att fortsätta.")
    return user


def require_admin(user=Depends(require_user)):
    if not user["is_admin"]: raise HTTPException(403,"Adminbehörighet krävs.")
    return user


def login_cookie_secure() -> bool:
    return os.getenv("COOKIE_SECURE","1" if USE_POSTGRES else "0").strip().lower() in {"1","true","yes"}


def owner_search(search_id:int,user_id:int):
    with db() as c:
        row=c.execute("SELECT * FROM searches WHERE id=? AND user_id=?",(search_id,user_id)).fetchone()
    if not row: raise HTTPException(404,"Bevakningen hittades inte")
    return row


def api_platform_for_url(url) -> str|None:
    parsed=httpx.URL(str(url))
    host=parsed.host.casefold()
    path=parsed.path.casefold()
    if host.endswith(".connector"): return host.split(".",1)[0].title()
    if host=="api.tradera.com": return "Tradera"
    if host=="api.vinted.se": return "Vinted"
    if host=="www.vinted.se" and path in ("/","/catalog"): return "Vinted"
    if host.endswith("plick.se"): return "Plick"
    if host=="api.api.sh":
        if path.startswith("/vinted/"): return "Vinted"
        if path.startswith("/depop/"): return "Depop"
        return "API.SH"
    if host.endswith("ekvinta.com"): return "Ekvinta"
    if host=="api.frankfurter.dev": return "Frankfurter"
    if host.endswith("algolia.net"):
        return "Sellpy" if "marketitem" in path or "prod_" in path else "Grailed"
    # Match configured custom feeds by host without retaining their query strings.
    try:
        with db() as c:
            rows=c.execute("SELECT key,value FROM settings WHERE key LIKE 'secret:%%_FEED_URL'").fetchall()
        for row in rows:
            name=row["key"].removeprefix("secret:")
            prefix=name.removesuffix("_FEED_URL")
            try: feed_host=httpx.URL(fernet().decrypt(row["value"].encode()).decode()).host.casefold()
            except (InvalidToken,ValueError): continue
            if host==feed_host:
                return next((p for p,k in PLATFORM_KEYS.items() if k==prefix),prefix.title())
    except Exception:
        pass
    return None


def header_int(headers, *names):
    for name in names:
        raw=headers.get(name)
        if raw is not None:
            try: return int(str(raw).split(",",1)[0].strip())
            except (TypeError,ValueError): pass
    return None


def safe_diagnostic_value(value:Any,limit:int=220) -> str:
    text=str(value).replace("\r"," ").replace("\n"," ")
    text=re.sub(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]+=*", "Bearer [redacted]", text)
    text=re.sub(r"(?i)\b(access_token_web|anon_id|authorization|cookie|token)\b([\"']?\s*[:=]\s*[\"']?)[^\s,;&\"'}]+", r"\1\2[redacted]", text)
    return text[:limit]


def api_response_diagnostic(response,extra:dict[str,Any]|None=None) -> str:
    details={}
    headers=response.headers
    for key in ("content-type","x-request-id","x-correlation-id","cf-ray","server","retry-after"):
        value=headers.get(key)
        if value: details[key]=safe_diagnostic_value(value,120)
    if response.status_code>=400:
        try: data=response.json()
        except (ValueError,httpx.DecodingError): data=None
        if isinstance(data,dict):
            for key in ("error","error_code","code","message","detail","reason","error_description"):
                value=data.get(key)
                if isinstance(value,(str,int,float)): details["provider_"+key]=safe_diagnostic_value(value)
        elif "text/html" in str(headers.get("content-type","")).casefold():
            match=re.search(r"<title[^>]*>(.*?)</title>",response.text[:4000],re.IGNORECASE|re.DOTALL)
            if match: details["html_title"]=safe_diagnostic_value(re.sub(r"<[^>]+>"," ",match.group(1)))
        elif data is None and response.text.strip(): details["body_hint"]=safe_diagnostic_value(response.text.strip())
    if extra: details.update(extra)
    return json.dumps(details,ensure_ascii=False,separators=(",",":"))[:900] if details else ""


def api_http_error_type(response) -> str|None:
    status=response.status_code
    if status==401: return "auth_error"
    if status==403:
        headers=response.headers
        if headers.get("cf-ray") and ("cloudflare" in str(headers.get("server","")).casefold() or "text/html" in str(headers.get("content-type","")).casefold()):
            return "cloudflare_block"
        return "access_denied"
    if status==429: return "rate_limit"
    if status>=400: return "provider_error"
    return None


def log_api_metric(url, elapsed_ms:int, status_code:int|None, headers=None, error_type:str|None=None, metric_kind="http", diagnostic:str|None=None, record_failure:bool=True):
    platform=api_platform_for_url(url)
    if not platform: return
    endpoint=f"{httpx.URL(str(url)).scheme}://{httpx.URL(str(url)).host}{httpx.URL(str(url)).path}"[:500]
    headers=headers or {}
    limit_value=header_int(headers,"ratelimit-limit","x-ratelimit-limit","x-rate-limit-limit")
    remaining=header_int(headers,"ratelimit-remaining","x-ratelimit-remaining","x-rate-limit-remaining")
    retry_after=headers.get("retry-after")
    checked=now()
    try:
        with db() as c:
            c.execute("INSERT INTO api_request_metrics(platform,endpoint,duration_ms,status_code,error_type,limit_value,remaining_value,retry_after,checked_at,metric_kind,diagnostic) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (platform,endpoint,max(0,int(elapsed_ms)),status_code,error_type,limit_value,remaining,str(retry_after)[:100] if retry_after else None,checked,metric_kind,str(diagnostic or "")[:900]))
            if record_failure and (error_type is not None or (status_code is not None and status_code>=400)):
                c.execute("INSERT INTO api_failure_logs(platform,endpoint,occurred_at,duration_ms,status_code,error_type,diagnostic) VALUES(?,?,?,?,?,?,?)",
                    (platform,endpoint,checked,max(0,int(elapsed_ms)),status_code,error_type or "provider_error",str(diagnostic or "")[:900]))
    except Exception as exc:
        print("api metrics:",str(exc)[:200])


_HTTPX_CLIENT_REQUEST=httpx.Client.request
def _tracked_httpx_request(self, method, url, *args, **kwargs):
    started=time.perf_counter()
    try:
        response=_HTTPX_CLIENT_REQUEST(self,method,url,*args,**kwargs)
        status=response.status_code
        message=api_http_error_type(response) or ""
        if status<400 and not message:
            try:
                body=response.text[:1000].casefold()
                if any(term in body for term in ("rate limit","rate_limit","quota exceeded","too many requests")):
                    message="quota_error"
            except Exception: pass
        extra={"http_method":str(method).upper()}
        try:
            parsed=httpx.URL(str(url))
            if parsed.host=="www.vinted.se" and parsed.path=="/catalog":
                extra["catalog_bootstrap"]=True
                extra["cookie_names_seen"]=sorted({cookie.name for cookie in self.cookies.jar})
        except Exception: pass
        diagnostic=api_response_diagnostic(response,extra) if status>=400 or "catalog_bootstrap" in extra else ""
        save_failure=httpx.URL(str(url)).host!="api.vinted.se"
        log_api_metric(url,(time.perf_counter()-started)*1000,status,response.headers,message or None,diagnostic=diagnostic,record_failure=save_failure)
        return response
    except httpx.HTTPError as exc:
        error="timeout" if isinstance(exc,httpx.TimeoutException) else "network_error"
        save_failure=httpx.URL(str(url)).host!="api.vinted.se"
        log_api_metric(url,(time.perf_counter()-started)*1000,None,error_type=error,record_failure=save_failure)
        raise


httpx.Client.request=_tracked_httpx_request


def fernet() -> Fernet:
    configured = os.getenv("APP_ENCRYPTION_KEY")
    if configured:
        return Fernet(configured.encode())
    key_path = Path(DB_PATH).parent / ".app-encryption-key"
    key_path.parent.mkdir(parents=True, exist_ok=True)
    if not key_path.exists():
        key_path.write_bytes(Fernet.generate_key())
    return Fernet(key_path.read_bytes().strip())


def get_secret(name: str) -> str | None:
    with db() as c:
        row = c.execute("SELECT value FROM settings WHERE key=?", (f"secret:{name}",)).fetchone()
    if not row:
        return None
    try:
        return fernet().decrypt(row["value"].encode()).decode()
    except (InvalidToken, ValueError):
        return None


def now(): return datetime.now(timezone.utc).isoformat()


def normalize_category(value:str)->str:
    raw=unicodedata.normalize("NFKD",str(value)).casefold()
    return "".join(ch for ch in raw if ch.isalnum())


def category_name(value:str)->str:
    leaf=str(value or "").split(">")[-1].strip()
    normalized=normalize_category(leaf)
    tokens={normalize_category(part) for part in "".join(ch if ch.isalnum() else " " for ch in leaf.casefold()).split()}
    for canonical,aliases in CATEGORY_GROUPS:
        if any(normalize_category(alias) in tokens or (len(normalize_category(alias))>=5 and normalize_category(alias) in normalized) for alias in aliases):
            return canonical
    return leaf


def category_terms(value:str)->tuple[str,...]:
    canonical=category_name(value)
    for group,aliases in CATEGORY_GROUPS:
        if canonical==group:
            return aliases
    return (str(value or "").split(">")[-1].strip(),)


def category_matches(selected:str,native:str)->bool:
    selected_name=category_name(selected)
    native_name=category_name(native)
    if selected_name==native_name:
        return True
    native_leaf=normalize_category(str(native or "").split(">")[-1])
    tokens={normalize_category(part) for part in "".join(ch if ch.isalnum() else " " for ch in str(native or "").split(">")[-1].casefold()).split()}
    return any(normalize_category(term) in tokens or (len(normalize_category(term))>=5 and normalize_category(term) in native_leaf) for term in category_terms(selected))


def merge_market_categories(raw_categories:list[dict[str,str]])->list[dict[str,str]]:
    grouped:dict[str,set[str]]={}
    for item in raw_categories:
        title=str(item.get("title") or item.get("label") or "").strip()
        source=str(item.get("platform") or "").strip()
        if not title:
            continue
        canonical=category_name(title)
        if source=="Tradera" and canonical not in {name for name,_ in CATEGORY_GROUPS}:
            continue
        if canonical:
            grouped.setdefault(canonical,set()).add(source)
    order={name:index for index,(name,_) in enumerate(CATEGORY_GROUPS)}
    result=[]
    for name,sources in sorted(grouped.items(),key=lambda entry:(order.get(entry[0],len(order)),entry[0].casefold())):
        source_labels=", ".join(source for source in ("Vinted","Plick","Sellpy","Tradera","Depop","Grailed","Ekvinta") if source in sources)
        result.append({"id":name,"value":name,"title":name,"label":f"{name} · {source_labels}" if source_labels else name})
    return result


def tradera_category_tree()->list[dict[str,Any]]:
    global TRADERA_CATEGORY_CACHE
    if TRADERA_CATEGORY_CACHE and time.monotonic()-TRADERA_CATEGORY_CACHE[0]<TRADERA_CATEGORY_TTL:
        return TRADERA_CATEGORY_CACHE[1]
    app_id=secret_or_env("TRADERA_APP_ID")
    app_key=secret_or_env("TRADERA_APP_KEY")
    if not app_id or not app_key:
        return []
    try:
        response=httpx.get("https://api.tradera.com/v4/categories",headers={"X-App-Id":app_id,"X-App-Key":app_key},timeout=20)
        response.raise_for_status()
        roots=response.json()
    except (httpx.HTTPError,ValueError) as exc:
        raise RuntimeError(f"Traderas kategorier kunde inte hämtas: {exc}") from exc
    flattened=[]
    def walk(nodes,path=()):
        for node in nodes or []:
            if not isinstance(node,dict) or node.get("id") is None or not node.get("name"):
                continue
            title=str(node["name"])
            current=path+(title,)
            children=node.get("childCategories") or []
            flattened.append({"id":str(node["id"]),"title":title,"label":" > ".join(current),"leaf":not bool(children)})
            walk(children,current)
    walk(roots if isinstance(roots,list) else roots.get("categories",[]))
    TRADERA_CATEGORY_CACHE=(time.monotonic(),flattened)
    return flattened


def tradera_category_ids(categories:list[str])->list[str]:
    tree=tradera_category_tree()
    selected=[]
    for category in categories:
        canonical=category_name(category)
        # Prefer a matching Tradera parent category so its official search includes
        # all the native leaf categories below it. Fall back to matching leaves.
        candidates=[node for node in tree if category_name(node["title"])==canonical and not node["leaf"]]
        if not candidates:
            candidates=[node for node in tree if node["leaf"] and category_matches(category,node["label"])]
        selected.extend(node["id"] for node in candidates)
    return list(dict.fromkeys(selected))


def tradera_search(filters: dict[str, Any], sort: str = "newest") -> list[dict[str, Any]]:
    app_id = get_secret("TRADERA_APP_ID") or os.getenv("TRADERA_APP_ID")
    app_key = get_secret("TRADERA_APP_KEY") or os.getenv("TRADERA_APP_KEY")
    if not app_id or not app_key: return []
    query = " ".join(filters.get("keywords", []) + filters.get("brands", [])) or "kläder"
    order_by={"newest":"StartDateDescending","cheapest":"PriceAscending","expensive":"PriceDescending"}.get(sort,"StartDateDescending")
    body={"searchWords":query,"mode":"Or","itemStatus":"Active","itemsPerPage":240,"pageNumber":1}
    category_ids=tradera_category_ids([str(x) for x in filters.get("categories",[]) if str(x).strip()]) if filters.get("categories") else []
    if len(category_ids)==1:
        body["categoryId"]=int(category_ids[0])
    if filters.get("price_min") not in (None,""): body["priceMinimum"]=int(float(filters["price_min"]))
    if filters.get("price_max") not in (None,""): body["priceMaximum"]=int(float(filters["price_max"]))
    conditions=[str(x).casefold() for x in filters.get("conditions",[])]
    if conditions and all(any(word in x for word in ("ny","new")) for x in conditions): body["itemCondition"]="OnlyNew"
    elif conditions and all(any(word in x for word in ("bra","begagn","second hand","gott")) for x in conditions): body["itemCondition"]="OnlySecondHand"
    try:
        with httpx.Client(timeout=15) as client:
            rows=[]
            for listing_type in ("BuyItNow","Auction"):
                type_body={**body,"itemType":listing_type,"orderBy":"EndDateAscending" if listing_type=="Auction" else order_by}
                search_categories=category_ids or [None]
                for category_id in search_categories:
                    search_body={**type_body}
                    if category_id is not None: search_body["categoryId"]=int(category_id)
                    res=client.post("https://api.tradera.com/v4/search/advanced",json=search_body,headers={"X-App-Id":app_id,"X-App-Key":app_key})
                    res.raise_for_status()
                    data=res.json()
                    rows.extend(data if isinstance(data,list) else data.get("items",data.get("results",[])))
    except (httpx.HTTPError, ValueError) as exc: raise RuntimeError(f"Tradera API-fel: {exc}") from exc
    # v4 returns { items: SearchItem[], errors: [...] }; the item field names
    # are id, shortDescription, buyItNowPrice, maxBid, thumbnailLink,
    # endDate, isEnded and itemUrl.
    out=[]
    seen=set()
    current_time=datetime.now(timezone.utc)
    for x in rows:
        item_type=x.get("itemType")
        is_fixed_price=item_type in (3,4,"3","4","PureBuyItNow","ShopItem")
        if not is_fixed_price:
            if item_type not in (1,"1","Auction") or x.get("isEnded") is True:
                continue
            try:
                end_date=datetime.fromisoformat(str(x.get("endDate") or "").replace("Z","+00:00"))
                if end_date.tzinfo is None: end_date=end_date.replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            remaining=end_date-current_time
            if remaining<=timedelta(0) or remaining>=timedelta(days=1):
                continue
        title=str(x.get("shortDescription") or x.get("title") or x.get("name") or "")
        price=x.get("buyItNowPrice") if x.get("buyItNowPrice") is not None else x.get("maxBid",x.get("price"))
        item_id=x.get("id") or x.get("itemId")
        url=x.get("itemUrl") or x.get("url") or (f"https://www.tradera.com/item/{item_id}" if item_id else "")
        if not item_id or not url or not title or str(item_id) in seen: continue
        seen.add(str(item_id))
        image_links=x.get("imageLinks") or []
        image=x.get("thumbnailLink") or x.get("thumbnail") or x.get("imageUrl") or x.get("image")
        if not image and image_links: image=image_links[0].get("url") or image_links[0].get("imageUrl")
        # Tradera reports ended, not necessarily sold. Keep the requested
        # conservative state until the API confirms a completed sale.
        out.append({"platform":"Tradera","source_id":str(item_id),"title":title,"price":float(price) if price is not None else None,"currency":"SEK","image":image,"url":url,"brand":x.get("brand"),"size":x.get("size"),"condition":x.get("condition"),"color":x.get("color"),"material":x.get("material"),"status":"unknown","_filters_applied":["categories"] if category_ids else []})
    return out


def secret_or_env(name: str) -> str | None:
    return get_secret(name) or os.getenv(name)


def sek_rate(currency: str) -> float:
    currency=currency.upper()
    if currency=="SEK": return 1.0
    cached=FX_CACHE.get(currency)
    if cached and time.monotonic()-cached[1]<3600: return cached[0]
    try:
        response=httpx.get("https://api.frankfurter.dev/v1/latest",params={"base":currency,"symbols":"SEK"},timeout=10)
        response.raise_for_status()
        rate=float(response.json()["rates"]["SEK"])
        FX_CACHE[currency]=(rate,time.monotonic())
        return rate
    except (httpx.HTTPError,ValueError,KeyError,TypeError) as exc:
        raise RuntimeError(f"Valutakurs {currency}->SEK kunde inte hämtas; annonspriset visas inte felaktigt som kronor.") from exc


def vinted_manual_credentials() -> tuple[str | None,str | None]:
    return secret_or_env("VINTED_ACCESS_TOKEN_WEB"),secret_or_env("VINTED_ANON_ID")


def vinted_manual_credentials_configured() -> bool:
    token,anon=vinted_manual_credentials()
    return bool(token and anon)


def vinted_session():
    global VINTED_SESSION
    if VINTED_SESSION is None:
        with VINTED_SESSION_LOCK:
            if VINTED_SESSION is None:
                try:
                    # Keep one cookie jar across the catalog-page bootstrap and API
                    # requests. The Vinted wrapper only retains cookies from its
                    # final homepage response, which can miss cookies set by /catalog.
                    client=httpx.Client(
                        follow_redirects=True,
                        timeout=httpx.Timeout(20.0, connect=10.0),
                        headers={
                            "User-Agent":"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
                            "Accept-Language":"sv-SE,sv;q=0.9,en-US;q=0.8,en;q=0.7",
                            "Accept":"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                        },
                    )
                    VINTED_SESSION=client
                except Exception as exc:
                    raise RuntimeError(f"Vinted Sverige kunde inte starta en session: {exc}") from exc
    return VINTED_SESSION


def vinted_headers_and_cookies(client,use_manual:bool=True) -> tuple[dict[str,str],dict[str,str]]:
    cookies=client.cookies
    manual_token,manual_anon=vinted_manual_credentials()
    if not use_manual: manual_token=manual_anon=None
    cookie_values={cookie.name:cookie.value for cookie in cookies.jar}
    token=cookie_values.get("access_token_web") or manual_token
    anon=cookie_values.get("anon_id") or manual_anon
    missing=[name for name,value in (("access_token_web",token),("anon_id",anon)) if not value]
    bootstrap_status=getattr(client,"_marketsearch_catalog_bootstrap_status",None)
    if missing and not getattr(client,"_marketsearch_catalog_bootstrap_attempted",False):
        # Vinted issues anonymous API cookies when its public catalog page loads.
        setattr(client,"_marketsearch_catalog_bootstrap_attempted",True)
        response=None
        try:
            page_headers={"Accept":"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8","Referer":"https://www.vinted.se/"}
            # The homepage HEAD response reliably issues anonymous web cookies.
            # /catalog can be challenged separately even when the homepage is reachable.
            response=client.head("https://www.vinted.se/",headers=page_headers)
            bootstrap_status=response.status_code
            if response.is_success:
                cookie_values={cookie.name:cookie.value for cookie in cookies.jar}
                token=cookie_values.get("access_token_web") or manual_token
                anon=cookie_values.get("anon_id") or manual_anon
                missing=[name for name,value in (("access_token_web",token),("anon_id",anon)) if not value]
            if missing:
                response=client.get("https://www.vinted.se/catalog",headers=page_headers)
                bootstrap_status=response.status_code
                response.raise_for_status()
            setattr(client,"_marketsearch_catalog_bootstrap_status",bootstrap_status)
            cookie_values={cookie.name:cookie.value for cookie in cookies.jar}
            token=cookie_values.get("access_token_web") or manual_token
            anon=cookie_values.get("anon_id") or manual_anon
            missing=[name for name,value in (("access_token_web",token),("anon_id",anon)) if not value]
        except Exception as exc:
            setattr(client,"_marketsearch_catalog_bootstrap_status",type(exc).__name__)
    if missing:
        detail=f" Katalogsidan svarade HTTP {bootstrap_status}." if isinstance(bootstrap_status,int) else f" Katalogsidans startfel: {bootstrap_status}." if bootstrap_status else ""
        raise RuntimeError(f"Vinted Sverige-sessionen saknar cookie: {', '.join(missing)}.{detail}")
    setattr(client,"_marketsearch_vinted_auth_context",{
        "token_source":"cookie_jar" if cookie_values.get("access_token_web") else "manual_setting",
        "anon_source":"cookie_jar" if cookie_values.get("anon_id") else "manual_setting",
        "manual_credentials_configured":bool(vinted_manual_credentials_configured()),
        "catalog_bootstrap_status":bootstrap_status,
    })
    headers={"Accept":"application/json, text/plain, */*","Authorization":f"Bearer {token}","x-anon-id":anon,"Locale":"sv-SE","Origin":"https://www.vinted.se","Referer":"https://www.vinted.se/catalog","X-Requested-With":"XMLHttpRequest","Platform":"web"}
    # Keep the jar intact so domain-scoped cookies are sent only to their host;
    # flattening it can both raise CookieConflict and leak Vinted web cookies to api.
    return headers,{}


def vinted_api_get(path: str, params: dict[str,Any]) -> dict[str,Any]:
    client=vinted_session()
    headers,cookies=vinted_headers_and_cookies(client)
    request_url=f"https://api.vinted.se{path}"
    started=time.perf_counter()
    try:
        response=client.get(request_url,headers=headers,cookies=cookies,params=params)
        attempt=1
        auth_context=dict(getattr(client,"_marketsearch_vinted_auth_context",{}))
        diagnostic=api_response_diagnostic(response,{"attempt":attempt,"auth_context":auth_context})
        log_api_metric(request_url,(time.perf_counter()-started)*1000,response.status_code,response.headers,api_http_error_type(response),diagnostic=diagnostic)
        if response.status_code==401 or api_http_error_type(response)=="cloudflare_block":
            rejected_status=response.status_code
            retry_reason="http_401" if rejected_status==401 else "cloudflare_403"
            client.cookies.clear()
            setattr(client,"_marketsearch_catalog_bootstrap_attempted",False)
            try:
                headers,cookies=vinted_headers_and_cookies(client,use_manual=False)
            except RuntimeError as refresh_exc:
                refresh_detail=safe_diagnostic_value(refresh_exc,260)
                log_api_metric(request_url,(time.perf_counter()-started)*1000,rejected_status,response.headers,"auth_refresh_failed",diagnostic=json.dumps({"attempt":2,"retry":"fresh_anonymous_session","retry_reason":retry_reason,"refresh_error":refresh_detail},ensure_ascii=False,separators=(",",":")))
                raise RuntimeError(f"Vinted Sverige-sessionen avvisades (HTTP {rejected_status}) och kunde inte förnyas automatiskt: {refresh_detail}") from refresh_exc
            attempt=2
            auth_context=dict(getattr(client,"_marketsearch_vinted_auth_context",{}))
            response=client.get(request_url,headers=headers,cookies=cookies,params=params)
            diagnostic=api_response_diagnostic(response,{"attempt":attempt,"retry":"fresh_anonymous_session","retry_reason":retry_reason,"auth_context":auth_context})
            log_api_metric(request_url,(time.perf_counter()-started)*1000,response.status_code,response.headers,api_http_error_type(response),diagnostic=diagnostic)
        response.raise_for_status()
        data=response.json()
        if not isinstance(data,dict): raise RuntimeError("Vinted API returnerade ett oväntat svar.")
        return data
    except RuntimeError:
        raise
    except (httpx.HTTPError,ValueError) as exc:
        if isinstance(exc,httpx.HTTPError) and getattr(exc,"response",None) is None:
            log_api_metric(request_url,(time.perf_counter()-started)*1000,None,error_type="timeout" if isinstance(exc,httpx.TimeoutException) else "network_error")
        code=getattr(getattr(exc,"response",None),"status_code",None)
        detail=""
        response=getattr(exc,"response",None)
        if response is not None and code in (401,403,429,500,502,503,504):
            cloudflare_block=code==403 and bool(response.headers.get("cf-ray")) and ("cloudflare" in str(response.headers.get("server","")).casefold() or "text/html" in str(response.headers.get("content-type","")).casefold())
            detail="Cloudflare blockerade anropet innan Vinted API svarade; det bekräftar inte i sig att sessionstoken är ogiltig." if cloudflare_block else {401:"sessionen avvisades",403:"åtkomsten nekades från serverns nätverk",429:"för många förfrågningar",500:"Vinted har ett serverfel",502:"Vinteds gateway svarade med fel",503:"Vinted är tillfälligt otillgängligt",504:"Vinted svarade för långsamt"}.get(code,"")
        raise RuntimeError(f"Vinted Sverige API-fel{f' (HTTP {code})' if code else ''}{f': {detail}' if detail else '. Kontrollera serverns anslutning och försök senare.'}") from exc


def vinted_catalogs() -> list[dict[str,Any]]:
    global VINTED_CATALOG_CACHE
    if VINTED_CATALOG_CACHE and time.monotonic()-VINTED_CATALOG_CACHE[0]<86400:
        return VINTED_CATALOG_CACHE[1]
    data=vinted_api_get("/svc-navigation/navigation_catalogs",{"virtual_categories":"false"})
    flattened=[]
    def walk_catalogs(catalogs,path=()):
        for catalog in catalogs or []:
            if not isinstance(catalog,dict) or catalog.get("id") is None or not catalog.get("title"): continue
            titles=path+(str(catalog["title"]),)
            children=catalog.get("catalogs") or []
            flattened.append({"id":str(catalog["id"]),"title":str(catalog["title"]),"label":" > ".join(titles),"leaf":not bool(children)})
            walk_catalogs(children,titles)
    walk_catalogs(data.get("catalogs",[]))
    VINTED_CATALOG_CACHE=(time.monotonic(),flattened)
    return flattened


def vinted_facet_options(code: str, search_text: str, context:dict[str,Any]|None=None, searchable:bool=False) -> list[dict[str,Any]]:
    context=context or {}
    key=(code,search_text.casefold()+"|"+json.dumps(context,sort_keys=True,ensure_ascii=False)+("|search" if searchable else ""))
    cached=VINTED_FACET_CACHE.get(key)
    if cached and time.monotonic()-cached[0]<3600: return cached[1]
    params=dict(context)
    if searchable:
        params.update({"filter_search_code":code,"filter_search_text":search_text})
        path="/svc-filters/filters/search"
    else:
        params.update({"filter_code":code,"search_text":search_text})
        path="/svc-filters/filters/facets"
    data=vinted_api_get(path,params)
    options=[]
    def walk(values):
        for value in values or []:
            if isinstance(value,dict):
                if value.get("id") is not None and value.get("title"): options.append(value)
                walk(value.get("options"))
    walk(data.get("options",[]))
    VINTED_FACET_CACHE[key]=(time.monotonic(),options)
    return options


def vinted_filter_ids(code: str, values: list[str], context:dict[str,Any]|None=None, searchable:bool=False) -> list[str]:
    ids=[]
    def norm(value):
        raw=unicodedata.normalize("NFKD",str(value)).casefold()
        return "".join(ch for ch in raw if ch.isalnum())
    for value in values:
        options=vinted_facet_options(code,str(value),context,searchable)
        wanted=norm(value)
        match=next((option for option in options if norm(option.get("title"))==wanted),None)
        if match: ids.append(str(match["id"]))
    return list(dict.fromkeys(ids))


def flatten_vinted_options(options: list[dict[str,Any]], parents:tuple[str,...]=()) -> list[dict[str,str]]:
    flattened=[]
    for option in options:
        if not isinstance(option,dict) or option.get("id") is None or not option.get("title"): continue
        title=str(option["title"])
        path=parents+(title,)
        children=option.get("options") or []
        if children:
            flattened.extend(flatten_vinted_options(children,path))
        else:
            flattened.append({"id":str(option["id"]),"title":title,"label":" > ".join(path)})
    return flattened


def vinted_filter_payload(query:str="",selected_categories:list[str]|None=None) -> dict[str,Any]:
    selected_categories=selected_categories or []
    catalog_options=vinted_catalogs()
    def norm(value): return "".join(ch for ch in unicodedata.normalize("NFKD",str(value)).casefold() if ch.isalnum())
    category_ids=[]
    for category in selected_categories:
        exact=[o for o in catalog_options if category_matches(category,o["label"]) and o.get("leaf")]
        category_ids.extend(o["id"] for o in exact)
    context={"page":1,"per_page":96,"order":"relevance"}
    if query: context["search_text"]=query
    if category_ids: context["attribute_ids[catalog]"]=",".join(dict.fromkeys(category_ids))
    descriptors=vinted_api_get("/svc-filters/filters",context).get("filters",[])
    codes={d.get("code") for d in descriptors if isinstance(d,dict)}
    options={}
    for code in ("size","status","color","material"):
        if code in codes:
            raw=vinted_facet_options(code,query,context)
            options[code]=flatten_vinted_options(raw)
    return {"locale":"sv-SE","categories":catalog_options,"filters":descriptors,"options":options}


def vinted_search(filters: dict[str,Any], sort: str = "newest") -> list[dict[str,Any]]:
    keywords=[str(x).strip() for x in filters.get("keywords",[]) if str(x).strip()]
    brands=[str(x).strip() for x in filters.get("brands",[]) if str(x).strip()]
    categories=[str(x).strip() for x in filters.get("categories",[]) if str(x).strip()]
    params: dict[str,Any]={"page":1,"per_page":96,"order":{"newest":"newest_first","cheapest":"price_low_to_high","expensive":"price_high_to_low"}.get(sort,"newest_first"),"currency":"SEK"}
    query=keywords
    applied=[]
    catalog_options=vinted_catalogs() if categories else []
    selected_catalog_ids=[]
    for category in categories:
        choices=[option for option in catalog_options if category_matches(category,option["label"]) and option.get("leaf")]
        if choices:
            selected_catalog_ids.extend(option["id"] for option in choices)
            applied.append("categories")
        else: query.append(category)
    if selected_catalog_ids:
        params["attribute_ids[catalog]"]=",".join(dict.fromkeys(selected_catalog_ids))
    context=dict(params)
    for group,code in (("brands","brand"),("sizes","size"),("conditions","status"),("colors","color"),("materials","material")):
        values=[str(x).strip() for x in filters.get(group,[]) if str(x).strip()]
        ids=vinted_filter_ids(code,values,context,searchable=code=="brand") if values else []
        if ids:
            params[f"attribute_ids[{code}]"]=",".join(ids)
            if len(ids)==len(values): applied.append(group)
            context[f"attribute_ids[{code}]"]=",".join(ids)
        if group=="brands" and len(ids)<len(values): query.extend(value for value in values if vinted_filter_ids(code,[value],context,searchable=True)==[])
    if query:
        params["search_text"]=" ".join(query)
        if keywords: applied.append("keywords")
    if filters.get("price_min") not in (None,""): params["price_from"]=filters["price_min"]
    if filters.get("price_max") not in (None,""): params["price_to"]=filters["price_max"]
    rows=[]
    seen_ids=set()
    for page in range(1,6):
        params["page"]=page
        data=vinted_api_get("/svc-catalogue/items",params)
        page_rows=data.get("items",[])
        if not page_rows: break
        for row in page_rows:
            if isinstance(row,dict) and row.get("id") is not None and str(row["id"]) not in seen_ids:
                rows.append(row)
                seen_ids.add(str(row["id"]))
        if len(page_rows)<int(params.get("per_page",96)): break
    out=[]
    for x in rows:
        if not isinstance(x,dict) or x.get("id") is None or not x.get("title"): continue
        price=x.get("price") or {}
        amount=price.get("amount") if isinstance(price,dict) else price
        currency=(price.get("currency_code") if isinstance(price,dict) else "SEK") or "SEK"
        try: amount=round(float(amount)*sek_rate(str(currency)),2) if amount is not None else None
        except (ValueError,TypeError): amount=None
        box=x.get("item_box") or {}
        first_line=str(box.get("first_line") or "")
        second_line=str(box.get("second_line") or "")
        parts=[part.strip() for part in second_line.split("·")]
        image=(x.get("photo") or {}).get("url")
        url=str(x.get("url") or "")
        if url.startswith("/"): url="https://www.vinted.se"+url
        item={"platform":"Vinted","source_id":str(x["id"]),"title":str(x["title"]),"price":amount,"currency":"SEK","image":image,"url":url,"brand":first_line or None,"size":parts[0] if len(parts)>1 else None,"condition":parts[1] if len(parts)>1 else None,"color":None,"material":None,"status":"unknown","_filters_applied":applied}
        out.append(item)
    return out


def plick_filter_options(selected_categories:list[str]|None=None) -> dict[str,list[dict[str,str]]]:
    """Read Plick's current public search form so category and size IDs stay current."""
    global PLICK_OPTION_CACHE
    if not PLICK_OPTION_CACHE or time.monotonic()-PLICK_OPTION_CACHE[0]>=86400:
        try:
            from bs4 import BeautifulSoup
            response=httpx.get("https://plick.se/produkter",timeout=20,follow_redirects=True,headers={"Accept":"text/html","User-Agent":"Mozilla/5.0"})
            response.raise_for_status()
            soup=BeautifulSoup(response.text,"html.parser")
        except Exception as exc:
            raise RuntimeError(f"Plicks sökfilter kunde inte laddas: {exc}") from exc
        result={"categories":[],"sizes":[],"genders":[]}
        for name,key in (("category_id[]","categories"),("size_ids[]","sizes"),("sex[]","genders")):
            for control in soup.select(f'input[name="{name}"][value]'):
                label=control.find_parent("label")
                title=label.get_text(" ",strip=True) if label else ""
                if title and control.get("value"):
                    result[key].append({"id":str(control["value"]),"title":title,"label":title})
        PLICK_OPTION_CACHE=(time.monotonic(),result)
    result={key:list(values) for key,values in PLICK_OPTION_CACHE[1].items()}
    selected_categories=selected_categories or []
    def norm(value): return "".join(ch for ch in unicodedata.normalize("NFKD",str(value)).casefold() if ch.isalnum())
    category_ids=[]
    for value in selected_categories:
        category_ids.extend(opt["id"] for opt in result["categories"] if category_matches(value,opt["title"]))
    category_ids=tuple(dict.fromkeys(category_ids))
    if not category_ids:
        return result
    cached=PLICK_SIZE_OPTION_CACHE.get(category_ids)
    if cached and time.monotonic()-cached[0]<86400:
        result["sizes"]=cached[1]
        return result
    try:
        from bs4 import BeautifulSoup
        params=[("category_id[]",value) for value in category_ids]
        response=httpx.get("https://plick.se/produkter",params=params,timeout=20,follow_redirects=True,headers={"Accept":"text/html","User-Agent":"Mozilla/5.0"})
        response.raise_for_status()
        soup=BeautifulSoup(response.text,"html.parser")
        sizes=[]
        for control in soup.select('input[name="size_ids[]"][value]'):
            label=control.find_parent("label")
            title=label.get_text(" ",strip=True) if label else ""
            if title: sizes.append({"id":str(control["value"]),"title":title,"label":title})
        PLICK_SIZE_OPTION_CACHE[category_ids]=(time.monotonic(),sizes)
        result["sizes"]=sizes
        return result
    except Exception as exc:
        raise RuntimeError(f"Plicks storleksfilter kunde inte laddas: {exc}") from exc


def plick_search(filters:dict[str,Any],sort:str="newest") -> list[dict[str,Any]]:
    try:
        from bs4 import BeautifulSoup
        from urllib.parse import urljoin
        from html import unescape
        import re
        options=plick_filter_options()
        def norm(value): return "".join(ch for ch in unicodedata.normalize("NFKD",str(value)).casefold() if ch.isalnum())
        params:list[tuple[str,str]]=[]
        keywords=[str(x).strip() for x in filters.get("keywords",[]) if str(x).strip()]
        brands=[str(x).strip() for x in filters.get("brands",[]) if str(x).strip()]
        terms=keywords or brands or [""]
        applied=[]
        for key,source_key in (("categories","categories"),("sizes","sizes")):
            values=[str(x).strip() for x in filters.get(key,[]) if str(x).strip()]
            mapped=[]
            mapped_count=0
            for value in values:
                plain=norm(value.split(">")[-1])
                matched_options=[opt for opt in options[source_key] if (category_matches(value,opt["title"]) if key=="categories" else norm(opt["title"])==plain)]
                if key=="sizes" and plain.startswith("eu"):
                    size_num=plain[2:]
                    matched_options=[opt for opt in options[source_key] if norm(opt["title"])==size_num]
                if matched_options: mapped_count+=1
                mapped.extend(opt["id"] for opt in matched_options)
            mapped=list(dict.fromkeys(mapped))
            if mapped:
                pname="category_id[]" if key=="categories" else "size_ids[]"
                params.extend((pname,value) for value in mapped)
                if mapped_count==len(values) and key=="categories": applied.append(key)
        genders=[str(x).strip() for x in filters.get("genders",[]) if str(x).strip()]
        # The app's shared filters use Swedish gender labels, while Plick's
        # form uses Man/Kvinna/Unisex. Map both vocabularies to Plick's IDs.
        gender_aliases={
            "dam":"F","flicka":"F","flickor":"F","kvinna":"F","kvinnor":"F","female":"F","woman":"F","women":"F",
            "herr":"M","herre":"M","man":"M","män":"M","male":"M","mens":"M",
            "unisex":"U",
        }
        available_gender_ids={opt["id"] for opt in options["genders"]}
        mapped_gender=list(dict.fromkeys(gender_aliases[norm(value)] for value in genders if norm(value) in gender_aliases and gender_aliases[norm(value)] in available_gender_ids))
        params.extend(("sex[]",x) for x in mapped_gender)
        if genders and len(mapped_gender)==len(genders): applied.append("genders")
        out=[]
        seen_ids=set()
        with httpx.Client(timeout=20,follow_redirects=True,headers={"Accept":"text/html","User-Agent":"Mozilla/5.0"}) as client:
            # Page 1 is fetched for each comma-separated term first, preserving OR behavior.
            for page in range(1,5):
                for term in terms:
                    term_params=[*params]
                    if term: term_params.append(("query",term))
                    response=client.get("https://plick.se/produkter",params=[*term_params,("page",str(page))])
                    response.raise_for_status()
                    soup=BeautifulSoup(response.text,"html.parser")
                    cards=soup.select("#listing_grid .listing-card-component")
                    for card in cards:
                        link=card.select_one(".listing-card-component__media a[href]")
                        if not link: continue
                        href=str(link.get("href") or "")
                        source_id=href.rsplit("-",1)[-1]
                        if not source_id or source_id in seen_ids: continue
                        seen_ids.add(source_id)
                        image_tag=card.select_one("img.listing-card-component__card-image")
                        details=card.select_one(".listing-card-component__details")
                        title_node=card.select_one(".listing-card-component__title")
                        price_node=card.select_one(".listing-card-component__price")
                        detail=details.get_text(" ",strip=True) if details else ""
                        brand=title_node.get_text(" ",strip=True) if title_node else None
                        title=unescape((image_tag.get("alt") if image_tag else "") or "") or " ".join(x for x in (brand,detail) if x)
                        if not title: continue
                        pieces=[x.strip() for x in detail.split("·")]
                        price_text=price_node.get_text(" ",strip=True) if price_node else ""
                        match=re.search(r"[0-9][0-9\s\u00a0]*(?:[,.][0-9]{1,2})?",price_text)
                        price=float(match.group(0).replace(" ","").replace("\u00a0","").replace(",",".")) if match else None
                        candidate={"platform":"Plick","source_id":source_id,"title":title,"price":price,"currency":"SEK","image":image_tag.get("src") if image_tag else None,"url":urljoin("https://plick.se",href),"brand":brand,"size":pieces[0] if pieces else None,"condition":pieces[1] if len(pieces)>1 else None,"color":None,"material":None,"category":href.strip("/").split("/")[0],"status":"unknown","_filters_applied":applied}
                        # Filter before applying the result cap. Previously the
                        # first 96 broad keyword hits could crowd out every
                        # matching brand/size/gender/price result and prevent
                        # later OR keywords (e.g. "denim") from being queried.
                        if matches(candidate,filters): out.append(candidate)
                    if len(out)>=96: break
                if len(out)>=96: break
        return out
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError(f"Plicks sökning misslyckades: {exc}") from exc


def sellpy_default(name:str)->str:
    return secret_or_env(name) or (SELLPY_DEFAULTS["application_id"] if name=="SELLPY_ALGOLIA_APP_ID" else SELLPY_DEFAULTS["search_key"])


def grailed_default(name:str)->str:
    if secret_or_env(name):
        return str(secret_or_env(name))
    return GRAILED_DEFAULTS["application_id"] if name=="GRAILED_ALGOLIA_APP_ID" else GRAILED_DEFAULTS["search_key"]


def grailed_api_search(index:str,body:dict[str,Any])->dict[str,Any]:
    app_id=grailed_default("GRAILED_ALGOLIA_APP_ID")
    key=grailed_default("GRAILED_ALGOLIA_SEARCH_KEY")
    try:
        response=httpx.post(
            f"https://{app_id}-dsn.algolia.net/1/indexes/{index}/query",
            headers={"X-Algolia-Application-Id":app_id,"X-Algolia-API-Key":key,"Content-Type":"application/json"},
            json=body,timeout=20,
        )
        response.raise_for_status()
        data=response.json()
        if not isinstance(data,dict):
            raise RuntimeError("Graileds sök-API returnerade ett oväntat svar.")
        return data
    except RuntimeError:
        raise
    except (httpx.HTTPError,ValueError) as exc:
        raise RuntimeError(f"Graileds sökning misslyckades: {exc}") from exc


def grailed_condition_values(values:list[str])->list[str]:
    result=[]
    for value in values:
        label=normalize_category(value)
        if any(token in label for token in ("ny", "new", "tag")):
            result.append("is_new")
        elif any(token in label for token in ("mycketbra", "gently", "excellent")):
            result.append("is_gently_used")
        elif any(token in label for token in ("slitet", "worn", "fair")):
            result.append("is_worn")
        elif any(token in label for token in ("bra", "gott", "used", "begagn")):
            result.append("is_used")
        elif any(token in label for token in ("okänt", "okant", "unspecified")):
            result.append("is_not_specified")
    return list(dict.fromkeys(result))


def grailed_color_values(values:list[str])->list[str]:
    aliases={"svart":"black","vit":"white","grå":"gray","gra":"gray","blå":"blue","beige":"beige","brun":"brown","grön":"green","gron":"green","röd":"red","rod":"red","rosa":"pink","lila":"purple","gul":"yellow","orange":"orange","flerfärgad":"multi","flerfargad":"multi","silver":"silver","guld":"gold"}
    return list(dict.fromkeys(aliases.get(str(value).casefold(),str(value).casefold()) for value in values))


def grailed_department_values(values:list[str])->list[str]:
    aliases={"herr":"menswear","men":"menswear","menswear":"menswear","dam":"womenswear","women":"womenswear","womenswear":"womenswear"}
    return list(dict.fromkeys(aliases[value.casefold()] for value in values if value.casefold() in aliases))


def grailed_size_values(values:list[str])->list[str]:
    result=[]
    for value in values:
        normalized=str(value).strip().casefold()
        if normalized.startswith("w") and normalized[1:].isdigit():
            normalized=normalized[1:]
        elif normalized.startswith("eu ") and normalized[3:].isdigit():
            normalized=normalized[3:]
        result.append(normalized)
    return list(dict.fromkeys(result))


def grailed_facets(query:str="")->dict[str,dict[str,int]]:
    key=query.casefold()
    cached=GRAILED_FACET_CACHE.get(key)
    if cached and time.monotonic()-cached[0]<3600: return cached[1]
    data=grailed_api_search("Listing_by_heat_production",{"query":query,"hitsPerPage":0,"facets":["category_path","size","condition","color","department","strata","designers.name"],"maxValuesPerFacet":1000})
    facets=data.get("facets",{}) if isinstance(data.get("facets"),dict) else {}
    GRAILED_FACET_CACHE[key]=(time.monotonic(),facets)
    return facets


def grailed_filter_options(query:str="")->dict[str,Any]:
    facets=grailed_facets(query)
    raw_categories=[]
    for path in facets.get("category_path",{}):
        label=str(path).replace("."," > ").replace("_"," ")
        title=label.split(" > ")[-1]
        if category_name(title) in {name for name,_ in CATEGORY_GROUPS}:
            raw_categories.append({"platform":"Grailed","title":title,"label":label})
    condition_names={"is_new":"Ny","is_gently_used":"Mycket bra","is_used":"Bra","is_worn":"Slitet","is_not_specified":"Okänt skick"}
    color_names={"black":"Svart","white":"Vit","gray":"Grå","blue":"Blå","beige":"Beige","brown":"Brun","green":"Grön","red":"Röd","pink":"Rosa","purple":"Lila","yellow":"Gul","orange":"Orange","multi":"Flerfärgad","silver":"Silver","gold":"Guld"}
    return {
        "categories":raw_categories,
        "options":{
            "size":[{"id":value,"title":value.upper() if value in {"xs","s","m","l","xl","xxl","xxs"} else value,"label":value.upper() if value in {"xs","s","m","l","xl","xxl","xxs"} else value} for value in facets.get("size",{})],
            "status":[{"id":value,"title":condition_names.get(value,value),"label":condition_names.get(value,value)} for value in facets.get("condition",{})],
            "color":[{"id":value,"title":color_names.get(value,value.title()),"label":color_names.get(value,value.title())} for value in facets.get("color",{})],
            "gender":[{"id":value,"title":"Herr" if value=="menswear" else "Dam","label":"Herr" if value=="menswear" else "Dam"} for value in facets.get("department",{}) if value in {"menswear","womenswear"}],
            "special_categories":[{"id":value,"title":value.title(),"label":value.title()} for value in facets.get("strata",{})],
        },
    }


def grailed_search(filters:dict[str,Any],sort:str="newest")->list[dict[str,Any]]:
    query=" ".join(str(x).strip() for x in filters.get("keywords",[]) if str(x).strip())
    facet_filters=[]
    applied=[]
    def add_facet(attribute:str,values:list[str]):
        cleaned=list(dict.fromkeys(str(value).strip() for value in values if str(value).strip()))
        if cleaned:
            facet_filters.append([f"{attribute}:{value}" for value in cleaned])
    brands=[str(x).strip() for x in filters.get("brands",[]) if str(x).strip()]
    if brands:
        brand_facets=grailed_facets(query).get("designers.name",{})
        matched_brands=[]
        for value in brands:
            normalized=normalize_category(value)
            matched_brands.extend(str(option) for option in brand_facets if normalize_category(option)==normalized)
        matched_brands=list(dict.fromkeys(matched_brands))
        add_facet("designers.name",matched_brands)
        if len(matched_brands)>=len({normalize_category(x) for x in brands}): applied.append("brands")
    sizes=grailed_size_values(filters.get("sizes",[]))
    add_facet("size",sizes)
    if sizes: applied.append("sizes")
    conditions=grailed_condition_values(filters.get("conditions",[]))
    add_facet("condition",conditions)
    if conditions: applied.append("conditions")
    colors=grailed_color_values(filters.get("colors",[]))
    add_facet("color",colors)
    if colors: applied.append("colors")
    departments=grailed_department_values(filters.get("genders",[]))
    add_facet("department",departments)
    if departments: applied.append("genders")
    special_values=[]
    for value in filters.get("special_categories",[]):
        normalized=str(value).strip().casefold()
        if normalized in {"hype","basic","grailed","sartorial"}:
            special_values.append(normalized)
    add_facet("strata",special_values)
    if special_values: applied.append("special_categories")
    selected_categories=[str(x).strip() for x in filters.get("categories",[]) if str(x).strip()]
    if selected_categories:
        # Discover Grailed's native category paths and select the paths that map
        # to the user's shared category names. This keeps mixed filters aligned.
        paths=grailed_facets(query).get("category_path",{})
        matched_paths=[]
        for path in paths:
            native=str(path).replace("."," > ").replace("_"," ")
            if any(category_matches(selected,native) for selected in selected_categories):
                matched_paths.append(str(path))
        if matched_paths:
            add_facet("category_path",matched_paths)
            applied.append("categories")
    numeric_filters=[]
    price_rate=sek_rate("USD")
    if filters.get("price_min") not in (None,""):
        numeric_filters.append(f"price >= {float(filters['price_min'])/price_rate:.2f}")
    if filters.get("price_max") not in (None,""):
        numeric_filters.append(f"price <= {float(filters['price_max'])/price_rate:.2f}")
    index=GRAILED_INDEXES.get(sort,"Listing_by_heat_production")
    hits=[]
    # Fetch several pages so the one-minute monitor can catch busy searches.
    for page in range(3):
        body={"query":query,"page":page,"hitsPerPage":100,"attributesToRetrieve":["objectID","title","price","created_at","category","category_path","department","designers","size","color","condition","sold","cover_photo","location","strata"],"attributesToHighlight":[]}
        if facet_filters: body["facetFilters"]=facet_filters
        if numeric_filters: body["numericFilters"]=numeric_filters
        data=grailed_api_search(index,body)
        batch=data.get("hits",[])
        hits.extend(batch if isinstance(batch,list) else [])
        if page+1>=int(data.get("nbPages",1)) or not batch: break
    out=[]
    for item in hits:
        item_id=item.get("objectID")
        title=str(item.get("title") or "").strip()
        if not item_id or not title or item.get("sold") is True: continue
        price=item.get("price")
        try: price=round(float(price)*price_rate,2) if price is not None else None
        except (TypeError,ValueError): price=None
        photo=item.get("cover_photo") or {}
        image=photo.get("url") or photo.get("image_url") if isinstance(photo,dict) else photo
        slug=item.get("slug")
        url=item.get("url") or (f"https://www.grailed.com/listings/{item_id}" if item_id else None)
        designers=item.get("designers") or []
        brand=", ".join(str(x.get("name")) for x in designers if isinstance(x,dict) and x.get("name")) if isinstance(designers,list) else str(designers)
        native_category=str(item.get("category_path") or item.get("category") or "").replace("."," > ").replace("_"," ")
        out.append({"platform":"Grailed","source_id":str(item_id),"title":title,"price":price,"currency":"SEK","image":image,"url":url,"brand":brand or None,"size":item.get("size"),"condition":item.get("condition"),"color":item.get("color"),"material":None,"category":native_category,"gender":item.get("department"),"status":"unknown","_filters_applied":applied})
    return out


def sellpy_api_search(query:str,index:str,body:dict[str,Any])->dict[str,Any]:
    app_id=sellpy_default("SELLPY_ALGOLIA_APP_ID")
    key=sellpy_default("SELLPY_ALGOLIA_SEARCH_KEY")
    try:
        response=httpx.post(f"https://{app_id}-dsn.algolia.net/1/indexes/{index}/query",headers={"X-Algolia-Application-Id":app_id,"X-Algolia-API-Key":key,"Content-Type":"application/json"},json=body,timeout=20)
        response.raise_for_status()
        data=response.json()
        if not isinstance(data,dict): raise RuntimeError("Sellpys sök-API returnerade ett oväntat svar.")
        return data
    except RuntimeError: raise
    except (httpx.HTTPError,ValueError) as exc:
        raise RuntimeError(f"Sellpys katalogsökning misslyckades: {exc}") from exc


def sellpy_facet_options(query:str="")->dict[str,list[str]]:
    cache_key=query.casefold()
    cached=SELLPY_FACET_CACHE.get(cache_key)
    if cached and time.monotonic()-cached[0]<3600:
        return cached[1]
    body={"query":query,"hitsPerPage":0,"facets":["metadata.size","metadata.brand","metadata.condition","metadata.color","metadata.material","metadata.demography","categories.lvl3"],"maxValuesPerFacet":1000}
    data=sellpy_api_search(query,SELLPY_INDEXES["newest"],body)
    result={key:list(values) for key,values in data.get("facets",{}).items() if isinstance(values,dict)}
    SELLPY_FACET_CACHE[cache_key]=(time.monotonic(),result)
    return result


def sellpy_size_label(value:str)->str:
    code=str(value)
    for prefix in ("PANTS-INCH-","WMN-EU-","MEN-EU-","KID-EU-","SHOES-EU-","WMN-INT-","MEN-INT-","KID-INT-"):
        if code.startswith(prefix):
            num=code[len(prefix):]
            return f"W{num}" if prefix=="PANTS-INCH-" else f"EU {num}" if prefix.endswith("EU-") else num
    return code


def sellpy_search(filters:dict[str,Any],sort:str="newest")->list[dict[str,Any]]:
    keywords=[str(x).strip() for x in filters.get("keywords",[]) if str(x).strip()]
    query=" ".join(keywords)
    body:dict[str,Any]={"query":query,"page":0,"hitsPerPage":96,"attributesToRetrieve":["objectID","metadata","pricing","price_SE","images","isForSale","saleStartedAt","categories","sizes","url","title"],"maxValuesPerFacet":1000}
    facets=sellpy_facet_options(query)
    facet_filters=[]
    applied=[]
    exact_fields=(("brands","metadata.brand"),("conditions","metadata.condition"),("colors","metadata.color"),("materials","metadata.material"),("genders","metadata.demography"))
    def norm(value): return "".join(ch for ch in unicodedata.normalize("NFKD",str(value)).casefold() if ch.isalnum())
    for group,field in exact_fields:
        values=[str(x).strip() for x in filters.get(group,[]) if str(x).strip()]
        allowed=facets.get(field,[])
        mapped=[]
        matched_count=0
        for value in values:
            found=next((option for option in allowed if norm(option)==norm(value)),None)
            if found:
                mapped.append(found)
                matched_count+=1
        if mapped:
            facet_filters.append([f"{field}:{value}" for value in dict.fromkeys(mapped)])
            if matched_count==len(values): applied.append(group)
    categories=[str(x).strip() for x in filters.get("categories",[]) if str(x).strip()]
    mapped_categories=[]
    category_match_counts=[]
    for category in categories:
        matches=[value for value in facets.get("categories.lvl3",[]) if category_matches(category,value)]
        category_match_counts.append(bool(matches))
        mapped_categories.extend(matches)
    if mapped_categories:
        facet_filters.append([f"categories.lvl3:{value}" for value in dict.fromkeys(mapped_categories)])
        if all(category_match_counts): applied.append("categories")
    unmapped_brands=[str(value).strip() for value in filters.get("brands",[]) if str(value).strip() and not any(norm(option)==norm(value) for option in facets.get("metadata.brand",[]))]
    query_terms=keywords+unmapped_brands
    if query_terms:
        body["query"]=" ".join(query_terms)
        if len(query_terms)>1: body["optionalWords"]=query_terms
    sizes=[str(x).strip() for x in filters.get("sizes",[]) if str(x).strip()]
    available=facets.get("metadata.size",[])
    mapped_sizes=[]
    for size in sizes:
        wanted=norm(size.removeprefix("W"))
        matched=[code for code in available if norm(sellpy_size_label(code))==norm(size) or (size.casefold().startswith("w") and code.startswith("PANTS-INCH-") and norm(sellpy_size_label(code))==wanted) or (size.casefold().startswith("eu") and sellpy_size_label(code).casefold()==size.casefold())]
        mapped_sizes.extend(matched)
    if mapped_sizes:
        facet_filters.append([f"metadata.size:{value}" for value in dict.fromkeys(mapped_sizes)])
        if all(any(norm(sellpy_size_label(code))==norm(size) or (size.casefold().startswith("w") and code.startswith("PANTS-INCH-") and norm(sellpy_size_label(code))==norm(size.removeprefix("W"))) or (size.casefold().startswith("eu") and sellpy_size_label(code).casefold()==size.casefold()) for code in mapped_sizes) for size in sizes): applied.append("sizes")
    if facet_filters: body["facetFilters"]=facet_filters
    numeric=[]
    if filters.get("price_min") not in (None,""): numeric.append(f"pricing.amount >= {float(filters['price_min'])}")
    if filters.get("price_max") not in (None,""): numeric.append(f"pricing.amount <= {float(filters['price_max'])}")
    body["filters"]="isForSale:true"+(" AND "+" AND ".join(numeric) if numeric else "")
    index=SELLPY_INDEXES.get(sort,SELLPY_INDEXES["newest"])
    hits=[]
    for page in range(5):
        body["page"]=page
        data=sellpy_api_search(query,index,body)
        batch=data.get("hits",[])
        hits.extend(batch if isinstance(batch,list) else [])
        if page+1>=int(data.get("nbPages",1)) or not batch: break
    out=[]
    for hit in hits:
        metadata=hit.get("metadata") or {}
        pricing=hit.get("pricing") or {}
        price=pricing.get("amount")
        if price is None and hit.get("price_SE"):
            price=(hit["price_SE"].get("amount") or 0)/100
        images=hit.get("images") or []
        sizes_value=metadata.get("size") or (hit.get("sizes") or [None])[0]
        categories_value=hit.get("categories") or {}
        category_values=categories_value.get("lvl3") or []
        category=category_values[0] if category_values else ""
        if hit.get("isForSale") is False: continue
        object_id=str(hit.get("objectID") or "")
        if not object_id: continue
        brand=metadata.get("brand")
        kind=metadata.get("type")
        model=metadata.get("model")
        title=str(hit.get("title") or " ".join(str(x) for x in (brand,model,kind,sellpy_size_label(sizes_value) if sizes_value else None) if x))
        color=metadata.get("color") or []
        material=metadata.get("material") or metadata.get("fabric")
        out.append({"platform":"Sellpy","source_id":object_id,"title":title,"price":float(price) if price is not None else None,"currency":"SEK","image":images[0] if images else None,"url":f"https://www.sellpy.se/item/{object_id}","brand":brand,"size":sellpy_size_label(sizes_value) if sizes_value else None,"condition":metadata.get("condition"),"color":", ".join(color) if isinstance(color,list) else color,"material":", ".join(material) if isinstance(material,list) else material,"category":category,"gender":metadata.get("demography"),"status":"unknown","_filters_applied":applied})
    return out


def ekvinta_api_list(client:httpx.Client,path:str,params:dict[str,Any]|None=None)->list[dict[str,Any]]:
    rows=[]
    page=1
    while page<=20:
        query={"page":page,"per_page":100}
        if params: query.update(params)
        response=client.get(f"{EKVINTA_API_BASE}{path}",params=query)
        response.raise_for_status()
        batch=response.json()
        if not isinstance(batch,list) or not batch: break
        rows.extend(item for item in batch if isinstance(item,dict))
        try: total_pages=int(response.headers.get("X-WP-TotalPages",page))
        except (TypeError,ValueError): total_pages=page
        if page>=total_pages or len(batch)<100: break
        page+=1
    return rows


def ekvinta_catalog_data()->dict[str,Any]:
    global EKVINTA_CATALOG_CACHE
    if EKVINTA_CATALOG_CACHE and time.monotonic()-EKVINTA_CATALOG_CACHE[0]<21600:
        return EKVINTA_CATALOG_CACHE[1]
    try:
        import html
        with httpx.Client(timeout=30,follow_redirects=True,headers={"Accept":"application/json","User-Agent":"MarketSearch/1.0"}) as client:
            categories=ekvinta_api_list(client,"/products/categories")
            brands=ekvinta_api_list(client,"/products/brands")
            attributes=ekvinta_api_list(client,"/products/attributes")
            catalog={"categories":categories,"brands":brands,"attributes":{}}
            needed={"gender","colour","material","size","waist","length","fit","sleeve length","collar"}
            for attribute in attributes:
                name=html.unescape(str(attribute.get("name") or ""))
                if name.casefold() not in needed: continue
                terms=ekvinta_api_list(client,f"/products/attributes/{attribute['id']}/terms")
                catalog["attributes"][name.casefold()]={"id":attribute["id"],"name":name,"taxonomy":attribute.get("taxonomy"),"terms":terms}
    except (httpx.HTTPError,ValueError,KeyError) as exc:
        raise RuntimeError(f"Ekvintas publika produkt-API kunde inte läsas: {exc}") from exc
    EKVINTA_CATALOG_CACHE=(time.monotonic(),catalog)
    return catalog


def ekvinta_filter_options()->dict[str,Any]:
    import html
    catalog=ekvinta_catalog_data()
    shared={name for name,_ in CATEGORY_GROUPS}
    categories=[]
    special=[]
    special_seen=set()
    for category in catalog["categories"]:
        title=html.unescape(str(category.get("name") or ""))
        if category.get("count",1)==0: continue
        if category_name(title) in shared:
            categories.append({"platform":"Ekvinta","id":str(category.get("id")),"title":title,"label":title})
        if "memorabilia" in str(category.get("slug") or "").casefold() and "sports-memorabilia" not in special_seen:
            special.append({"id":"sports-memorabilia","title":"Sports Memorabilia","label":"Sports Memorabilia"})
            special_seen.add("sports-memorabilia")
    options={"size":[],"status":[],"color":[],"material":[],"gender":[],"special_categories":special}
    for key in ("size","waist","length"):
        attribute=catalog["attributes"].get(key,{})
        for term in attribute.get("terms",[]):
            title=html.unescape(str(term.get("name") or ""))
            if title and title.casefold() not in {x["label"].casefold() for x in options["size"]}:
                options["size"].append({"id":str(term.get("slug") or title),"title":title,"label":title})
    for key,target in (("colour","color"),("material","material"),("gender","gender")):
        for term in catalog["attributes"].get(key,{}).get("terms",[]):
            title=html.unescape(str(term.get("name") or ""))
            if title and title.casefold() not in {x["label"].casefold() for x in options[target]}:
                options[target].append({"id":str(term.get("slug") or title),"title":title,"label":title})
    return {"categories":categories,"options":options}


def ekvinta_term_slugs(catalog:dict[str,Any],attribute_name:str,values:list[str])->list[str]:
    attributes=catalog["attributes"].get(attribute_name.casefold(),{})
    terms=attributes.get("terms",[])
    aliases={
        "svart":["black"],"vit":["white"],"grå":["grey","gray"],"gra":["grey","gray"],"blå":["blue"],"bla":["blue"],
        "marinblå":["navy","navy blue"],"marinbla":["navy","navy blue"],"brun":["brown"],"grön":["green"],"gron":["green"],
        "röd":["red"],"rod":["red"],"rosa":["pink"],"lila":["purple"],"gul":["yellow"],"flerfargad":["multi","multicolour","multicolor"],
        "bomull":["cotton"],"ull":["wool"],"lin":["linen"],"skinn":["leather"],"mocka":["suede"],"silke":["silk"],"viskos":["viscose"],"akryl":["acrylic"],
        "herr":["male","men","mens"],"man":["male","men","mens"],"dam":["female","women","womens"],"kvinna":["female","women","womens"],
        "barn":["kids","children"],"unisex":["unisex"],
    }
    def norm(value): return normalize_category(value)
    slugs=[]
    for value in values:
        candidates=[str(value)]
        candidates.extend(aliases.get(norm(value),[]))
        wanted={norm(candidate) for candidate in candidates}
        matched=next((term for term in terms if norm(term.get("name")) in wanted or norm(term.get("slug")) in wanted),None)
        if matched and matched.get("slug"):
            slugs.append(str(matched["slug"]))
    return list(dict.fromkeys(slugs))


def ekvinta_condition(description:str)->str|None:
    import re
    import html
    clean=html.unescape(re.sub(r"<[^>]*>"," ",description or ""))
    value=normalize_category(clean)
    if any(term in value for term in ("brandnew","newwithtags","newandunused","unusedwithtags")):
        return "Ny med prislapp"
    if any(term in value for term in ("newwithouttags","newnotags","unusedwithouttags")):
        return "Ny utan prislapp"
    if any(term in value for term in ("excellentcondition","verygoodcondition","like new","likenew")):
        return "Mycket bra"
    if any(term in value for term in ("faircondition","heavilyworn","significantwear")):
        return "Slitet"
    if any(term in value for term in ("goodusedcondition","goodcondition","usedcondition")):
        return "Gott skick"
    return None


def ekvinta_search(filters:dict[str,Any],sort:str="newest")->list[dict[str,Any]]:
    import html
    catalog=ekvinta_catalog_data()
    params_base:dict[str,Any]={"per_page":100,"catalog_visibility":"visible"}
    orderby={"newest":"date","cheapest":"price","expensive":"price"}.get(sort,"date")
    order="desc" if sort in {"newest","expensive"} else "asc"
    params_base.update({"orderby":orderby,"order":order})
    applied=[]
    categories=[str(x).strip() for x in filters.get("categories",[]) if str(x).strip()]
    category_slugs=[]
    for category in catalog["categories"]:
        title=html.unescape(str(category.get("name") or ""))
        matched_categories=[selected for selected in categories if category_matches(selected,title)]
        if category.get("count",1)>0 and matched_categories:
            category_slugs.append(str(category.get("slug") or ""))
    all_categories_mapped=all(any(category_matches(selected,html.unescape(str(category.get("name") or ""))) and category.get("count",1)>0 for category in catalog["categories"]) for selected in categories)
    if categories and category_slugs and all_categories_mapped:
        params_base["category"]=",".join(dict.fromkeys(x for x in category_slugs if x))
        applied.append("categories")

    brands=[str(x).strip() for x in filters.get("brands",[]) if str(x).strip()]
    available_brands=catalog["brands"]
    brand_slugs=[]
    for value in brands:
        normalized=normalize_category(value)
        match=next((brand for brand in available_brands if normalize_category(html.unescape(str(brand.get("name") or "")))==normalized or normalize_category(brand.get("slug"))==normalized),None)
        if match and match.get("slug"): brand_slugs.append(str(match["slug"]))
    if brands and len(brand_slugs)==len(brands):
        params_base["brand"]=",".join(dict.fromkeys(brand_slugs))
        applied.append("brands")

    attr_groups=[]
    sizes=[str(x).strip() for x in filters.get("sizes",[]) if str(x).strip()]
    size_attributes={}
    for size in sizes:
        attribute_name="waist" if size.casefold().startswith("w") else "length" if size.casefold().startswith("l") else "size"
        size_attributes.setdefault(attribute_name,[]).append(size)
    if len(size_attributes)==1:
        attribute_name,values=next(iter(size_attributes.items()))
        slugs=ekvinta_term_slugs(catalog,attribute_name,values)
        attribute=catalog["attributes"].get(attribute_name,{})
        if slugs and len(slugs)==len(values) and attribute.get("taxonomy"):
            attr_groups.append((str(attribute["taxonomy"]),slugs,"sizes"))

    for group,attribute_name,values in (
        ("colors","colour",[str(x).strip() for x in filters.get("colors",[]) if str(x).strip()]),
        ("materials","material",[str(x).strip() for x in filters.get("materials",[]) if str(x).strip()]),
        ("genders","gender",[str(x).strip() for x in filters.get("genders",[]) if str(x).strip()]),
    ):
        if not values: continue
        slugs=ekvinta_term_slugs(catalog,attribute_name,values)
        attribute=catalog["attributes"].get(attribute_name,{})
        if slugs and len(slugs)==len(values) and attribute.get("taxonomy"):
            attr_groups.append((str(attribute["taxonomy"]),slugs,group))

    search_groups=[]
    keywords=[str(x).strip() for x in filters.get("keywords",[]) if str(x).strip()]
    if keywords:
        search_groups.extend(keywords)
    elif brands and len(brand_slugs)!=len(brands):
        search_groups.extend(brands)
    if not search_groups: search_groups=[""]
    base_attributes=list(attr_groups)
    params_base_attrs={}
    for index,(taxonomy,slugs,group) in enumerate(base_attributes):
        params_base_attrs[f"attributes[{index}][attribute]"]=taxonomy
        params_base_attrs[f"attributes[{index}][slug]"]=",".join(slugs)
        if group not in applied: applied.append(group)
    if base_attributes:
        params_base_attrs["attribute_relation"]="and"
    if filters.get("price_min") not in (None,"") or filters.get("price_max") not in (None,""):
        rate=sek_rate("EUR")
        minor=100
        if filters.get("price_min") not in (None,""):
            params_base["min_price"]=str(round(float(filters["price_min"])/rate*minor))
        if filters.get("price_max") not in (None,""):
            params_base["max_price"]=str(round(float(filters["price_max"])/rate*minor))

    special=[str(x).strip().casefold() for x in filters.get("special_categories",[]) if str(x).strip()]
    memorabilia=[str(c.get("slug")) for c in catalog["categories"] if "memorabilia" in str(c.get("slug") or "").casefold()]
    if "sports memorabilia" in special or "sport" in special:
        if memorabilia:
            params_base["category"]=",".join(memorabilia)
            applied.append("special_categories")
            if "categories" in applied: applied.remove("categories")

    out=[]
    seen=set()
    try:
        with httpx.Client(timeout=30,follow_redirects=True,headers={"Accept":"application/json","User-Agent":"MarketSearch/1.0"}) as client:
            for term in dict.fromkeys(search_groups):
                params={**params_base,**params_base_attrs}
                if term: params["search"]=term
                for page in range(1,101):
                    params["page"]=page
                    response=client.get(f"{EKVINTA_API_BASE}/products",params=params)
                    response.raise_for_status()
                    rows=response.json()
                    if not isinstance(rows,list) or not rows: break
                    for product in rows:
                        if not isinstance(product,dict) or not product.get("id") or str(product["id"]) in seen: continue
                        seen.add(str(product["id"]))
                        attrs={str(a.get("name") or "").casefold():[html.unescape(str(t.get("name") or "")) for t in a.get("terms",[]) if isinstance(t,dict)] for a in product.get("attributes",[]) if isinstance(a,dict)}
                        categories_value=[html.unescape(str(c.get("name") or "")) for c in product.get("categories",[]) if isinstance(c,dict)]
                        brand_values=[html.unescape(str(b.get("name") or "")) for b in product.get("brands",[]) if isinstance(b,dict)]
                        price_data=product.get("prices") or {}
                        currency=str(price_data.get("currency_code") or "EUR").upper()
                        try:
                            amount=float(price_data.get("price"))/10**int(price_data.get("currency_minor_unit",2))
                            amount=round(amount*sek_rate(currency),2)
                        except (ValueError,TypeError): amount=None
                        images=product.get("images") or []
                        image=images[0].get("thumbnail") or images[0].get("src") if images and isinstance(images[0],dict) else None
                        title=html.unescape(str(product.get("name") or "")).strip()
                        description=html.unescape(str(product.get("description") or ""))
                        waist=attrs.get("waist",[])
                        length=attrs.get("length",[])
                        size_values=attrs.get("size",[])
                        size_label=" ".join(waist+length) if waist or length else ", ".join(size_values)
                        color=", ".join(attrs.get("colour",[])) or None
                        material=", ".join(attrs.get("material",[])) or None
                        gender=", ".join(attrs.get("gender",[])) or None
                        in_stock=product.get("is_in_stock") is not False
                        out.append({"platform":"Ekvinta","source_id":str(product["id"]),"title":title,"description":description,"price":amount,"currency":"SEK","image":image,"url":product.get("permalink"),"brand":", ".join(brand_values) or None,"size":size_label or None,"condition":ekvinta_condition(description),"color":color,"material":material,"category":" > ".join(categories_value),"gender":gender,"status":"unknown" if in_stock else "sold","_filters_applied":list(applied)})
                    try: total_pages=int(response.headers.get("X-WP-TotalPages",page))
                    except (TypeError,ValueError): total_pages=page
                    if page>=total_pages or len(rows)<100: break
    except (httpx.HTTPError,ValueError) as exc:
        raise RuntimeError(f"Ekvintas live-sökning misslyckades: {exc}") from exc
    return out


def json_feed_search(platform: str, filters: dict[str, Any]) -> list[dict[str, Any]]:
    """Fetch a user-configured JSON search endpoint; never fabricate listings.

    URL templates can contain {query}, {keywords}, {brands}, {category},
    {size}, {condition}, {color}, {material}, {min_price}, {max_price}.
    API keys are sent as Bearer auth and X-API-Key.
    """
    prefix=PLATFORM_KEYS[platform]
    endpoint=secret_or_env(f"{prefix}_FEED_URL")
    if not endpoint: return []
    if not endpoint.startswith(("https://","http://")):
        raise RuntimeError(f"{platform}: endpointen måste börja med http:// eller https://")
    values={
        "query":" ".join(filters.get("keywords",[]) + filters.get("brands",[])),
        "keywords":" ".join(filters.get("keywords",[])), "brands":" ".join(filters.get("brands",[])),
        "category":" ".join(filters.get("categories",[])), "size":" ".join(filters.get("sizes",[])),
        "condition":" ".join(filters.get("conditions",[])), "color":" ".join(filters.get("colors",[])),
        "material":" ".join(filters.get("materials",[])), "min_price":filters.get("price_min", ""), "max_price":filters.get("price_max", "")
    }
    from urllib.parse import quote
    url=endpoint
    for key,value in values.items(): url=url.replace("{"+key+"}",quote(str(value)))
    api_key=secret_or_env(f"{prefix}_API_KEY")
    headers={"Accept":"application/json"}
    if api_key: headers.update({"Authorization":f"Bearer {api_key}","X-API-Key":api_key})
    try:
        with httpx.Client(timeout=20, follow_redirects=True) as client:
            response=client.get(url,headers=headers)
            response.raise_for_status()
            data=response.json()
    except (httpx.HTTPError, ValueError) as exc:
        raise RuntimeError(f"{platform}: feed/API-fel: {exc}") from exc
    rows=data if isinstance(data,list) else data.get("items",data.get("results",data.get("listings",[]))) if isinstance(data,dict) else []
    out=[]
    for x in rows:
        if not isinstance(x,dict): continue
        source_id=x.get("id") or x.get("itemId") or x.get("listing_id")
        title=x.get("title") or x.get("name")
        url=x.get("url") or x.get("itemUrl") or x.get("permalink")
        if not source_id or not title or not url: continue
        price=x.get("price")
        currency=str(x.get("currency","SEK")).upper()
        try: price=float(price) if price is not None else None
        except (ValueError,TypeError): price=None
        if price is not None:
            price=round(price*sek_rate(currency),2)
        sold=x.get("sold") is True or str(x.get("status","")).casefold() in {"sold","sold_out","completed"}
        out.append({"platform":platform,"source_id":str(source_id),"title":str(title),"price":price,"currency":"SEK","image":x.get("image") or x.get("imageUrl") or x.get("thumbnail"),"url":str(url),"brand":x.get("brand"),"size":x.get("size"),"condition":x.get("condition"),"color":x.get("color"),"material":x.get("material"),"status":"sold" if sold else "unknown"})
    return out


def depop_size_ids(labels:list[str],api_key:str)->list[str]:
    """Resolve common size labels to Depop's documented size-set.size IDs."""
    global DEPOP_SIZE_CACHE
    if not DEPOP_SIZE_CACHE or time.monotonic()-DEPOP_SIZE_CACHE[0]>=21600:
        try:
            response=httpx.get("https://api.api.sh/depop/v1/sizes",headers={"Accept":"application/json","x-api-key":api_key},timeout=30)
            response.raise_for_status()
            data=response.json()
        except (httpx.HTTPError,ValueError) as exc:
            raise RuntimeError(f"Depop storlekslista kunde inte hämtas: {exc}") from exc
        mapping:dict[str,list[str]]={}
        def walk(nodes:list[Any],size_set:str|None=None):
            for node in nodes:
                if not isinstance(node,dict): continue
                node_id=str(node.get("id") or "")
                children=node.get("children") or []
                active_set=node_id if node_id.endswith("-sizes") else size_set
                if children:
                    walk(children,active_set)
                elif active_set and node_id:
                    name=str(node.get("name") or node_id)
                    mapping.setdefault(normalize_category(name),[]).append(f"{active_set}.{node_id}")
        walk(data.get("sizes",[]) if isinstance(data,dict) else [])
        DEPOP_SIZE_CACHE=(time.monotonic(),mapping)
    mapping=DEPOP_SIZE_CACHE[1]
    ids=[]
    for label in labels:
        key=normalize_category(label)
        ids.extend(mapping.get(key,[]))
    return list(dict.fromkeys(ids))


def depop_apish_search(filters:dict[str,Any],sort:str="newest")->list[dict[str,Any]]:
    """Search Depop through API.SH's documented public-data endpoint.

    API.SH operates the public-site connector; this is not a Depop-issued key.
    A user-provided JSON feed takes precedence over this adapter.
    """
    api_key=secret_or_env("DEPOP_API_KEY")
    if not api_key: return []
    query=" ".join(str(x).strip() for x in filters.get("keywords",[]) if str(x).strip())
    params:dict[str,str]={"q":query,"country":"us","limit":"100"}
    if sort=="cheapest": params["sort"]="price_low"
    elif sort=="expensive": params["sort"]="price_high"
    applied=[]
    brands=[str(x).strip() for x in filters.get("brands",[]) if str(x).strip()]
    if brands:
        def slugify(value:str)->str:
            normalized=unicodedata.normalize("NFKD",value.replace("’","'")).encode("ascii","ignore").decode().casefold()
            return "-".join(part for part in "".join(ch if ch.isalnum() else " " for ch in normalized).split() if part)
        unique_brands={}
        for value in brands: unique_brands.setdefault(normalize_category(value),slugify(value))
        params["brands"]=",".join(unique_brands.values())
        applied.append("brands")
    sizes=[str(x).strip() for x in filters.get("sizes",[]) if str(x).strip()]
    if sizes:
        size_ids=depop_size_ids(sizes,api_key)
        if size_ids:
            params["sizes"]=",".join(size_ids)
            applied.append("sizes")
    conditions=[]
    for value in filters.get("conditions",[]):
        label=normalize_category(value)
        if any(x in label for x in ("ny", "new", "tag")): conditions.append("brand_new")
        elif any(x in label for x in ("mycketbra","excellent","like new")): conditions.append("used_like_new")
        elif any(x in label for x in ("fair","slitet")): conditions.append("used_fair")
        elif any(x in label for x in ("bra","gott","used","begagn")): conditions.append("used_good")
    if conditions:
        params["condition"]=",".join(dict.fromkeys(conditions)); applied.append("conditions")
    colors=grailed_color_values(filters.get("colors",[]))
    if colors:
        params["colours"]=",".join(colors); applied.append("colors")
    groups_by_shared={
        "Tröjor & hoodies":["tops"],"Jeans & byxor":["bottoms"],"Skjortor & blusar":["tops"],
        "T-shirts & toppar":["tops"],"Jackor & ytterkläder":["outerwear"],"Klänningar":["dresses"],
        "Kjolar":["bottoms"],"Shorts":["bottoms"],"Skor":["footwear"],"Väskor":["accessories"],
        "Accessoarer":["accessories"],"Underkläder":["underwear"],"Badkläder":["swimwear"],
        "Sportkläder":["sportswear"],"Hem & inredning":["home"],"Elektronik":["electronics"],
        "Skönhet":["beauty"],"Böcker & media":["media"],"Leksaker & spel":["toys"],
    }
    groups=[]
    for selected in filters.get("categories",[]):
        canonical=category_name(str(selected))
        groups.extend(groups_by_shared.get(canonical,[]))
    if groups:
        params["groups"]=",".join(dict.fromkeys(groups)); applied.append("categories")
    gender_map={"herr":"male","dam":"female","unisex":"unisex"}
    genders=[gender_map[x.casefold()] for x in filters.get("genders",[]) if x.casefold() in gender_map]
    if len(genders)==1: params["gender"]=genders[0]; applied.append("genders")
    rate=sek_rate("USD")
    if filters.get("price_min") not in (None,""): params["price_min"]=str(round(float(filters["price_min"])/rate,2)); applied.append("price_min")
    if filters.get("price_max") not in (None,""): params["price_max"]=str(round(float(filters["price_max"])/rate,2)); applied.append("price_max")
    try:
        response=httpx.get("https://api.api.sh/depop/v1/search",params=params,headers={"Accept":"application/json","x-api-key":api_key},timeout=30)
        response.raise_for_status()
        data=response.json()
    except (httpx.HTTPError,ValueError) as exc:
        raise RuntimeError(f"Depop API.SH-sökning misslyckades: {exc}") from exc
    rows=data.get("items",[]) if isinstance(data,dict) else []
    out=[]
    for item in rows if isinstance(rows,list) else []:
        if not isinstance(item,dict): continue
        item_id=item.get("id")
        title=str(item.get("title") or item.get("description") or "").strip()
        url=item.get("url") or (f"https://www.depop.com/products/{item.get('slug')}/" if item.get("slug") else None)
        if not item_id or not title or not url: continue
        try:
            amount=float(item.get("price")) if item.get("price") is not None else None
            amount=round(amount*sek_rate(str(item.get("currency") or "USD")),2) if amount is not None else None
        except (TypeError,ValueError): amount=None
        sizes=item.get("sizes") or []
        colours=item.get("colours") or []
        category=" > ".join(str(x) for x in (item.get("group"),item.get("product_type")) if x)
        brand=item.get("brand")
        if brand and isinstance(brand,dict): brand=brand.get("name")
        sold=item.get("sold") is True or str(item.get("status","")).casefold() in {"sold","sold_out","status_sold"}
        out.append({"platform":"Depop","source_id":str(item_id),"title":title,"price":amount,"currency":"SEK","image":item.get("image") or (item.get("images") or [None])[0],"url":str(url),"brand":brand,"size":", ".join(str(x) for x in sizes) if isinstance(sizes,list) else sizes,"condition":item.get("condition"),"color":", ".join(str(x) for x in colours) if isinstance(colours,list) else colours,"material":None,"category":category,"gender":item.get("gender"),"status":"sold" if sold else "unknown","_filters_applied":applied})
    return out


def search_platform(platform: str, filters: dict[str, Any], sort: str = "newest") -> list[dict[str, Any]]:
    if platform == "Tradera": return tradera_search(filters,sort)
    if platform=="Grailed":
        if secret_or_env("GRAILED_FEED_URL"): return json_feed_search(platform,filters)
        return grailed_search(filters,sort)
    if platform=="Vinted":
        if secret_or_env("VINTED_FEED_URL"): return json_feed_search(platform,filters)
        return vinted_search(filters,sort)
    if platform=="Plick":
        if secret_or_env("PLICK_FEED_URL"): return json_feed_search(platform,filters)
        return plick_search(filters,sort)
    if platform=="Sellpy":
        if secret_or_env("SELLPY_FEED_URL"): return json_feed_search(platform,filters)
        return sellpy_search(filters,sort)
    if platform=="Depop":
        if secret_or_env("DEPOP_FEED_URL"): return json_feed_search(platform,filters)
        return depop_apish_search(filters,sort)
    if platform=="Ekvinta": return ekvinta_search(filters,sort)
    if platform in PLATFORM_KEYS: return json_feed_search(platform, filters)
    return []


def matches(item: dict[str,Any], f:dict[str,Any]) -> bool:
    def norm(v): return str(v or "").casefold()
    def brand_norm(v):
        raw=unicodedata.normalize("NFKD",str(v or "")).casefold()
        return "".join(ch for ch in raw if ch.isalnum())
    def values(value):
        if value is None: return []
        if isinstance(value,(list,tuple,set)): return [str(x).strip() for x in value if str(x).strip()]
        return [part.strip() for part in str(value).replace(";",",").split(",") if part.strip()]
    text=" ".join(norm(item.get(k)) for k in ("title","description","brand","size","condition","color","material","category","gender","special_categories"))
    excluded=[norm(value).strip() for value in f.get("exclude_keywords",[]) if norm(value).strip()]
    if any(value in text for value in excluded): return False
    for k in ("keywords","brands","sizes","categories","conditions","colors","materials","genders","special_categories"):
        vals=f.get(k,[])
        if not vals: continue
        if k in item.get("_filters_applied",[]): continue
        # multi-values are OR. Each filter group combines with AND.
        if k=="brands":
            searchable_brand=brand_norm(f"{item.get('brand') or ''} {item.get('title') or ''}")
            matched=any(brand_norm(value) in searchable_brand for value in vals if brand_norm(value))
        elif k=="sizes":
            listed=brand_norm(item.get("size"))
            matched=any(brand_norm(v) in listed or (brand_norm(v).startswith("eu") and listed==brand_norm(v)[2:]) for v in vals)
        elif k=="conditions":
            item_condition=normalize_category(item.get("condition"))
            equivalents={"bra":{"bra","gottskick"},"gottskick":{"bra","gottskick"},"mycketbra":{"mycketbra","verygood"},"verygood":{"mycketbra","verygood"},"nyutanprislapp":{"nyutanprislapp","nyutanlappar","newwithouttags"},"nyutanlappar":{"nyutanprislapp","nyutanlappar","newwithouttags"},"newwithouttags":{"nyutanprislapp","nyutanlappar","newwithouttags"}}
            matched=any(item_condition in equivalents.get(normalize_category(v),{normalize_category(v)}) for v in vals)
        elif k=="categories":
            item_categories=values(item.get("category"))
            matched=any(category_matches(selected,native) for selected in vals for native in item_categories)
        elif k=="genders":
            def gender_family(value):
                normalized=normalize_category(value)
                if "unisex" in normalized: return "unisex"
                # Check the full female forms before the male alias "men":
                # "women" contains that substring and was misclassified.
                if any(term in normalized for term in ("dam","kvinna","female","woman","women","womens","girl","flick")): return "female"
                if normalized in {"herr","man","male","men","mens","menswear","boy","boys","pojke","pojkar"} or any(normalized.startswith(term) for term in ("herr","menswear","mens","male","boys","boyswear","pojkar","pojke")): return "male"
                return None
            native_values=values(item.get("gender"))+values(item.get("category"))
            native_families={gender_family(value) for value in native_values}
            native_families.discard(None)
            requested={gender_family(value) for value in vals}
            requested.discard(None)
            matched=bool(native_families & requested)
        else:
            native_values=values(item.get({"keywords":"title","colors":"color","materials":"material","special_categories":"special_categories"}.get(k,k)))
            if k=="keywords": native_values+=values(item.get("description"))+values(item.get("brand"))
            matched=any(norm(value) in norm(native) for value in vals for native in native_values)
        if not matched:
            # For filters unavailable from a source, query fallback can match title text.
            modes=f.get("fallback",{}).get(k,{})
            if not modes.get(item.get("platform"),False): return False
            if not any(norm(v) in norm(item.get("title")) for v in vals): return False
    p=item.get("price")
    has_price_bound=f.get("price_min") not in (None,"") or f.get("price_max") not in (None,"")
    if has_price_bound:
        try:
            # Prices are normalized to SEK by each connector before matching.
            # An unknown price cannot satisfy a requested price range.
            p=float(p) if p is not None else None
            if p is None or not math.isfinite(p): return False
            if f.get("price_min") not in (None,"") and p<float(f["price_min"]): return False
            if f.get("price_max") not in (None,"") and p>float(f["price_max"]): return False
        except (TypeError,ValueError): return False
    return True


def stored_item_matches_limits(item:dict[str,Any],filters:dict[str,Any]) -> bool:
    """Recheck persisted rows against exclusions and price bounds before display."""
    text=" ".join(str(item.get(key) or "").casefold() for key in ("title","brand","size","condition","color","material"))
    excluded=[str(value or "").casefold().strip() for value in filters.get("exclude_keywords",[]) if str(value or "").strip()]
    if any(value in text for value in excluded): return False
    has_price_bound=filters.get("price_min") not in (None,"") or filters.get("price_max") not in (None,"")
    if has_price_bound:
        try:
            price=float(item["price"]) if item.get("price") is not None else None
            if price is None or not math.isfinite(price): return False
            if filters.get("price_min") not in (None,"") and price<float(filters["price_min"]): return False
            if filters.get("price_max") not in (None,"") and price>float(filters["price_max"]): return False
        except (KeyError,TypeError,ValueError): return False
    return True


def record_items(search_id:int,items:list[dict[str,Any]],queue_email:bool=True,expected_filters:dict[str,Any]|None=None,expected_platforms:list[str]|None=None):
    if not items:return
    with db() as c:
        if expected_filters is not None:
            if USE_POSTGRES:
                current=c.execute("SELECT filters,platforms FROM searches WHERE id=? FOR UPDATE",(search_id,)).fetchone()
            else:
                c.execute("BEGIN IMMEDIATE")
                current=c.execute("SELECT filters,platforms FROM searches WHERE id=?",(search_id,)).fetchone()
            if not current or json.loads(current["filters"])!=expected_filters or (expected_platforms is not None and json.loads(current["platforms"])!=expected_platforms):
                return
        stamp=now()
        enabled=False
        if queue_email:
            search=c.execute("""SELECT s.email_notifications_enabled,u.email FROM searches s
                JOIN app_users u ON u.id=s.user_id WHERE s.id=?""",(search_id,)).fetchone()
            enabled=bool(search and search["email_notifications_enabled"] and str(search["email"] or "").strip())
        for item in items:
            key=(search_id,item["platform"],item["source_id"])
            if item.get("status")=="sold":
                c.execute("UPDATE items SET status='sold',last_seen=? WHERE search_id=? AND platform=? AND source_id=?",(stamp,*key))
                continue
            cur=c.execute("""INSERT INTO items(search_id,platform,source_id,title,price,currency,image,url,brand,size,condition,color,material,status,first_seen,last_seen,notified)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1) ON CONFLICT(search_id,platform,source_id) DO NOTHING RETURNING id""",
            (search_id,item["platform"],item["source_id"],item["title"],item.get("price"),item.get("currency","SEK"),item.get("image"),item["url"],item.get("brand"),item.get("size"),item.get("condition"),item.get("color"),item.get("material"),item.get("status","unknown"),stamp,stamp))
            inserted=cur.fetchone()
            if inserted and enabled:
                c.execute("INSERT INTO email_outbox(search_id,item_id,created_at) VALUES(?,?,?) ON CONFLICT(item_id) DO NOTHING",(search_id,inserted["id"],stamp))
            elif not inserted:
                c.execute("UPDATE items SET title=?,price=?,image=?,url=?,status=?,last_seen=? WHERE search_id=? AND platform=? AND source_id=?",(item["title"],item.get("price"),item.get("image"),item["url"],item.get("status","unknown"),stamp,*key))


def record_item(search_id:int,item:dict[str,Any],queue_email:bool=True):
    record_items(search_id,[item],queue_email)


async def refresh_search_group(searches:list[dict[str,Any]],suppress_email:bool=False):
    if not searches:return
    first=searches[0]
    filters=json.loads(first["filters"])
    for platform in json.loads(first["platforms"]):
        started=time.perf_counter()
        try:
            results=await asyncio.to_thread(search_platform,platform,filters,first["sort"])
            log_api_metric(f"https://{platform.casefold()}.connector/search",(time.perf_counter()-started)*1000,200,metric_kind="connector")
            matching=[]
            for item in results:
                if matches(item,filters):
                    matching.append(item)
            for search in searches:
                first_fetch=not float(search.get("last_poll") or 0)
                record_items(search["id"],matching,not (suppress_email or first_fetch),expected_filters=filters,expected_platforms=json.loads(first["platforms"]))
            with db() as c: c.execute("INSERT INTO connector_status VALUES(?,?,?,?) ON CONFLICT(platform) DO UPDATE SET state=excluded.state,message=excluded.message,checked_at=excluded.checked_at",(platform,"connected" if results else "no_results","Anslutningen svarade utan fel.",now()))
        except Exception as exc:
            log_api_metric(f"https://{platform.casefold()}.connector/search",(time.perf_counter()-started)*1000,None,error_type="connector_error",metric_kind="connector")
            print("connector:",exc)
            with db() as c: c.execute("INSERT INTO connector_status VALUES(?,?,?,?) ON CONFLICT(platform) DO UPDATE SET state=excluded.state,message=excluded.message,checked_at=excluded.checked_at",(platform,"error",str(exc)[:500],now()))
async def refresh_search(search_id:int,suppress_email:bool=False):
    with db() as c: row=c.execute("SELECT * FROM searches WHERE id=?",(search_id,)).fetchone()
    if row:
        await refresh_search_group([dict(row)],suppress_email)
        if not suppress_email: await asyncio.to_thread(dispatch_due_email_digests)


async def refresh_scheduled_group(searches:list[dict[str,Any]],polled_at:float):
    """Run an independent search alongside a few peers, then record its poll time."""
    async with SCHEDULER_GROUP_SEMAPHORE:
        try:
            await refresh_search_group(searches)
        except Exception as exc:
            print("scheduler group:",str(exc)[:300])
        finally:
            try:
                with db() as c:
                    for search in searches:
                        c.execute("UPDATE searches SET last_poll=? WHERE id=?",(polled_at,search["id"]))
            except Exception as exc:
                print("scheduler poll update:",str(exc)[:200])


def email_config():
    with db() as c:
        row=c.execute("SELECT value FROM settings WHERE key='smtp_config'").fetchone()
        legacy=c.execute("SELECT value FROM settings WHERE key='email'").fetchone()
    if row:
        try: config=json.loads(fernet().decrypt(row[0].encode()).decode())
        except (InvalidToken,ValueError): config={}
    elif legacy:
        try:
            old=json.loads(fernet().decrypt(legacy[0].encode()).decode())
            config={"host":old.get("smtp_host","smtp.gmail.com"),"port":old.get("smtp_port",465),"username":old.get("sender",""),"sender":old.get("sender",""),"security":old.get("security","ssl")}
        except (InvalidToken,ValueError): config={}
    else: config={}
    config["password_configured"]=bool(get_secret("SMTP_PASSWORD"))
    config["resend_api_key_configured"]=bool(secret_or_env("RESEND_API_KEY"))
    config["resend_sender_configured"]=bool(secret_or_env("RESEND_FROM_EMAIL"))
    return config


def send_email(recipient:str,subject:str,body:str):
    conf=email_config()
    resend_key=secret_or_env("RESEND_API_KEY")
    if resend_key:
        sender=(secret_or_env("RESEND_FROM_EMAIL") or conf.get("sender") or "").strip()
        if not sender: raise RuntimeError("Ange en avsändaradress som är verifierad hos Resend.")
        try:
            response=httpx.post("https://api.resend.com/emails",headers={"Authorization":f"Bearer {resend_key}","Content-Type":"application/json"},json={"from":sender,"to":[recipient],"subject":subject,"text":body},timeout=20)
        except httpx.HTTPError as exc:
            raise RuntimeError(f"Resend kunde inte nås via HTTPS: {exc}") from exc
        if response.status_code>=400:
            try: detail=response.json().get("message") or response.json().get("name") or response.text
            except (ValueError,AttributeError): detail=response.text
            raise RuntimeError(f"Resend API HTTP {response.status_code}: {str(detail)[:220]}")
        return
    host=conf.get("host","").strip(); port=int(conf.get("port",587))
    username=conf.get("username","").strip(); password=get_secret("SMTP_PASSWORD") or ""
    sender=conf.get("sender","").strip()
    if not host or not sender: raise RuntimeError("Konfigurera Resend API eller SMTP-server och avsändaradress.")
    msg=EmailMessage(); msg["Subject"]=subject; msg["From"]=sender; msg["To"]=recipient; msg.set_content(body)
    mode=conf.get("security","ssl")
    if mode=="ssl":
        with smtplib.SMTP_SSL(host,port,timeout=20) as smtp:
            if username: smtp.login(username,password)
            smtp.send_message(msg)
    else:
        with smtplib.SMTP(host,port,timeout=20) as smtp:
            smtp.ehlo()
            if mode=="starttls": smtp.starttls(); smtp.ehlo()
            if username: smtp.login(username,password)
            smtp.send_message(msg)


def dispatch_due_email_digests():
    """Send one digest per user, throttled by that user's shortest enabled interval."""
    stamp=now()
    current=datetime.fromisoformat(stamp)
    ready=[]
    with db() as c:
        users=c.execute("""SELECT u.id,u.email,u.min_interval_seconds,u.email_digest_last_attempt_at,
            MIN(s.interval_seconds) AS shortest_interval
            FROM app_users u JOIN searches s ON s.user_id=u.id AND s.email_notifications_enabled=1
            WHERE u.is_active=1 AND trim(u.email)<>''
            AND EXISTS(SELECT 1 FROM email_outbox o JOIN searches pending_search ON pending_search.id=o.search_id
                WHERE pending_search.user_id=u.id AND pending_search.email_notifications_enabled=1 AND o.sent_at IS NULL)
            GROUP BY u.id,u.email,u.min_interval_seconds,u.email_digest_last_attempt_at""").fetchall()
        for user in users:
            interval=max(int(user["min_interval_seconds"] or 300),int(user["shortest_interval"] or 300))
            previous=str(user["email_digest_last_attempt_at"] or "")
            if previous:
                try:
                    last=datetime.fromisoformat(previous)
                    if last.tzinfo is None: last=last.replace(tzinfo=timezone.utc)
                    if (current-last).total_seconds()<interval: continue
                except ValueError: pass
            rows=c.execute("""SELECT o.id AS outbox_id,i.source_id,i.title,i.price,i.currency,i.platform,i.url,
                i.image,i.brand,i.size,i.condition,i.color,i.material,s.name AS search_name
                FROM email_outbox o JOIN items i ON i.id=o.item_id JOIN searches s ON s.id=o.search_id
                WHERE s.user_id=? AND s.email_notifications_enabled=1 AND o.sent_at IS NULL ORDER BY o.id""",(user["id"],)).fetchall()
            if not rows: continue
            c.execute("UPDATE app_users SET email_digest_last_attempt_at=? WHERE id=?",(stamp,user["id"]))
            ready.append((dict(user),[dict(row) for row in rows]))
    for user,rows in ready:
        unique=[]
        seen={}
        for row in rows:
            key=(row["platform"],row["source_id"])
            if key not in seen:
                item={**row,"search_names":[row["search_name"]]}
                seen[key]=item; unique.append(item)
            elif row["search_name"] not in seen[key]["search_names"]:
                seen[key]["search_names"].append(row["search_name"])
        lines=[f"{len(unique)} nya annonser från dina bevakningar.",""]
        for index,row in enumerate(unique,1):
            price="Pris saknas" if row["price"] is None else f"{row['price']:g} {row['currency']}"
            lines.extend([f"{index}. {row['title']}",f"Bevakningar: {', '.join(row['search_names'])}",f"Pris: {price}",f"Marknadsplats: {row['platform']}"])
            for label,key in (("Märke","brand"),("Storlek","size"),("Skick","condition"),("Färg","color"),("Material","material")):
                if row.get(key): lines.append(f"{label}: {row[key]}")
            if row.get("image"): lines.append(f"Bild: {row['image']}")
            lines.extend([f"Annons: {row['url']}",""])
        outbox_ids=[row["outbox_id"] for row in rows]
        try:
            send_email(user["email"],f"{len(unique)} nya annonser i dina bevakningar","\n".join(lines))
        except Exception as exc:
            with db() as c:
                for outbox_id in outbox_ids:c.execute("UPDATE email_outbox SET attempts=attempts+1,last_error=? WHERE id=?",(str(exc)[:500],outbox_id))
            print("email digest delivery:",exc)
            continue
        with db() as c:
            for outbox_id in outbox_ids:c.execute("UPDATE email_outbox SET attempts=attempts+1,last_error=NULL,sent_at=? WHERE id=?",(stamp,outbox_id))


async def scheduler():
    global LAST_METRIC_PRUNE
    while True:
        try:
            with db() as c:
                active_cutoff=(datetime.now(timezone.utc)-timedelta(seconds=120)).isoformat()
                rows=[dict(r) for r in c.execute("""SELECT s.*,u.min_interval_seconds,u.email,u.last_active_at FROM searches s
                    JOIN app_users u ON u.id=s.user_id WHERE u.is_active=1
                    AND ((s.email_notifications_enabled=1 AND trim(u.email)<>'') OR u.last_active_at>?)""",(active_cutoff,))]
            stamp=datetime.now(timezone.utc).timestamp()
            if stamp-LAST_METRIC_PRUNE>3600:
                with db() as c: c.execute("DELETE FROM api_request_metrics WHERE checked_at<?",((datetime.now(timezone.utc)-timedelta(days=30)).isoformat(),))
                LAST_METRIC_PRUNE=stamp
            groups={}
            for row in rows:
                interval=max(int(row["interval_seconds"]),int(row["min_interval_seconds"]))
                signature=json.dumps({"filters":json.loads(row["filters"]),"platforms":json.loads(row["platforms"]),"sort":row["sort"]},sort_keys=True,separators=(",",":"))
                fingerprint=hashlib.sha256(signature.encode()).hexdigest()
                # Stable phase spreads distinct work but aligns identical queries across accounts.
                phase=int(fingerprint[:8],16)%max(1,interval)
                last_poll=float(row["last_poll"] or 0)
                due=(stamp-last_poll>=interval) if last_poll else (int(stamp)%interval>=phase)
                # The remote search result does not depend on a user's polling
                # interval. If matching searches become due in the same tick,
                # fetch once and fan the result out to every due subscriber.
                if due: groups.setdefault(fingerprint,[]).append(row)
            if groups:
                await asyncio.gather(*(refresh_scheduled_group(group,stamp) for group in groups.values()))
            await asyncio.to_thread(dispatch_due_email_digests)
        except Exception as e: print("scheduler:",e)
        await asyncio.sleep(max(5,int(os.getenv("POLL_INTERVAL_SECONDS","5"))))


@asynccontextmanager
async def lifespan(app):
    init_db()
    task=asyncio.create_task(scheduler())
    yield
    task.cancel()


app=FastAPI(title="Market search",lifespan=lifespan)
app.add_middleware(GZipMiddleware,minimum_size=1024)
app.mount("/static",StaticFiles(directory=ROOT/"static"),name="static")
templates=Jinja2Templates(directory=ROOT/"templates")

@app.middleware("http")
async def static_asset_cache(request:Request,call_next):
    response=await call_next(request)
    if request.url.path.startswith("/static/"):
        response.headers["Cache-Control"]="public, max-age=86400"
    return response

@app.post("/api/auth/login")
async def login(request:Request,response:Response):
    form_submission="application/x-www-form-urlencoded" in request.headers.get("content-type","")
    try:
        if form_submission:
            fields=parse_qs((await request.body()).decode("utf-8",errors="replace"))
            payload={key:values[-1] for key,values in fields.items() if values}
        else:
            payload=await request.json()
        if not isinstance(payload,dict): payload={}
    except (UnicodeDecodeError,ValueError):
        payload={}
    code=str(payload.get("code", "")).strip()
    if not code or len(code)>300:
        if form_submission:
            response.status_code=303; response.headers["Location"]="/?login=failed"; return response
        raise HTTPException(401,"Koden är felaktig eller kontot är avstängt.")
    with db() as c:
        user=c.execute("SELECT id,is_active FROM app_users WHERE code_hash=?",(code_digest(code),)).fetchone()
        if not user or not user["is_active"]:
            if form_submission:
                response.status_code=303; response.headers["Location"]="/?login=failed"; return response
            raise HTTPException(401,"Koden är felaktig eller kontot är avstängt.")
        token=secrets.token_urlsafe(32)
        expires=datetime.now(timezone.utc)+timedelta(days=30)
        c.execute("INSERT INTO user_sessions(token_hash,user_id,expires_at,created_at) VALUES(?,?,?,?)",
            (session_digest(token),user["id"],expires.isoformat(),now()))
    response.set_cookie("market_session",token,max_age=30*86400,httponly=True,secure=login_cookie_secure(),samesite="lax",path="/")
    if form_submission:
        response.status_code=303; response.headers["Location"]="/"; return response
    return {"ok":True}


@app.post("/api/auth/logout")
def logout(request:Request,response:Response):
    token=request.cookies.get("market_session","")
    if token:
        with db() as c: c.execute("DELETE FROM user_sessions WHERE token_hash=?",(session_digest(token),))
    response.delete_cookie("market_session",path="/",secure=login_cookie_secure(),httponly=True,samesite="lax")
    return {"ok":True}


@app.get("/api/auth/me")
def who_am_i(user=Depends(require_user)):
    return user


@app.post("/api/auth/presence")
def update_presence(user=Depends(require_user)):
    with db() as c:
        c.execute("UPDATE app_users SET last_active_at=? WHERE id=?",(now(),user["id"]))
    return {"ok":True}


@app.get("/",response_class=HTMLResponse)
def home(request:Request):
    user=current_user(request)
    return templates.TemplateResponse(request,"index.html",{"current_user":user,"platforms":PLATFORMS,"sellpy_defaults":{"application_id":sellpy_default("SELLPY_ALGOLIA_APP_ID"),"search_key":sellpy_default("SELLPY_ALGOLIA_SEARCH_KEY")},"grailed_defaults":{"application_id":grailed_default("GRAILED_ALGOLIA_APP_ID"),"search_key":grailed_default("GRAILED_ALGOLIA_SEARCH_KEY")},"tradera_ready":bool(os.getenv("TRADERA_APP_ID") and os.getenv("TRADERA_APP_KEY"))})

@app.get("/api/searches")
def list_searches(user=Depends(require_user)):
    with db() as c:return [dict(r) for r in c.execute("SELECT * FROM searches WHERE user_id=? ORDER BY id",(user["id"],))]

@app.delete("/api/searches/{sid}")
def delete_search(sid:int,user=Depends(require_user)):
    with db() as c:
        owner_search(sid,user["id"])
        c.execute("DELETE FROM email_outbox WHERE search_id=?",(sid,))
        c.execute("DELETE FROM items WHERE search_id=?",(sid,))
        c.execute("DELETE FROM searches WHERE id=?",(sid,))
    return {"ok":True}

@app.post("/api/searches")
async def create_search(payload:dict[str,Any],user=Depends(require_user)):
    name=str(payload.get("name","Ny bevakning")).strip()[:80]
    if not name: raise HTTPException(400,"Namn krävs")
    with db() as c:
        count=c.execute("SELECT COUNT(*) AS n FROM searches WHERE user_id=?",(user["id"],)).fetchone()["n"]
    if count>=user["max_searches"]: raise HTTPException(403,"Du har nått maxantalet bevakningar för kontot.")
    with db() as c:
        row=c.execute("SELECT value FROM settings WHERE key='general'").fetchone()
    defaults=GENERAL_DEFAULTS | (json.loads(row[0]) if row else {})
    try:
        requested_interval=int(payload.get("interval_seconds",max(300,int(defaults["default_interval_seconds"]))))
        interval=max(user["min_interval_seconds"],min(86400,requested_interval))
    except (TypeError,ValueError): raise HTTPException(400,"Ogiltigt uppdateringsintervall")
    markets=payload.get("markets",list(PLATFORM_TO_MARKET.values()))
    selected_platforms=list(dict.fromkeys(MARKET_TO_PLATFORM.get(str(m).casefold()) for m in markets if MARKET_TO_PLATFORM.get(str(m).casefold())))
    if not selected_platforms and "markets" in payload:
        raise HTTPException(400,"Välj minst en marknad")
    if not selected_platforms:
        selected_platforms=payload.get("platforms",["Vinted"])
    with db() as c:
        row=c.execute("INSERT INTO searches(user_id,name,filters,platforms,markets,sort,interval_seconds,email_notifications_enabled,created_at) VALUES(?,?,?,?,?,?,?,?,?) RETURNING id",(user["id"],name,json.dumps(payload.get("filters",{})),json.dumps(selected_platforms),json.dumps(markets),payload.get("sort","newest"),interval,int(bool(payload.get("email_notifications_enabled",True))),now())).fetchone()
    return {"id":row["id"],"queued":True}


@app.put("/api/searches/{sid}")
async def edit_search(sid:int,payload:dict[str,Any],user=Depends(require_user)):
    raw_name=payload.get("name","Ny bevakning")
    name=str(raw_name).strip()[:80]
    if not name: raise HTTPException(400,"Namn krävs")
    markets=payload.get("markets",[])
    selected_platforms=list(dict.fromkeys(MARKET_TO_PLATFORM.get(str(m).casefold()) for m in markets if MARKET_TO_PLATFORM.get(str(m).casefold())))
    if not selected_platforms: raise HTTPException(400,"Välj minst en marknad")
    sort=payload.get("sort","newest")
    if sort not in {"newest","cheapest","expensive"}: raise HTTPException(400,"Ogiltig sortering")
    try: interval=max(user["min_interval_seconds"],min(86400,int(payload.get("interval_seconds",300))))
    except (TypeError,ValueError): raise HTTPException(400,"Ogiltigt uppdateringsintervall")
    with db() as c:
        existing=owner_search(sid,user["id"])
        filters=json.dumps(payload.get("filters",{}))
        platforms=json.dumps(selected_platforms)
        filters_changed=json.loads(existing["filters"])!=payload.get("filters",{}) or json.loads(existing["platforms"])!=selected_platforms
        if filters_changed:
            # Previously matched rows must not survive a change to the query:
            # the results endpoint and browser delta cache otherwise keep
            # showing listings captured under the old criteria.
            c.execute("DELETE FROM email_outbox WHERE search_id=?",(sid,))
            c.execute("DELETE FROM items WHERE search_id=?",(sid,))
        c.execute("UPDATE searches SET name=?,filters=?,platforms=?,markets=?,sort=?,interval_seconds=?,email_notifications_enabled=?,last_poll=0 WHERE id=?",(name,filters,platforms,json.dumps(markets),sort,interval,int(bool(payload.get("email_notifications_enabled",True))),sid))
    return {"id":sid,"updated":True,"queued":True,"results_reset":filters_changed}

@app.get("/api/searches/{sid}/items")
def search_items(sid:int, sort:str|None=None,limit:int=40,offset:int=0,since:str|None=None,user=Depends(require_user)):
    with db() as c:
        s=owner_search(sid,user["id"])
        filters=json.loads(s["filters"] or "{}")
        order={"newest":"first_seen DESC,id DESC","cheapest":"price ASC,id ASC","expensive":"price DESC,id DESC"}.get(sort or s["sort"],"first_seen DESC,id DESC")
        server_time=now()
        candidates=c.execute("SELECT * FROM items WHERE search_id=? AND status!='sold'",(sid,)).fetchall()
        invalid=[dict(row) for row in candidates if not stored_item_matches_limits(dict(row),filters)]
        if invalid:
            ids=[row["id"] for row in invalid]
            placeholders=",".join("?" for _ in ids)
            c.execute(f"DELETE FROM email_outbox WHERE item_id IN ({placeholders})",ids)
            c.execute(f"DELETE FROM items WHERE id IN ({placeholders})",ids)
        if since:
            # Include sold rows in deltas so browsers can evict cached listings.
            rows=c.execute(f"SELECT * FROM items WHERE search_id=? AND last_seen>=? ORDER BY {order} LIMIT 2001",(sid,since)).fetchall()
            tombstones=[{**row,"status":"filtered"} for row in invalid]
            items=tombstones+[dict(row) for row in rows[:2000]]
            return {"items":items,"truncated":len(rows)>2000 or len(items)>2000,"server_time":server_time}
        limit=max(1,min(100,int(limit)))
        offset=max(0,int(offset))
        rows=c.execute(f"SELECT * FROM items WHERE search_id=? AND status!='sold' ORDER BY {order} LIMIT ? OFFSET ?",(sid,limit+1,offset)).fetchall()
        items=[dict(r) for r in rows[:limit]]
        return {"items":items,"offset":offset,"next_offset":offset+len(items),"has_more":len(rows)>limit,"server_time":server_time}

@app.patch("/api/searches/{sid}/settings")
def update_search_settings(sid:int,payload:dict[str,Any],user=Depends(require_user)):
    try: interval=max(user["min_interval_seconds"],min(86400,int(payload.get("interval_seconds",300))))
    except (TypeError,ValueError): raise HTTPException(400,"Ogiltigt uppdateringsintervall")
    sort=payload.get("sort","newest")
    if sort not in {"newest","cheapest","expensive"}: raise HTTPException(400,"Ogiltig sortering")
    with db() as c:
        owner_search(sid,user["id"])
        cur=c.execute("UPDATE searches SET interval_seconds=?,sort=? WHERE id=? AND user_id=?",(interval,sort,sid,user["id"]))
        if not cur.rowcount: raise HTTPException(404,"Bevakningen hittades inte")
    return {"ok":True}

@app.post("/api/searches/{sid}/refresh")
async def refresh(sid:int,user=Depends(require_user)):
    owner_search(sid,user["id"])
    await refresh_search(sid); return {"ok":True}


@app.get("/api/vinted/filter-options")
def vinted_filter_options_api(query:str="",categories:str="",user=Depends(require_user)):
    try:
        selected=[x.strip() for x in categories.split("||") if x.strip()]
        return vinted_filter_payload(query[:160],selected)
    except RuntimeError as exc:
        raise HTTPException(502,str(exc)) from exc


@app.get("/api/market-filter-options")
def market_filter_options_api(markets:str="",query:str="",categories:str="",user=Depends(require_user)):
    selected={x.strip().casefold() for x in markets.split("||") if x.strip()}
    platforms={"vinted sverige":"Vinted","plick sverige":"Plick","sellpy sverige":"Sellpy","tradera sverige":"Tradera","depop":"Depop","grailed":"Grailed","ekvinta":"Ekvinta","ekvinta eu":"Ekvinta"}
    wanted={platforms[x] for x in selected if x in platforms}
    selected_categories=[x.strip() for x in categories.split("||") if x.strip()]
    result={"categories":[],"options":{"size":[],"status":[],"color":[],"material":[],"gender":[],"special_categories":[]}}
    raw_categories=[]
    def add(group,items):
        target=result["options"][group]
        seen={str(x.get("label") or x.get("title") or "").casefold() for x in target}
        for item in items:
            label=str(item.get("label") or item.get("title") or "")
            if label and label.casefold() not in seen:
                target.append({"id":str(item.get("id",label)),"title":str(item.get("title",label)),"label":label})
                seen.add(label.casefold())
    try:
        if "Vinted" in wanted:
            v=vinted_filter_payload(query[:160],selected_categories)
            raw_categories.extend({"platform":"Vinted",**item} for item in v.get("categories",[]) if item.get("leaf"))
            for code,target in (("size","size"),("status","status"),("color","color"),("material","material")):
                add_option= v.get("options",{}).get(code,[])
                seen={x["label"].casefold() for x in result["options"][target]}
                for item in add_option:
                    label=str(item.get("label") or item.get("title") or "")
                    if label and label.casefold() not in seen:
                        result["options"][target].append({"id":item.get("id",label),"title":item.get("title",label),"label":label})
                        seen.add(label.casefold())
        if "Plick" in wanted:
            p=plick_filter_options(selected_categories)
            raw_categories.extend({"platform":"Plick",**item} for item in p.get("categories",[]))
            for p_group,target in (("sizes","size"),("genders","gender")):
                seen={x["label"].casefold() for x in result["options"][target]}
                for item in p.get(p_group,[]):
                    label=item["label"]
                    if label.casefold() not in seen:
                        result["options"][target].append(item); seen.add(label.casefold())
        if "Sellpy" in wanted:
            facets=sellpy_facet_options(query[:160])
            raw_categories.extend({"platform":"Sellpy","id":x,"title":x.split(">")[-1].strip(),"label":x} for x in facets.get("categories.lvl3",[]))
            def decode_size(value):
                label=sellpy_size_label(value)
                if value.startswith(("WMN-EU-","MEN-EU-","KID-EU-","SHOES-EU-")): return label
                return label
            seen={x["label"].casefold() for x in result["options"]["size"]}
            for value in facets.get("metadata.size",[]):
                label=decode_size(value)
                if label and label.casefold() not in seen:
                    result["options"]["size"].append({"id":value,"title":label,"label":label}); seen.add(label.casefold())
            for code,target in (("metadata.condition","status"),("metadata.color","color"),("metadata.material","material")):
                seen={x["label"].casefold() for x in result["options"][target]}
                for value in facets.get(code,[]):
                    if value.casefold() not in seen:
                        result["options"][target].append({"id":value,"title":value,"label":value}); seen.add(value.casefold())
            seen={x["label"].casefold() for x in result["options"]["gender"]}
            for value in facets.get("metadata.demography",[]):
                if value.casefold() not in seen:
                    result["options"]["gender"].append({"id":value,"title":value,"label":value}); seen.add(value.casefold())
        if "Tradera" in wanted:
            raw_categories.extend({"platform":"Tradera",**item} for item in tradera_category_tree() if item.get("leaf"))
        if "Grailed" in wanted:
            grailed_options=grailed_filter_options(query[:160])
            raw_categories.extend(grailed_options.get("categories",[]))
            for option_group in ("size","status","color","gender","special_categories"):
                add(option_group,grailed_options.get("options",{}).get(option_group,[]))
        if "Ekvinta" in wanted:
            ekvinta_options=ekvinta_filter_options()
            raw_categories.extend(ekvinta_options.get("categories",[]))
            for option_group in ("size","color","material","gender","special_categories"):
                add(option_group,ekvinta_options.get("options",{}).get(option_group,[]))
        if "Depop" in wanted and (secret_or_env("DEPOP_FEED_URL") or secret_or_env("DEPOP_API_KEY")):
            raw_categories.extend({"platform":"Depop","title":name,"label":name} for name,_ in CATEGORY_GROUPS)
        result["categories"]=merge_market_categories(raw_categories)
        return result
    except RuntimeError as exc:
        raise HTTPException(502,str(exc)) from exc

@app.get("/api/status")
def status(user=Depends(require_user)):
    configured=bool((get_secret("TRADERA_APP_ID") or os.getenv("TRADERA_APP_ID")) and (get_secret("TRADERA_APP_KEY") or os.getenv("TRADERA_APP_KEY")))
    states={}
    for p in PLATFORMS:
        if p=="Tradera": states[p]="configured" if configured else "requires developer credentials"
        elif p=="Vinted": states[p]="configured (custom feed)" if secret_or_env("VINTED_FEED_URL") else "direct Vinted catalog session (manual session configured)" if vinted_manual_credentials_configured() else "direct Vinted catalog session"
        elif p=="Plick": states[p]="ready (Plick Sverige)" if not secret_or_env("PLICK_FEED_URL") else "configured (custom feed)"
        elif p=="Sellpy": states[p]="ready (Sellpy Sverige)" if not secret_or_env("SELLPY_FEED_URL") else "configured (custom feed)"
        elif p=="Depop": states[p]="configured (authorized JSON feed)" if secret_or_env("DEPOP_FEED_URL") else "connected via API.SH" if secret_or_env("DEPOP_API_KEY") else "requires API.SH API key or a Depop-approved JSON search feed (direct endpoint returns HTTP 403)"
        elif p=="Grailed": states[p]="ready (live Grailed public search index)" if grailed_default("GRAILED_ALGOLIA_SEARCH_KEY") else "requires a Grailed search key"
        elif p=="Ekvinta": states[p]="ready (public WooCommerce Store API)"
        elif p in PLATFORM_KEYS:
            prefix=PLATFORM_KEYS[p]
            states[p]="configured (custom feed)" if secret_or_env(f"{prefix}_FEED_URL") else "requires a JSON API/feed endpoint"
        else: states[p]="no connector available"
    return {"tradera_configured":configured,"platforms":states}


@app.get("/api/admin/api-status")
def admin_api_status(user=Depends(require_admin)):
    providers=list(dict.fromkeys([*PLATFORMS,"Frankfurter"]))
    results=[]
    day_ago=(datetime.now(timezone.utc)-timedelta(days=1)).isoformat()
    minute_ago=(datetime.now(timezone.utc)-timedelta(minutes=1)).isoformat()
    with db() as c:
        known=c.execute("SELECT DISTINCT platform FROM api_request_metrics").fetchall()
        providers=list(dict.fromkeys([*providers,*[r[0] for r in known]]))
        for platform in providers:
            stats=c.execute("""SELECT SUM(CASE WHEN metric_kind='http' THEN 1 ELSE 0 END) AS total,
                AVG(CASE WHEN metric_kind='connector' THEN duration_ms END) AS avg_ms,
                SUM(CASE WHEN metric_kind='http' AND error_type IS NOT NULL THEN 1 ELSE 0 END) AS errors,
                SUM(CASE WHEN metric_kind='http' AND (status_code=429 OR error_type IN ('rate_limit','quota_error')) THEN 1 ELSE 0 END) AS limits
                FROM api_request_metrics WHERE platform=? AND checked_at>=?""",(platform,day_ago)).fetchone()
            rpm=c.execute("SELECT COUNT(*) AS n FROM api_request_metrics WHERE platform=? AND metric_kind='http' AND checked_at>=?",(platform,minute_ago)).fetchone()["n"]
            latest=c.execute("SELECT duration_ms,status_code,error_type,limit_value,remaining_value,retry_after,checked_at,endpoint,diagnostic FROM api_request_metrics WHERE platform=? AND metric_kind='connector' ORDER BY id DESC LIMIT 1",(platform,)).fetchone()
            latest_request=c.execute("SELECT duration_ms,status_code,error_type,limit_value,remaining_value,retry_after,checked_at,endpoint,diagnostic FROM api_request_metrics WHERE platform=? AND metric_kind='http' ORDER BY id DESC LIMIT 1",(platform,)).fetchone()
            connector_status=c.execute("SELECT state,message,checked_at FROM connector_status WHERE platform=?",(platform,)).fetchone()
            limit=c.execute("SELECT requests_per_minute,requests_per_day,slow_threshold_ms FROM api_limits WHERE platform=?",(platform,)).fetchone()
            rpm_limit=limit["requests_per_minute"] if limit else None
            day_limit=limit["requests_per_day"] if limit else None
            slow=limit["slow_threshold_ms"] if limit else 5000
            errors=int(stats["errors"] or 0); limit_errors=int(stats["limits"] or 0)
            total=int(stats["total"] or 0)
            state="unmätt" if not latest else "ok"
            if latest and (latest["error_type"] or (latest["status_code"] or 0)>=400): state="fel"
            elif latest and latest["duration_ms"]>=slow: state="långsam"
            if (rpm_limit and rpm>rpm_limit) or (day_limit and total>day_limit): state="gräns överskriden"
            elif limit_errors: state="kvotfel senaste dygnet" if not latest_request or latest_request["error_type"] not in ("rate_limit","quota_error") else "gräns överskriden"
            results.append({"platform":platform,"state":state,"calls_24h":total,"calls_per_minute":rpm,
                "requests_per_minute_limit":rpm_limit,"requests_per_day_limit":day_limit,
                "rpm_exceeded":bool(rpm_limit and rpm>rpm_limit),"daily_exceeded":bool(day_limit and total>day_limit),
                "average_ms_24h":round(float(stats["avg_ms"] or 0),1),"errors_24h":errors,"rate_limit_errors_24h":limit_errors,
                "slow_threshold_ms":slow,"last":dict(latest) if latest else None,"last_request":dict(latest_request) if latest_request else None,
                "connector_state":connector_status["state"] if connector_status else None,
                "connector_message":connector_status["message"] if connector_status and connector_status["state"]=="error" else None,
                "connector_checked_at":connector_status["checked_at"] if connector_status else None})
    return {"providers":results}


@app.get("/api/admin/api-failures")
def admin_api_failures(limit:int=100,offset:int=0,platform:str="",user=Depends(require_admin)):
    if limit<1 or limit>100: raise HTTPException(400,"Sidstorleken måste vara mellan 1 och 100.")
    if offset<0 or offset>10_000_000: raise HTTPException(400,"Ogiltig sidposition.")
    platform=platform.strip()
    if platform and platform not in {*PLATFORMS,"Frankfurter","API.SH"}:
        raise HTTPException(400,"Okänd API-källa.")
    where=" WHERE platform=?" if platform else ""
    params=(platform,) if platform else ()
    with db() as c:
        total=c.execute("SELECT COUNT(*) AS n FROM api_failure_logs"+where,params).fetchone()["n"]
        rows=c.execute("SELECT id,platform,endpoint,occurred_at,duration_ms,status_code,error_type,diagnostic FROM api_failure_logs"+where+" ORDER BY id DESC LIMIT ? OFFSET ?",(*params,limit,offset)).fetchall()
    return {"total":int(total),"limit":limit,"offset":offset,"failures":[dict(row) for row in rows]}


@app.put("/api/admin/api-limits")
def set_api_limit(payload:dict[str,Any],user=Depends(require_admin)):
    platform=str(payload.get("platform","")).strip()
    if platform not in {*PLATFORMS,"Frankfurter"}: raise HTTPException(400,"Okänd API-källa.")
    def optional_limit(name):
        value=payload.get(name)
        if value in (None,""): return None
        try: value=int(value)
        except (TypeError,ValueError): raise HTTPException(400,"Anropsgränsen måste vara ett heltal.")
        if value<1 or value>10_000_000: raise HTTPException(400,"Anropsgränsen ligger utanför tillåtet intervall.")
        return value
    rpm=optional_limit("requests_per_minute"); daily=optional_limit("requests_per_day")
    try: slow=max(100,min(120_000,int(payload.get("slow_threshold_ms",5000))))
    except (TypeError,ValueError): raise HTTPException(400,"Ogiltig svarstidsgräns.")
    with db() as c:
        c.execute("INSERT INTO api_limits(platform,requests_per_minute,requests_per_day,slow_threshold_ms) VALUES(?,?,?,?) ON CONFLICT(platform) DO UPDATE SET requests_per_minute=excluded.requests_per_minute,requests_per_day=excluded.requests_per_day,slow_threshold_ms=excluded.slow_threshold_ms",(platform,rpm,daily,slow))
    return {"ok":True}


@app.get("/api/admin/users")
def admin_users(user=Depends(require_admin)):
    with db() as c:
        rows=c.execute("""SELECT u.id,u.display_name,u.email,u.is_admin,u.is_active,u.min_interval_seconds,u.max_searches,u.created_at,
            (SELECT COUNT(*) FROM searches s WHERE s.user_id=u.id) AS search_count
            FROM app_users u ORDER BY u.is_admin DESC,u.id""").fetchall()
    return [dict(row) for row in rows]


@app.post("/api/admin/users")
def create_user(payload:dict[str,Any],user=Depends(require_admin)):
    name=str(payload.get("display_name","")).strip()[:80]
    email=str(payload.get("email","")).strip()
    try:
        minimum=max(60,min(86400,int(payload.get("min_interval_seconds",300))))
        maximum=max(0,min(10000,int(payload.get("max_searches",3))))
    except (TypeError,ValueError): raise HTTPException(400,"Ogiltiga kontogränser.")
    if not name: raise HTTPException(400,"Kontonamn krävs.")
    if email and ("@" not in email or "." not in email.rsplit("@",1)[-1]): raise HTTPException(400,"Ogiltig e-postadress.")
    code=secrets.token_urlsafe(24)
    with db() as c:
        row=c.execute("INSERT INTO app_users(code_hash,display_name,email,min_interval_seconds,max_searches,created_at) VALUES(?,?,?,?,?,?) RETURNING id",(code_digest(code),name,email,minimum,maximum,now())).fetchone()
    return {"id":row["id"],"code":code,"message":"Visa koden nu och spara den säkert; den visas inte igen."}


@app.patch("/api/admin/users/{user_id}")
def update_user(user_id:int,payload:dict[str,Any],user=Depends(require_admin)):
    with db() as c:
        target=c.execute("SELECT * FROM app_users WHERE id=?",(user_id,)).fetchone()
        if not target: raise HTTPException(404,"Kontot hittades inte.")
        name=str(payload.get("display_name",target["display_name"])).strip()[:80]
        email=str(payload.get("email",target["email"])).strip()
        try:
            minimum=max(60,min(86400,int(payload.get("min_interval_seconds",target["min_interval_seconds"]))))
            maximum=max(0,min(10000,int(payload.get("max_searches",target["max_searches"]))))
        except (TypeError,ValueError): raise HTTPException(400,"Ogiltiga kontogränser.")
        active=int(bool(payload.get("is_active",target["is_active"])))
        if not name: raise HTTPException(400,"Kontonamn krävs.")
        if email and ("@" not in email or "." not in email.rsplit("@",1)[-1]): raise HTTPException(400,"Ogiltig e-postadress.")
        if target["is_admin"] and not active: raise HTTPException(400,"Admin-kontot kan inte stängas av här.")
        c.execute("UPDATE app_users SET display_name=?,email=?,min_interval_seconds=?,max_searches=?,is_active=? WHERE id=?",(name,email,minimum,maximum,active,user_id))
        if not active: c.execute("DELETE FROM user_sessions WHERE user_id=?",(user_id,))
    return {"ok":True}


@app.delete("/api/admin/users/{user_id}")
def delete_user(user_id:int,user=Depends(require_admin)):
    if user_id==user["id"]: raise HTTPException(400,"Du kan inte ta bort ditt eget konto.")
    with db() as c:
        target=c.execute("SELECT id,is_admin FROM app_users WHERE id=?",(user_id,)).fetchone()
        if not target: raise HTTPException(404,"Kontot hittades inte.")
        if target["is_admin"]:
            admins=c.execute("SELECT COUNT(*) AS n FROM app_users WHERE is_admin=1 AND is_active=1").fetchone()["n"]
            if admins<=1: raise HTTPException(400,"Det sista aktiva adminkontot kan inte tas bort.")
        search_ids=[row[0] for row in c.execute("SELECT id FROM searches WHERE user_id=?",(user_id,)).fetchall()]
        for search_id in search_ids:
            c.execute("DELETE FROM email_outbox WHERE search_id=?",(search_id,))
            c.execute("DELETE FROM items WHERE search_id=?",(search_id,))
        c.execute("DELETE FROM searches WHERE user_id=?",(user_id,))
        c.execute("DELETE FROM user_sessions WHERE user_id=?",(user_id,))
        c.execute("DELETE FROM app_users WHERE id=?",(user_id,))
    return {"ok":True}


@app.post("/api/admin/users/{user_id}/reset-code")
def reset_user_code(user_id:int,user=Depends(require_admin)):
    code=secrets.token_urlsafe(24)
    with db() as c:
        row=c.execute("SELECT is_admin FROM app_users WHERE id=?",(user_id,)).fetchone()
        if not row: raise HTTPException(404,"Kontot hittades inte.")
        c.execute("UPDATE app_users SET code_hash=? WHERE id=?",(code_digest(code),user_id))
        c.execute("DELETE FROM user_sessions WHERE user_id=?",(user_id,))
    return {"code":code,"message":"Den gamla koden har återkallats; den nya visas bara nu."}


@app.get("/api/admin/smtp")
def get_smtp_settings(user=Depends(require_admin)):
    conf=email_config()
    return {k:conf.get(k) for k in ("host","port","username","sender","security","password_configured","resend_api_key_configured")}


@app.put("/api/admin/smtp")
def save_smtp_settings(payload:dict[str,Any],user=Depends(require_admin)):
    host=str(payload.get("host","")).strip()[:255]
    sender=str(payload.get("sender","")).strip()[:255]
    username=str(payload.get("username","")).strip()[:255]
    security=str(payload.get("security","starttls")).strip().lower()
    try: port=int(payload.get("port",587))
    except (TypeError,ValueError): raise HTTPException(400,"Ogiltig SMTP-port.")
    if not host or not sender or "@" not in sender or not 1<=port<=65535: raise HTTPException(400,"Ange server, giltig port och avsändaradress.")
    if security not in {"ssl","starttls","none"}: raise HTTPException(400,"Välj SSL, STARTTLS eller ingen kryptering.")
    old=email_config()
    config={"host":host,"port":port,"username":username,"sender":sender,"security":security}
    encrypted=fernet().encrypt(json.dumps(config).encode()).decode()
    with db() as c:
        c.execute("INSERT INTO settings(key,value) VALUES('smtp_config',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(encrypted,))
        password=str(payload.get("password","")).strip()
        if password:
            secret=fernet().encrypt(password.encode()).decode()
            c.execute("INSERT INTO settings(key,value) VALUES('secret:SMTP_PASSWORD',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(secret,))
        elif not old.get("password_configured") and username:
            raise HTTPException(400,"SMTP-lösenord krävs när användarnamn är angivet.")
    return get_smtp_settings(user)


@app.post("/api/admin/smtp/test")
def test_smtp(user=Depends(require_admin)):
    if not user["email"]: raise HTTPException(400,"Lägg till en mottagaradress på adminkontot först.")
    try: send_email(user["email"],"Testmejl från Market search","Mejlanslutningen fungerar.")
    except Exception as exc: raise HTTPException(502,f"Testmejlet kunde inte skickas: {str(exc)[:200]}")
    return {"ok":True,"message":"Testmejlet skickades till adminkontots adress."}


@app.get("/api/settings")
def read_settings(user=Depends(require_user)):
    with db() as c:
        row = c.execute("SELECT value FROM settings WHERE key='general'").fetchone()
        configured={r[0].removeprefix("secret:") for r in c.execute("SELECT key FROM settings WHERE key LIKE 'secret:%%' AND key!='secret:SMTP_PASSWORD'").fetchall()} if user["is_admin"] else set()
    general = GENERAL_DEFAULTS | (json.loads(row[0]) if row else {})
    conf=email_config()
    mail_ready=bool(conf.get("sender") or (conf.get("resend_api_key_configured") and conf.get("resend_sender_configured")))
    return {"general":general,"email":{"recipient":user["email"],"smtp_configured":mail_ready,"resend_configured":bool(conf.get("resend_api_key_configured"))},"user":user,"configured_keys":sorted(configured)}


@app.put("/api/settings/email")
def save_email_settings(payload:dict[str,Any],user=Depends(require_user)):
    recipient=str(payload.get("recipient","")).strip()
    if recipient and ("@" not in recipient or "." not in recipient.rsplit("@",1)[-1]):
        raise HTTPException(400,"Ange en giltig e-postadress.")
    with db() as c: c.execute("UPDATE app_users SET email=? WHERE id=?",(recipient,user["id"]))
    return {"email":{"recipient":recipient,"smtp_configured":bool(email_config().get("sender"))}}


@app.post("/api/settings/email/test")
def send_email_test(user=Depends(require_user)):
    if not user["email"]:
        raise HTTPException(400,"Lägg till din mottagaradress först.")
    try:
        send_email(user["email"],"Testmejl från Market search","Det här testmejlet visar att Market search kan skicka till den här adressen.")
    except Exception as exc:
        raise HTTPException(502,f"Testmejlet kunde inte skickas: {str(exc)[:250]}")
    return {"ok":True,"message":"Testmejlet skickades. Kontrollera inkorgen och skräpposten."}


@app.put("/api/settings/general")
def save_general(payload: dict[str, Any],user=Depends(require_admin)):
    theme = payload.get("theme", "dark")
    if theme not in {"dark", "light"}:
        raise HTTPException(400, "Ogiltigt tema")
    try:
        interval = max(300, min(86400, int(payload.get("default_interval_seconds", 300))))
    except (TypeError, ValueError):
        raise HTTPException(400, "Ogiltigt uppdateringsintervall")
    values = {"theme": theme, "default_interval_seconds": interval}
    with db() as c:
        c.execute("INSERT INTO settings(key,value) VALUES('general',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (json.dumps(values),))
    return {"general": values}


@app.put("/api/settings/keys")
def save_api_keys(payload: dict[str, Any],user=Depends(require_admin)):
    allowed = {"TRADERA_APP_ID", "TRADERA_APP_KEY", "SELLPY_ALGOLIA_APP_ID", "SELLPY_ALGOLIA_SEARCH_KEY", "GRAILED_ALGOLIA_APP_ID", "GRAILED_ALGOLIA_SEARCH_KEY", "VINTED_ACCESS_TOKEN_WEB", "VINTED_ANON_ID", "RESEND_API_KEY", "RESEND_FROM_EMAIL"} | {f"{prefix}_{suffix}" for prefix in PLATFORM_KEYS.values() for suffix in ("API_KEY","FEED_URL")}
    cipher = fernet()
    with db() as c:
        for name in allowed:
            if name not in payload:
                continue
            value = str(payload[name]).strip()
            if value:
                encrypted = cipher.encrypt(value.encode()).decode()
                c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (f"secret:{name}", encrypted))
    return {"ok":True}


@app.delete("/api/settings/keys/{name}")
def delete_api_key(name: str,user=Depends(require_admin)):
    allowed = {"TRADERA_APP_ID", "TRADERA_APP_KEY", "SELLPY_ALGOLIA_APP_ID", "SELLPY_ALGOLIA_SEARCH_KEY", "GRAILED_ALGOLIA_APP_ID", "GRAILED_ALGOLIA_SEARCH_KEY", "VINTED_ACCESS_TOKEN_WEB", "VINTED_ANON_ID", "RESEND_API_KEY", "RESEND_FROM_EMAIL"} | {f"{prefix}_{suffix}" for prefix in PLATFORM_KEYS.values() for suffix in ("API_KEY","FEED_URL")}
    if name not in allowed:
        raise HTTPException(404, "Nyckeln hittades inte")
    with db() as c:
        c.execute("DELETE FROM settings WHERE key=?", (f"secret:{name}",))
    return {"ok":True}
