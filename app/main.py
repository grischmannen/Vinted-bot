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
from html.parser import HTMLParser
from urllib.parse import parse_qs, quote, urlencode, urljoin, urlsplit, urlunsplit

import httpx
import psycopg
from cryptography.fernet import Fernet, InvalidToken
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse
from starlette.middleware.gzip import GZipMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

ROOT = Path(__file__).resolve().parent
DB_PATH = os.getenv("DATABASE_PATH", str(ROOT.parent / "market-search.db"))
DATABASE_URL = os.getenv("DATABASE_URL", "").replace("postgres://", "postgresql://", 1)
USE_POSTGRES = DATABASE_URL.startswith(("postgres://", "postgresql://"))
PLATFORMS = ["Vinted", "Plick"]
MARKET_TO_PLATFORM = {"vinted sverige":"Vinted", "plick":"Plick"}
PLATFORM_TO_MARKET = {"Vinted":"Vinted Sverige", "Plick":"Plick"}
VINTED_SESSION = None
VINTED_SESSION_LOCK = threading.Lock()
VINTED_FACET_CACHE: dict[tuple[str,str],tuple[float,list[dict[str,Any]]]] = {}
VINTED_CATALOG_CACHE: tuple[float,list[dict[str,Any]]] | None = None
VINTED_DISCOVERY_INTERVAL = 300
VINTED_DISCOVERY_LOCK = threading.Lock()
VINTED_DISCOVERY_BACKOFF_UNTIL = 0.0
VINTED_DISCOVERY_PAGE_LIMIT = 12
VINTED_QUERY_PAGE_LIMIT = 5
VINTED_REQUEST_LOCK = threading.Lock()
VINTED_LAST_REQUEST_AT = 0.0
VINTED_MIN_REQUEST_GAP = 1.5
PLICK_DISCOVERY_INTERVAL = 300
PLICK_DISCOVERY_LOCK = threading.Lock()
PLICK_DISCOVERY_BACKOFF_UNTIL = 0.0
PLICK_REQUEST_LOCK = threading.Lock()
PLICK_LAST_REQUEST_AT = 0.0
PLICK_MIN_REQUEST_GAP = 2.0
PLICK_PUBLIC_LISTINGS_URL = "https://plick.se/produkter"
PLICK_QUERY_PAGE_LIMIT = 3
PLICK_QUERY_TERM_LIMIT = 4
PLICK_CATEGORY_SLUGS = {
    "byxor":"Jeans & Byxor", "jackor":"Jackor", "vastar":"Västar", "trojor":"Tröjor & Koftor",
    "huvtrojor":"Hoodies", "toppar":"Toppar", "t-shirts":"T-shirts", "blusar":"Blusar",
    "skjortor":"Skjortor", "klanningar":"Klänningar", "kjolar":"Kjolar", "shorts":"Shorts",
    "skor":"Skor", "sneakers":"Sneakers", "boots":"Boots", "stovlar":"Stövlar", "kangor":"Kängor",
    "vaskor":"Väskor", "accessoarer":"Accessoarer", "underklader":"Underkläder", "badklader":"Badkläder",
}
PLICK_CATEGORY_IDS = {
    "Jeans & byxor": ("6",), "Tröjor & hoodies": ("17","7"), "Skjortor & blusar": ("9","10"),
    "T-shirts & toppar": ("14","15"), "Jackor & ytterkläder": ("4","209"), "Klänningar": ("5",),
    "Kjolar": ("13",), "Shorts": ("12",), "Skor": ("11",), "Väskor": ("3",),
    "Accessoarer": ("2",), "Underkläder": ("657",), "Badkläder": ("650",),
}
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
TEXT_FILTER_ALIASES = {
    "svart": ("black",), "vit": ("white",), "gra": ("gray", "grey"),
    "bla": ("blue",), "marinbla": ("navy", "navy blue"), "brun": ("brown",),
    "gron": ("green",), "rod": ("red",), "rosa": ("pink",), "lila": ("purple",),
    "gul": ("yellow",), "flerfargad": ("multicolor", "multicolour", "colorful", "colourful"),
    "bomull": ("cotton",), "ull": ("wool",), "lin": ("linen",),
    "skinn": ("leather",), "mocka": ("suede",), "silke": ("silk",),
    "viskos": ("viscose",), "akryl": ("acrylic",),
}


def filter_text_terms(value:Any)->set[str]:
    """Return normalized names and localized aliases for a filter value."""
    normalized=normalize_category(value)
    terms={normalized} if normalized else set()
    for canonical,aliases in TEXT_FILTER_ALIASES.items():
        group={normalize_category(canonical),*(normalize_category(alias) for alias in aliases)}
        if normalized in group:
            terms.update(group)
    return terms


def filter_term_present(term:Any,value:Any)->bool:
    """Match a whole word or phrase without accepting incidental substrings."""
    def words(text):
        decomposed=unicodedata.normalize("NFKD",str(text or "")).casefold()
        plain="".join(char for char in decomposed if not unicodedata.combining(char))
        return re.findall(r"[a-z0-9]+",plain)
    sought=words(term)
    available=words(value)
    if not sought or len(sought)>len(available):return False
    return any(available[index:index+len(sought)]==sought for index in range(len(available)-len(sought)+1))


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


def reset_existing_app_data_if_requested():
    """Apply one token-scoped destructive reset, then remember it in the DB."""
    token=os.getenv("RESET_APP_DATA_TOKEN", "").strip()
    if not token: return
    tables=("api_request_metrics","api_failure_logs","api_limits","connector_status",
            "email_outbox","items","searches","user_sessions","settings","app_users",
            "vinted_catalog_items","vinted_query_cache","vinted_discovery_state",
            "plick_catalog_items","plick_fetch_errors","plick_discovery_state")
    with db() as c:
        c.execute("CREATE TABLE IF NOT EXISTS app_system_guard(reset_token TEXT PRIMARY KEY,completed_at TEXT NOT NULL)")
        done=c.execute("SELECT 1 FROM app_system_guard WHERE reset_token=?",(token,)).fetchone()
        if done: return
        for table in tables:
            cascade=" CASCADE" if USE_POSTGRES else ""
            c.execute(f"DROP TABLE IF EXISTS {table}{cascade}")
        c.execute("INSERT INTO app_system_guard(reset_token,completed_at) VALUES(?,?) ON CONFLICT(reset_token) DO NOTHING",(token,now()))


def init_db():
    reset_existing_app_data_if_requested()
    if USE_POSTGRES:
        statements=[
            "CREATE TABLE IF NOT EXISTS app_users(id BIGSERIAL PRIMARY KEY,code_hash TEXT UNIQUE NOT NULL,display_name TEXT NOT NULL,email TEXT NOT NULL DEFAULT '',is_admin INTEGER NOT NULL DEFAULT 0,api_access INTEGER NOT NULL DEFAULT 1,email_digest_last_attempt_at TEXT NOT NULL DEFAULT '',is_active INTEGER NOT NULL DEFAULT 1,min_interval_seconds INTEGER NOT NULL DEFAULT 300,max_searches INTEGER NOT NULL DEFAULT 3,created_at TEXT NOT NULL,last_active_at TEXT NOT NULL DEFAULT '')",
            "CREATE TABLE IF NOT EXISTS user_sessions(token_hash TEXT PRIMARY KEY,user_id BIGINT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,expires_at TEXT NOT NULL,created_at TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS searches(id BIGSERIAL PRIMARY KEY,user_id BIGINT NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,name TEXT NOT NULL,filters TEXT NOT NULL,platforms TEXT NOT NULL,markets TEXT NOT NULL,sort TEXT NOT NULL DEFAULT 'newest',interval_seconds INTEGER NOT NULL DEFAULT 300,email_notifications_enabled INTEGER NOT NULL DEFAULT 1,last_poll DOUBLE PRECISION NOT NULL DEFAULT 0,created_at TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS items(id BIGSERIAL PRIMARY KEY,search_id BIGINT NOT NULL REFERENCES searches(id) ON DELETE CASCADE,platform TEXT NOT NULL,source_id TEXT NOT NULL,title TEXT NOT NULL,price DOUBLE PRECISION,currency TEXT NOT NULL DEFAULT 'SEK',image TEXT,url TEXT NOT NULL,brand TEXT,size TEXT,condition TEXT,color TEXT,material TEXT,status TEXT NOT NULL DEFAULT 'unknown',first_seen TEXT NOT NULL,last_seen TEXT NOT NULL,notified INTEGER NOT NULL DEFAULT 0,UNIQUE(search_id,platform,source_id))",
            "CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS email_outbox(id BIGSERIAL PRIMARY KEY,search_id BIGINT NOT NULL REFERENCES searches(id) ON DELETE CASCADE,item_id BIGINT NOT NULL UNIQUE,created_at TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT,sent_at TEXT)",
            "CREATE TABLE IF NOT EXISTS vinted_catalog_items(source_id TEXT PRIMARY KEY,payload TEXT NOT NULL,first_seen TEXT NOT NULL,last_seen TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS vinted_query_cache(query_key TEXT PRIMARY KEY,payload TEXT NOT NULL,fetched_at DOUBLE PRECISION NOT NULL)",
            "CREATE TABLE IF NOT EXISTS vinted_fetch_errors(id BIGSERIAL PRIMARY KEY,occurred_at TEXT NOT NULL,endpoint TEXT NOT NULL,query_text TEXT NOT NULL DEFAULT '',status_code INTEGER,error TEXT NOT NULL,retry_after INTEGER)",
            "CREATE TABLE IF NOT EXISTS vinted_discovery_state(key TEXT PRIMARY KEY,value TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS plick_catalog_items(source_id TEXT PRIMARY KEY,payload TEXT NOT NULL,first_seen TEXT NOT NULL,last_seen TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS plick_fetch_errors(id BIGSERIAL PRIMARY KEY,occurred_at TEXT NOT NULL,endpoint TEXT NOT NULL,query_text TEXT NOT NULL DEFAULT '',status_code INTEGER,error TEXT NOT NULL,retry_after INTEGER)",
            "CREATE TABLE IF NOT EXISTS plick_discovery_state(key TEXT PRIMARY KEY,value TEXT NOT NULL)",
            "CREATE INDEX IF NOT EXISTS idx_searches_due ON searches(last_poll,interval_seconds)",
            "CREATE INDEX IF NOT EXISTS idx_items_search_seen ON items(search_id,first_seen DESC,id DESC)",
            "CREATE INDEX IF NOT EXISTS idx_items_search_status_seen ON items(search_id,status,first_seen DESC,id DESC)",
            "CREATE INDEX IF NOT EXISTS idx_items_search_status_price ON items(search_id,status,price,id)",
        ]
        with db() as c:
            for statement in statements:c.execute(statement)
        with db() as c:
            for table in ("api_request_metrics","api_failure_logs","api_limits","connector_status"): c.execute(f"DROP TABLE IF EXISTS {table}")
            c.execute("DELETE FROM settings WHERE substr(key,1,7)='secret:' AND key NOT IN ('secret:RESEND_API_KEY','secret:RESEND_FROM_EMAIL','secret:PLICK_JSON_URL')")
        bootstrap_admin()
        return
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS app_users(id INTEGER PRIMARY KEY,code_hash TEXT UNIQUE NOT NULL,display_name TEXT NOT NULL,email TEXT NOT NULL DEFAULT '',is_admin INTEGER NOT NULL DEFAULT 0,api_access INTEGER NOT NULL DEFAULT 1,email_digest_last_attempt_at TEXT NOT NULL DEFAULT '',is_active INTEGER NOT NULL DEFAULT 1,min_interval_seconds INTEGER NOT NULL DEFAULT 300,max_searches INTEGER NOT NULL DEFAULT 3,created_at TEXT NOT NULL,last_active_at TEXT NOT NULL DEFAULT '');
        CREATE TABLE IF NOT EXISTS user_sessions(token_hash TEXT PRIMARY KEY,user_id INTEGER NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,expires_at TEXT NOT NULL,created_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS searches(id INTEGER PRIMARY KEY,user_id INTEGER NOT NULL REFERENCES app_users(id) ON DELETE CASCADE,name TEXT NOT NULL,filters TEXT NOT NULL,platforms TEXT NOT NULL,markets TEXT NOT NULL,sort TEXT NOT NULL DEFAULT 'newest',interval_seconds INTEGER NOT NULL DEFAULT 300,email_notifications_enabled INTEGER NOT NULL DEFAULT 1,last_poll REAL NOT NULL DEFAULT 0,created_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY,search_id INTEGER NOT NULL REFERENCES searches(id) ON DELETE CASCADE,platform TEXT NOT NULL,source_id TEXT NOT NULL,title TEXT NOT NULL,price REAL,currency TEXT NOT NULL DEFAULT 'SEK',image TEXT,url TEXT NOT NULL,brand TEXT,size TEXT,condition TEXT,color TEXT,material TEXT,status TEXT NOT NULL DEFAULT 'unknown',first_seen TEXT NOT NULL,last_seen TEXT NOT NULL,notified INTEGER NOT NULL DEFAULT 0,UNIQUE(search_id,platform,source_id));
        CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS email_outbox(id INTEGER PRIMARY KEY,search_id INTEGER NOT NULL REFERENCES searches(id) ON DELETE CASCADE,item_id INTEGER NOT NULL UNIQUE,created_at TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT,sent_at TEXT);
        CREATE TABLE IF NOT EXISTS vinted_catalog_items(source_id TEXT PRIMARY KEY,payload TEXT NOT NULL,first_seen TEXT NOT NULL,last_seen TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS vinted_query_cache(query_key TEXT PRIMARY KEY,payload TEXT NOT NULL,fetched_at REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS vinted_fetch_errors(id INTEGER PRIMARY KEY,occurred_at TEXT NOT NULL,endpoint TEXT NOT NULL,query_text TEXT NOT NULL DEFAULT '',status_code INTEGER,error TEXT NOT NULL,retry_after INTEGER);
        CREATE TABLE IF NOT EXISTS vinted_discovery_state(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS plick_catalog_items(source_id TEXT PRIMARY KEY,payload TEXT NOT NULL,first_seen TEXT NOT NULL,last_seen TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS plick_fetch_errors(id INTEGER PRIMARY KEY,occurred_at TEXT NOT NULL,endpoint TEXT NOT NULL,query_text TEXT NOT NULL DEFAULT '',status_code INTEGER,error TEXT NOT NULL,retry_after INTEGER);
        CREATE TABLE IF NOT EXISTS plick_discovery_state(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS idx_searches_due ON searches(last_poll,interval_seconds);
        CREATE INDEX IF NOT EXISTS idx_items_search_seen ON items(search_id,first_seen DESC,id DESC);
        CREATE INDEX IF NOT EXISTS idx_items_search_status_seen ON items(search_id,status,first_seen DESC,id DESC);
        CREATE INDEX IF NOT EXISTS idx_items_search_status_price ON items(search_id,status,price,id);
        """)
    with db() as c:
        for table in ("api_request_metrics","api_failure_logs","api_limits","connector_status"):
            c.execute(f"DROP TABLE IF EXISTS {table}")
        c.execute("DELETE FROM settings WHERE substr(key,1,7)='secret:' AND key NOT IN ('secret:RESEND_API_KEY','secret:RESEND_FROM_EMAIL','secret:PLICK_JSON_URL')")
    bootstrap_admin()




def bootstrap_admin():
    code=os.getenv("BOOTSTRAP_ADMIN_CODE", "").strip()
    with db() as c:
        row=c.execute("SELECT id FROM app_users WHERE is_admin=1 ORDER BY id LIMIT 1").fetchone()
        if not row and code:
            c.execute("INSERT INTO app_users(code_hash,display_name,is_admin,min_interval_seconds,max_searches,created_at) VALUES(?,?,1,300,100000,?) ON CONFLICT(code_hash) DO NOTHING",(code_digest(code),"Admin",now()))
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
            u.min_interval_seconds,u.max_searches,u.api_access FROM user_sessions s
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










def secret_or_env(name: str) -> str | None:
    return get_secret(name) or os.getenv(name)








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


def vinted_headers_and_cookies(client) -> tuple[dict[str,str],dict[str,str]]:
    def credentials():
        values={cookie.name:cookie.value for cookie in client.cookies.jar}
        return values.get("access_token_web"),values.get("anon_id")
    token,anon=credentials()
    if (not token or not anon) and not getattr(client,"_marketsearch_catalog_bootstrap_attempted",False):
        setattr(client,"_marketsearch_catalog_bootstrap_attempted",True)
        headers={"Accept":"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8","Referer":"https://www.vinted.se/"}
        response=client.head("https://www.vinted.se/",headers=headers)
        if not response.is_success or not all(credentials()):
            response=client.get("https://www.vinted.se/catalog",headers=headers)
            response.raise_for_status()
        token,anon=credentials()
    if not token or not anon:
        raise RuntimeError("Vinted gav ingen anonym katalogsession.")
    headers={"Accept":"application/json, text/plain, */*","Authorization":f"Bearer {token}","x-anon-id":anon,"Locale":"sv-SE","Origin":"https://www.vinted.se","Referer":"https://www.vinted.se/catalog","X-Requested-With":"XMLHttpRequest","Platform":"web"}
    return headers,{}




def vinted_api_get(path: str, params: dict[str,Any]) -> dict[str,Any]:
    global VINTED_LAST_REQUEST_AT
    # One shared request gate per server process. Cache hits do not pass through it.
    with VINTED_REQUEST_LOCK:
        wait=VINTED_MIN_REQUEST_GAP-(time.monotonic()-VINTED_LAST_REQUEST_AT)
        if wait>0: time.sleep(wait)
        VINTED_LAST_REQUEST_AT=time.monotonic()
    client=vinted_session()
    headers,cookies=vinted_headers_and_cookies(client)
    request_url=f"https://api.vinted.se{path}"
    query_text=str(params.get("search_text") or "")[:160]
    try:
        response=client.get(request_url,headers=headers,cookies=cookies,params=params)
        if response.status_code==401:
            client.cookies.clear()
            setattr(client,"_marketsearch_catalog_bootstrap_attempted",False)
            headers,cookies=vinted_headers_and_cookies(client)
            response=client.get(request_url,headers=headers,cookies=cookies,params=params)
        if response.status_code in (403,429):
            error=RuntimeError(f"Vinted tillfälligt nekade katalogåtkomst (HTTP {response.status_code}). Insamlingen väntar innan nästa försök.")
            try: error.retry_after=max(300,min(3600,int(response.headers.get("retry-after","300"))))
            except (TypeError,ValueError): error.retry_after=300
            log_vinted_fetch_error(path,query_text,response.status_code,str(error),error.retry_after)
            raise error
        response.raise_for_status()
        data=response.json()
        if not isinstance(data,dict): raise RuntimeError("Vinted katalogsvar hade ett oväntat format.")
        return data
    except RuntimeError as exc:
        if "retry_after" not in exc.__dict__:
            log_vinted_fetch_error(path,query_text,None,str(exc),None)
        raise
    except (httpx.HTTPError,ValueError) as exc:
        log_vinted_fetch_error(path,query_text,None,type(exc).__name__,None)
        raise RuntimeError(f"Vinted kataloghämtning misslyckades: {type(exc).__name__}.") from exc


def log_vinted_fetch_error(endpoint:str,query:str,status_code:int|None,error:str,retry_after:int|None):
    try:
        with db() as c:
            c.execute("INSERT INTO vinted_fetch_errors(occurred_at,endpoint,query_text,status_code,error,retry_after) VALUES(?,?,?,?,?,?)",
                      (now(),endpoint[:180],query[:160],status_code,str(error)[:500],retry_after))
            c.execute("DELETE FROM vinted_fetch_errors WHERE id NOT IN (SELECT id FROM vinted_fetch_errors ORDER BY id DESC LIMIT 500)")
    except Exception as exc:
        print("vinted error log:",type(exc).__name__)


def plick_json_url() -> str:
    """The approved Plick JSON feed. Supports {page} and {query} placeholders."""
    value=(secret_or_env("PLICK_JSON_URL") or "").strip()
    if not value:return ""
    parsed=urlsplit(value)
    if parsed.scheme!="https" or not parsed.netloc:
        raise RuntimeError("PLICK_JSON_URL måste vara en fullständig HTTPS-adress.")
    return value


def log_plick_fetch_error(endpoint:str,query:str,status_code:int|None,error:str,retry_after:int|None):
    try:
        with db() as c:
            c.execute("INSERT INTO plick_fetch_errors(occurred_at,endpoint,query_text,status_code,error,retry_after) VALUES(?,?,?,?,?,?)",
                      (now(),endpoint[:180],query[:160],status_code,str(error)[:500],retry_after))
            c.execute("DELETE FROM plick_fetch_errors WHERE id NOT IN (SELECT id FROM plick_fetch_errors ORDER BY id DESC LIMIT 500)")
    except Exception as exc:
        print("plick error log:",type(exc).__name__)


def plick_json_get(query:str="",page:int=1) -> Any:
    """Read Plick's approved JSON feed without credentials or user sessions."""
    global PLICK_LAST_REQUEST_AT
    template=plick_json_url()
    if not template:return None
    page=max(1,int(page)); query=str(query or "").strip()
    if "{page}" in template or "{query}" in template:
        endpoint=template.replace("{page}",quote(str(page),safe="")).replace("{query}",quote(query,safe=""))
    else:
        parsed=urlsplit(template)
        params=parse_qs(parsed.query,keep_blank_values=True)
        params.setdefault("page",[str(page)])
        endpoint=urlunsplit((parsed.scheme,parsed.netloc,parsed.path,urlencode(params,doseq=True),parsed.fragment))
    with PLICK_REQUEST_LOCK:
        wait=PLICK_MIN_REQUEST_GAP-(time.monotonic()-PLICK_LAST_REQUEST_AT)
        if wait>0:time.sleep(wait)
        PLICK_LAST_REQUEST_AT=time.monotonic()
    try:
        response=httpx.get(endpoint,headers={"Accept":"application/json","User-Agent":"Market-search/1.0 (approved Plick JSON integration)"},timeout=20)
        if response.status_code in (403,429):
            retry=max(300,min(3600,int(response.headers.get("retry-after","300"))))
            log_plick_fetch_error(endpoint,query,response.status_code,"Plick begränsade JSON-hämtningen.",retry)
            error=RuntimeError(f"Plick begränsade JSON-hämtningen (HTTP {response.status_code}).")
            error.retry_after=retry
            raise error
        response.raise_for_status()
        return response.json()
    except RuntimeError:raise
    except (httpx.HTTPError,ValueError) as exc:
        log_plick_fetch_error(endpoint,query,None,type(exc).__name__,None)
        raise RuntimeError(f"Plick JSON-hämtning misslyckades: {type(exc).__name__}.") from exc


class PlickListingHTMLParser(HTMLParser):
    """Extract public Plick listing cards from the server-rendered listing page."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.rows=[]; self.current=None; self.depth=0; self.field=""

    def handle_starttag(self, tag, attrs):
        values=dict(attrs)
        classes=set(values.get("class","").split())
        if self.current is None and tag=="div" and "listing-card-component" in classes:
            self.current={}; self.depth=1; return
        if self.current is None:return
        if tag=="div":
            self.depth+=1
            if "listing-card-component__title" in classes:self.field="brand"
            elif "listing-card-component__details" in classes:self.field="details"
            elif "listing-card-component__price" in classes:self.field="price"
        elif tag=="a":
            href=values.get("href","")
            if href.startswith("/") and not href.startswith("/profiler/") and "/likes" not in href:
                self.current["url"]=urljoin("https://plick.se",href)
        elif tag=="img" and "listing-card-component__card-image" in classes:
            self.current["image"]=values.get("src","")
            self.current["alt"]=values.get("alt","")

    def handle_data(self, data):
        if self.current is not None and self.field:
            self.current[self.field]=str(self.current.get(self.field, ""))+data

    def handle_endtag(self, tag):
        if self.current is None:return
        if tag=="div":
            self.depth-=1
            if self.depth<=0:
                self.rows.append(self.current); self.current=None; self.field=""
        elif tag in {"a","span","p"}:
            return


def plick_html_get(query:str="",page:int=1,category_ids:tuple[str,...]=()) -> str:
    """Fetch Plick's approved public listing page, with no account or API key."""
    global PLICK_LAST_REQUEST_AT
    page=max(1,int(page)); query=str(query or "").strip()
    params=[("page",str(page))]
    if query:params.append(("query",query))
    params.extend(("category_id[]",category_id) for category_id in category_ids)
    endpoint=PLICK_PUBLIC_LISTINGS_URL+"?"+urlencode(params)
    with PLICK_REQUEST_LOCK:
        wait=PLICK_MIN_REQUEST_GAP-(time.monotonic()-PLICK_LAST_REQUEST_AT)
        if wait>0:time.sleep(wait)
        PLICK_LAST_REQUEST_AT=time.monotonic()
    try:
        response=httpx.get(endpoint,headers={"Accept":"text/html,application/xhtml+xml","User-Agent":"Market-search/1.0 (approved Plick listing integration)"},timeout=20)
        if response.status_code in (403,429):
            retry=max(300,min(3600,int(response.headers.get("retry-after","300"))))
            log_plick_fetch_error(endpoint,query,response.status_code,"Plick begränsade annonshämtningen.",retry)
            error=RuntimeError(f"Plick begränsade annonshämtningen (HTTP {response.status_code}).")
            error.retry_after=retry
            raise error
        response.raise_for_status()
        return response.text
    except RuntimeError:raise
    except httpx.HTTPError as exc:
        log_plick_fetch_error(endpoint,query,None,type(exc).__name__,None)
        raise RuntimeError(f"Plick-annonsinhämtning misslyckades: {type(exc).__name__}.") from exc


def plick_html_rows(html:str) -> list[dict[str,Any]]:
    parser=PlickListingHTMLParser(); parser.feed(html); parser.close()
    rows=[]
    for row in parser.rows:
        url=str(row.get("url") or "")
        if not url or not row.get("alt"):continue
        slug=urlsplit(url).path.rstrip("/").split("/")[-1]
        category_slug=urlsplit(url).path.strip("/").split("/",1)[0]
        title,separator,description=str(row["alt"]).partition(" - ")
        details=[part.strip() for part in str(row.get("details") or "").split("·",1)]
        price_match=re.search(r"([0-9][0-9\s.,]*)\s*SEK",str(row.get("price") or ""),re.I)
        rows.append({"id":slug,"title":title.strip(),"description":description.strip() if separator else "",
            "url":url,"image":row.get("image"),"brand":str(row.get("brand") or "").strip(),
            "size":details[0] if details else "","condition":details[1] if len(details)>1 else "",
            "category":PLICK_CATEGORY_SLUGS.get(category_slug,""),"price":price_match.group(1).replace(" ","") if price_match else None})
    return rows


def plick_rows(data:Any) -> list[dict[str,Any]]:
    if isinstance(data,list):return [row for row in data if isinstance(row,dict)]
    if not isinstance(data,dict):return []
    for key in ("items","listings","products","results","data"):
        value=data.get(key)
        if isinstance(value,list):return [row for row in value if isinstance(row,dict)]
        if isinstance(value,dict):
            rows=plick_rows(value)
            if rows:return rows
    return []


def plick_value(value:Any) -> str:
    if isinstance(value,dict):return str(value.get("name") or value.get("title") or value.get("label") or value.get("value") or "")
    return str(value or "")


def normalize_plick_item(row:dict[str,Any]) -> dict[str,Any] | None:
    source_id=str(row.get("id") or row.get("uuid") or row.get("item_id") or row.get("listing_id") or "").strip()
    title=str(row.get("title") or row.get("name") or row.get("headline") or "").strip()
    if not source_id or not title:return None
    price_value=row.get("price") or row.get("amount") or row.get("price_amount")
    if isinstance(price_value,dict):price_value=price_value.get("amount") or price_value.get("value") or price_value.get("price")
    try:price=float(str(price_value).replace(",",".")) if price_value not in (None,"") else None
    except (TypeError,ValueError):price=None
    photo=row.get("photo") or row.get("image") or row.get("cover") or row.get("thumbnail")
    if isinstance(photo,list):photo=photo[0] if photo else None
    if isinstance(photo,dict):photo=photo.get("url") or photo.get("src") or photo.get("original")
    url=str(row.get("url") or row.get("web_url") or row.get("share_url") or "").strip()
    slug=str(row.get("slug") or "").strip()
    if not url and slug:url="https://plick.se/annons/"+slug
    if not url:url="https://plick.se/"
    category=plick_value(row.get("category") or row.get("category_name") or row.get("category_path"))
    color=plick_value(row.get("color") or row.get("color_name"))
    if color.isdigit():color=""
    material=plick_value(row.get("material") or row.get("material_name"))
    if material.isdigit():material=""
    return {"platform":"Plick","source_id":source_id,"title":title,
            "description":str(row.get("description") or row.get("text") or ""),"price":price,
            "currency":str(row.get("currency") or "SEK"),"image":str(photo or "") or None,"url":url,
            "brand":plick_value(row.get("brand") or row.get("brand_name")) or None,
            "size":plick_value(row.get("size") or row.get("size_name")) or None,
            "condition":plick_value(row.get("condition") or row.get("condition_name") or row.get("status")) or None,
            "category":category,"color":color,"material":material,
            "status":"sold" if str(row.get("status") or "").casefold() in {"sold","sold_out","inactive","removed"} else "unknown"}


def plick_discovery_page(page:int=1) -> list[dict[str,Any]]:
    if plick_json_url():
        data=plick_json_get("",page)
        raw_rows=plick_rows(data)
    else:
        raw_rows=plick_html_rows(plick_html_get("",page))
    return [item for row in raw_rows if (item:=normalize_plick_item(row))]


def plick_category_ids(filters:dict[str,Any]) -> tuple[str,...]:
    ids=[]
    for selected in filters.get("categories") or []:
        ids.extend(PLICK_CATEGORY_IDS.get(category_name(str(selected)),()))
    return tuple(dict.fromkeys(ids))


def plick_query_terms(filters:dict[str,Any]) -> list[str]:
    """Choose bounded, complementary Plick search terms.

    A Plick text query only accepts one expression.  Search selected brands
    separately from free-text keywords, otherwise a broad keyword such as
    ``jeans`` would hide the shopper's selected brands entirely.
    """
    terms=[]
    for values in (filters.get("brands") or [], filters.get("keywords") or []):
        if isinstance(values,str): values=[part.strip() for part in values.replace(";",",").split(",")]
        for value in values:
            query=" ".join(str(value).split())
            key=normalize_category(query)
            if not key: continue
            # "Nudie" covers "Nudie Jeans" and the same applies to apostrophe
            # variants such as "Levis" / "Levi's".
            if any(key in existing or existing in key for existing in (normalize_category(term) for term in terms)):
                continue
            terms.append(query)
            if len(terms)>=PLICK_QUERY_TERM_LIMIT:return terms
    return terms or [""]


def plick_query_results(filters:dict[str,Any]) -> list[dict[str,Any]]:
    queries=plick_query_terms(filters)
    results=[];seen=set()
    for query in queries:
        category_ids=plick_category_ids(filters)
        for page in range(1,PLICK_QUERY_PAGE_LIMIT+1):
            if plick_json_url():raw_rows=plick_rows(plick_json_get(query,page))
            else:raw_rows=plick_html_rows(plick_html_get(query,page,category_ids))
            if not raw_rows:break
            for row in raw_rows:
                item=normalize_plick_item(row)
                if item and item["source_id"] not in seen and matches(item,filters):
                    seen.add(item["source_id"]);results.append(item)
            if len(raw_rows)<24:break
    return results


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
        scoped=" > " in category
        exact=[o for o in catalog_options if o.get("leaf") and (
            normalize_category(o["label"])==normalize_category(category)
            or (scoped and o["label"].casefold().startswith(category.casefold()+" > "))
            or (not scoped and category_matches(category,o["label"]))) ]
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






















































def vinted_discovery_page(page:int)->list[dict[str,Any]]:
    from .vinted_discovery import parse_page
    data=vinted_api_get("/svc-catalogue/items",{"order":"newest_first","per_page":96,"currency":"SEK","page":max(1,int(page))})
    catalog_labels={}
    filter_labels={}
    try:
        catalog_labels={entry["id"]:entry["label"] for entry in vinted_catalogs()}
    except Exception:
        pass
    for code in ("color","material"):
        try:
            options=flatten_vinted_options(vinted_facet_options(code,""))
            filter_labels[code]={entry["id"]:entry["title"] for entry in options}
        except Exception:
            pass
    return parse_page(data,catalog_labels,filter_labels)


def vinted_query_page(query:str,page:int,brand_ids:list[str]|None=None,catalog_ids:list[str]|None=None,applied_filters:list[str]|None=None)->list[dict[str,Any]]:
    """Fetch one shared Vinted search page and keep it cached for five minutes.

    The query cache lets users with the same search term share Vinted requests;
    brand and other filters are applied locally to those results.
    """
    from .vinted_discovery import parse_page
    key=" ".join(str(query).casefold().split())
    brand_ids=sorted(set(brand_ids or []));catalog_ids=sorted(set(catalog_ids or []));applied_filters=applied_filters or []
    cache_key=f"{key}|{max(1,int(page))}|b:{','.join(brand_ids)}|c:{','.join(catalog_ids)}|f:{','.join(sorted(set(applied_filters)))}"
    with db() as c:
        cached=c.execute("SELECT payload,fetched_at FROM vinted_query_cache WHERE query_key=?",(cache_key,)).fetchone()
    if cached and time.time()-float(cached["fetched_at"])<VINTED_DISCOVERY_INTERVAL:
        try:return json.loads(cached["payload"])
        except (TypeError,ValueError):pass
    params={
        "search_text":str(query).strip(),"order":"relevance","per_page":96,
        "currency":"SEK","page":max(1,int(page)),
    }
    if brand_ids:params["attribute_ids[brand]"]=",".join(brand_ids)
    if catalog_ids:params["attribute_ids[catalog]"]=",".join(catalog_ids)
    data=vinted_api_get("/svc-catalogue/items",params)
    catalog_labels={}
    filter_labels={}
    try:catalog_labels={entry["id"]:entry["label"] for entry in vinted_catalogs()}
    except Exception:pass
    for code in ("color","material"):
        try:
            options=flatten_vinted_options(vinted_facet_options(code,""))
            filter_labels[code]={entry["id"]:entry["title"] for entry in options}
        except Exception:pass
    rows=parse_page(data,catalog_labels,filter_labels)
    for item in rows:
        item["_filters_applied"]=applied_filters
    stamp=time.time()
    with db() as c:
        c.execute("INSERT INTO vinted_query_cache(query_key,payload,fetched_at) VALUES(?,?,?) ON CONFLICT(query_key) DO UPDATE SET payload=excluded.payload,fetched_at=excluded.fetched_at",(cache_key,json.dumps(rows,ensure_ascii=False),stamp))
        c.execute("DELETE FROM vinted_query_cache WHERE fetched_at<?",(stamp-86400,))
        for item in rows:
            c.execute("INSERT INTO vinted_catalog_items(source_id,payload,first_seen,last_seen) VALUES(?,?,?,?) ON CONFLICT(source_id) DO UPDATE SET payload=excluded.payload,last_seen=excluded.last_seen",
                      (item["source_id"],json.dumps(item,ensure_ascii=False),now(),now()))
    return rows


def vinted_query_results(filters:dict[str,Any])->list[dict[str,Any]]:
    has_keywords=bool(filters.get("keywords"))
    raw=filters.get("keywords") or filters.get("brands") or []
    if isinstance(raw,str):raw=[part.strip() for part in raw.replace(";",",").split(",") if part.strip()]
    queries=[]
    for value in raw:
        query=" ".join(str(value).split())
        if query and query.casefold() not in {existing.casefold() for existing in queries}:
            queries.append(query)
        if len(queries)>=(3 if has_keywords else 4):break
    results=[]
    seen=set()
    def norm(value):return "".join(ch for ch in unicodedata.normalize("NFKD",str(value)).casefold() if ch.isalnum())
    brand_ids=[]
    for brand in filters.get("brands",[]) or []:
        try:
            options=vinted_facet_options("brand",str(brand),{"page":1,"per_page":96,"order":"relevance"},True)
            found=next((str(option["id"]) for option in options if norm(option.get("title"))==norm(brand)),None)
            if found:brand_ids.append(found)
        except Exception:continue
    catalog_ids=[]
    categories=[str(value) for value in (filters.get("categories") or [])]
    inferred_jeans=False
    requested_gender=any(normalize_category(value) in {"herr","men","male"} for value in (filters.get("genders") or []))
    if requested_gender and not categories:
        inferred_jeans=any(normalize_category(term) in {"jeans","denim"} for query in queries for term in query.split())
        if inferred_jeans:
            # Use Vinted's parent category. Sending every matching leaf can
            # create an oversized attribute_ids parameter and returns no rows.
            categories=["jeans"]
    if requested_gender and inferred_jeans:
        try:
            catalog_ids=[entry["id"] for entry in vinted_catalogs()
                if normalize_category(entry.get("label", "")) in {"herrkladerjeans","menclothingjeans"}]
            if not catalog_ids:
                catalog_ids=[entry["id"] for entry in vinted_catalogs()
                    if not entry.get("leaf") and entry.get("label","").casefold().startswith(("herr >","men >"))
                    and normalize_category(entry.get("title")) in {"jeans","denim"}]
        except Exception:catalog_ids=[]
    elif categories:
        try:
            catalog_ids=[entry["id"] for entry in vinted_catalogs() if entry.get("leaf")
                and any((normalize_category(entry.get("label", ""))==normalize_category(category)
                    or (" > " in category and entry.get("label","").casefold().startswith(category.casefold()+" > "))
                    or (" > " not in category and category_matches(category,entry.get("label", ""))
                        and (not requested_gender or entry.get("label","").casefold().startswith(("herr >","men >"))))
                    ) for category in categories)]
        except Exception:catalog_ids=[]
    applied_filters=[]
    if brand_ids:applied_filters.append("brands")
    if catalog_ids:
        if requested_gender:applied_filters.append("genders")
        if categories and not inferred_jeans:applied_filters.append("categories")
    for query in queries:
        for page in range(1,VINTED_QUERY_PAGE_LIMIT+1 if has_keywords else 2):
            rows=vinted_query_page(query,page,brand_ids,catalog_ids,applied_filters)
            if not rows:break
            for item in rows:
                if item["source_id"] not in seen:
                    seen.add(item["source_id"])
                    results.append(item)
            if len(rows)<96:break
    return results


def poll_vinted_discovery(force:bool=False)->int:
    """Fetch one shared query-free Vinted feed and fan new items out to searches.

    The discovery design follows Vintrack's page-one-first, overlap-bounded
    scan. The request cadence is deliberately conservative and does not retry
    access-control or rate-limit responses.
    """
    global VINTED_DISCOVERY_BACKOFF_UNTIL
    if not VINTED_DISCOVERY_LOCK.acquire(blocking=False): return 0
    try:
        current_epoch=time.time()
        if current_epoch<VINTED_DISCOVERY_BACKOFF_UNTIL: return 0
        with db() as c:
            state=c.execute("SELECT value FROM vinted_discovery_state WHERE key='initialized'").fetchone()
            initialized=bool(state and state[0]=="1")
            searches=[dict(row) for row in c.execute("SELECT s.* FROM searches s JOIN app_users u ON u.id=s.user_id WHERE u.is_active=1 ORDER BY s.id").fetchall()
                      if "Vinted" in json.loads(row["platforms"])]
            if not searches and not force:
                return 0
            last_attempt=c.execute("SELECT value FROM vinted_discovery_state WHERE key='last_attempt_epoch'").fetchone()
            if last_attempt and current_epoch-float(last_attempt[0])<VINTED_DISCOVERY_INTERVAL:
                return 0
            c.execute("INSERT INTO vinted_discovery_state(key,value) VALUES('last_attempt_epoch',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(str(current_epoch),))
            known={str(row[0]) for row in c.execute("SELECT source_id FROM vinted_catalog_items").fetchall()}
        total_new=0
        overlap=False
        # Use only the newest page even for the initial baseline; historical
        # pages should not appear as fresh inventory or trigger notifications.
        pages=1
        for page in range(1,VINTED_DISCOVERY_PAGE_LIMIT+1 if initialized else pages+1):
            rows=vinted_discovery_page(page)
            if not rows: break
            page_overlap=False
            for item in rows:
                source_id=item["source_id"]
                if source_id in known:
                    page_overlap=True
                    continue
                known.add(source_id)
                stamp=now()
                with db() as c:
                    c.execute("INSERT INTO vinted_catalog_items(source_id,payload,first_seen,last_seen) VALUES(?,?,?,?) ON CONFLICT(source_id) DO NOTHING",
                              (source_id,json.dumps(item,ensure_ascii=False),stamp,stamp))
                total_new+=1
                for search in searches:
                    filters=json.loads(search["filters"])
                    if matches(item,filters):
                        record_items(search["id"],[item],queue_email=initialized,expected_filters=filters,
                                     expected_platforms=json.loads(search["platforms"] or "[]"))
            if page_overlap:
                overlap=True
                break
            if len(rows)<96: break
        if not initialized:
            with db() as c: c.execute("INSERT INTO vinted_discovery_state(key,value) VALUES('initialized','1') ON CONFLICT(key) DO UPDATE SET value='1'")
        with db() as c:
            c.execute("DELETE FROM vinted_catalog_items WHERE first_seen<?",((datetime.now(timezone.utc)-timedelta(days=14)).isoformat(),))
            c.execute("INSERT INTO vinted_discovery_state(key,value) VALUES('last_success',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(now(),))
        VINTED_DISCOVERY_BACKOFF_UNTIL=0
        return total_new
    except Exception as exc:
        # Respect explicit server cooldowns; otherwise back off for one interval.
        retry=getattr(exc,"retry_after",None)
        VINTED_DISCOVERY_BACKOFF_UNTIL=time.time()+max(VINTED_DISCOVERY_INTERVAL,int(retry or 0))
        with db() as c:
            c.execute("INSERT INTO vinted_discovery_state(key,value) VALUES('last_error',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(str(exc)[:300],))
        raise
    finally:
        VINTED_DISCOVERY_LOCK.release()


def poll_plick_discovery(force:bool=False)->int:
    """Fetch Plick's configured JSON feed or newest public listing page."""
    global PLICK_DISCOVERY_BACKOFF_UNTIL
    if not PLICK_DISCOVERY_LOCK.acquire(blocking=False):return 0
    try:
        current_epoch=time.time()
        if current_epoch<PLICK_DISCOVERY_BACKOFF_UNTIL:return 0
        with db() as c:
            state=c.execute("SELECT value FROM plick_discovery_state WHERE key='initialized'").fetchone()
            initialized=bool(state and state[0]=="1")
            last_attempt=c.execute("SELECT value FROM plick_discovery_state WHERE key='last_attempt_epoch'").fetchone()
            if not force and last_attempt and current_epoch-float(last_attempt[0])<PLICK_DISCOVERY_INTERVAL:return 0
            c.execute("INSERT INTO plick_discovery_state(key,value) VALUES('last_attempt_epoch',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(str(current_epoch),))
            known={str(row[0]) for row in c.execute("SELECT source_id FROM plick_catalog_items").fetchall()}
            searches=[dict(row) for row in c.execute("SELECT s.* FROM searches s JOIN app_users u ON u.id=s.user_id WHERE u.is_active=1").fetchall()]
        rows=plick_discovery_page(1)
        total_new=0
        for item in rows:
            source_id=item["source_id"]
            if source_id in known:continue
            known.add(source_id);total_new+=1
            with db() as c:
                c.execute("INSERT INTO plick_catalog_items(source_id,payload,first_seen,last_seen) VALUES(?,?,?,?) ON CONFLICT(source_id) DO NOTHING",(source_id,json.dumps(item,ensure_ascii=False),now(),now()))
            for search in searches:
                if "Plick" not in json.loads(search["platforms"]):continue
                filters=json.loads(search["filters"] or "{}")
                if matches(item,filters):record_items(search["id"],[item],queue_email=initialized,expected_filters=filters,expected_platforms=json.loads(search["platforms"]))
        with db() as c:
            c.execute("INSERT INTO plick_discovery_state(key,value) VALUES('initialized','1') ON CONFLICT(key) DO UPDATE SET value='1'")
            c.execute("DELETE FROM plick_catalog_items WHERE first_seen<?",((datetime.now(timezone.utc)-timedelta(days=14)).isoformat(),))
            c.execute("INSERT INTO plick_discovery_state(key,value) VALUES('last_success',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(now(),))
        PLICK_DISCOVERY_BACKOFF_UNTIL=0
        return total_new
    except Exception as exc:
        retry=getattr(exc,"retry_after",None)
        PLICK_DISCOVERY_BACKOFF_UNTIL=time.time()+max(PLICK_DISCOVERY_INTERVAL,int(retry or 0))
        with db() as c:c.execute("INSERT INTO plick_discovery_state(key,value) VALUES('last_error',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",(str(exc)[:300],))
        raise
    finally:
        PLICK_DISCOVERY_LOCK.release()


def search_platform(platform: str, filters: dict[str, Any], sort: str = "newest") -> list[dict[str, Any]]:
    if platform not in {"Vinted","Plick"}: return []
    with db() as c:
        table="vinted_catalog_items" if platform=="Vinted" else "plick_catalog_items"
        rows=c.execute(f"SELECT payload FROM {table} ORDER BY first_seen DESC LIMIT 2000").fetchall()
    items=[]
    for row in rows:
        try: item=json.loads(row[0])
        except (TypeError,ValueError): continue
        if matches(item,filters): items.append(item)
    if sort=="cheapest": items.sort(key=lambda i:(i.get("price") is None,i.get("price") or 0))
    elif sort=="expensive": items.sort(key=lambda i:(i.get("price") is None,-(i.get("price") or 0)))
    return items


def seed_search_from_vinted_cache(search_id:int):
    with db() as c:
        search=c.execute("SELECT filters,platforms FROM searches WHERE id=?",(search_id,)).fetchone()
        rows=[]
        platforms=json.loads(search["platforms"] or "[]") if search else []
        if "Vinted" in platforms:
            rows.extend(c.execute("SELECT payload FROM vinted_catalog_items ORDER BY first_seen DESC LIMIT 2000").fetchall())
        if "Plick" in platforms:
            rows.extend(c.execute("SELECT payload FROM plick_catalog_items ORDER BY first_seen DESC LIMIT 2000").fetchall())
    if not search:return
    filters=json.loads(search["filters"])
    matches_found=[]
    for row in rows:
        try:item=json.loads(row[0])
        except (TypeError,ValueError):continue
        if matches(item,filters):matches_found.append(item)
    record_items(search_id,matches_found,queue_email=False,expected_filters=filters,expected_platforms=platforms)


def share_vinted_query_results(items:list[dict[str,Any]]):
    """Share direct-search hits with the catalogue and all saved watches."""
    if not items:return
    stamp=now()
    shared=[]
    with db() as c:
        searches=[dict(row) for row in c.execute("SELECT s.* FROM searches s JOIN app_users u ON u.id=s.user_id WHERE u.is_active=1").fetchall()]
        for item in items:
            clean={key:value for key,value in item.items() if key!="_filters_applied"}
            source_id=str(clean.get("source_id") or "")
            if not source_id:continue
            shared.append(clean)
            c.execute("INSERT INTO vinted_catalog_items(source_id,payload,first_seen,last_seen) VALUES(?,?,?,?) ON CONFLICT(source_id) DO UPDATE SET payload=excluded.payload,last_seen=excluded.last_seen",
                (source_id,json.dumps(clean,ensure_ascii=False),stamp,stamp))
    for search in searches:
        platforms=json.loads(search["platforms"] or "[]")
        if "Vinted" not in platforms:continue
        try:filters=json.loads(search["filters"] or "{}")
        except (TypeError,ValueError):continue
        matches_found=[item for item in shared if matches(item,filters)]
        if matches_found:
            record_items(search["id"],matches_found,queue_email=False,expected_filters=filters,expected_platforms=platforms)


def share_plick_query_results(items:list[dict[str,Any]]):
    if not items:return
    stamp=now()
    shared=[]
    with db() as c:
        searches=[dict(row) for row in c.execute("SELECT s.* FROM searches s JOIN app_users u ON u.id=s.user_id WHERE u.is_active=1").fetchall()]
        for item in items:
            source_id=str(item.get("source_id") or "")
            if not source_id:continue
            shared.append(item)
            c.execute("INSERT INTO plick_catalog_items(source_id,payload,first_seen,last_seen) VALUES(?,?,?,?) ON CONFLICT(source_id) DO UPDATE SET payload=excluded.payload,last_seen=excluded.last_seen",
                (source_id,json.dumps(item,ensure_ascii=False),stamp,stamp))
    for search in searches:
        platforms=json.loads(search["platforms"] or "[]")
        if "Plick" not in platforms:continue
        try:filters=json.loads(search["filters"] or "{}")
        except (TypeError,ValueError):continue
        matches_found=[item for item in shared if matches(item,filters)]
        if matches_found:
            record_items(search["id"],matches_found,queue_email=False,expected_filters=filters,expected_platforms=platforms)


def hydrate_watch_from_vinted(search_id:int) -> int:
    """Populate a new or edited watch from the same direct Vinted query as Search."""
    with db() as c:
        search=c.execute("SELECT filters,platforms FROM searches WHERE id=?",(search_id,)).fetchone()
    if not search:return 0
    try:
        filters=json.loads(search["filters"] or "{}")
        platforms=json.loads(search["platforms"] or "[]")
        total=0
        if "Vinted" in platforms:
            rows=vinted_query_results(filters)
            share_vinted_query_results(rows)
            total+=len(rows)
        if "Plick" in platforms:
            rows=plick_query_results(filters)
            share_plick_query_results(rows)
            total+=len(rows)
        return total
    except Exception as exc:
        # A temporary Vinted error must not prevent the watch from being saved.
        print("vinted watch hydration:",str(exc)[:300])
        return 0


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
            raw_size=str(item.get("size") or "")
            listed=brand_norm(raw_size)
            numeric_sizes=set(re.findall(r"(?<!\d)\d{1,2}(?!\d)",raw_size))
            matched=any(brand_norm(v) in listed
                or (brand_norm(v).startswith("eu") and listed==brand_norm(v)[2:])
                or (brand_norm(v).startswith("w") and brand_norm(v)[1:].isdigit() and brand_norm(v)[1:] in numeric_sizes)
                for v in vals)
        elif k=="conditions":
            item_condition=normalize_category(item.get("condition"))
            equivalents={"bra":{"bra","gottskick","braskick"},"gottskick":{"bra","gottskick","braskick"},"braskick":{"bra","gottskick","braskick"},"mycketbra":{"mycketbra","verygood","mycketbraskick"},"verygood":{"mycketbra","verygood","mycketbraskick"},"mycketbraskick":{"mycketbra","verygood","mycketbraskick"},"nymedprislapp":{"nymedprislapp","nyutanprislapp","nyutanlappar","newwithouttags","ny","nyttskick"},"nyutanprislapp":{"nymedprislapp","nyutanprislapp","nyutanlappar","newwithouttags","ny","nyttskick"},"nyutanlappar":{"nymedprislapp","nyutanprislapp","nyutanlappar","newwithouttags","ny","nyttskick"},"newwithouttags":{"nymedprislapp","nyutanprislapp","nyutanlappar","newwithouttags","ny","nyttskick"},"ny":{"nymedprislapp","nyutanprislapp","nyutanlappar","newwithouttags","ny","nyttskick"},"nyttskick":{"nymedprislapp","nyutanprislapp","nyutanlappar","newwithouttags","ny","nyttskick"}}
            matched=any(item_condition in equivalents.get(normalize_category(v),{normalize_category(v)}) for v in vals)
        elif k=="categories":
            item_categories=values(item.get("category"))
            def matches_official_path(selected,native):
                if " > " not in str(selected):return category_matches(selected,native)
                selected_path=str(selected).strip().casefold()
                native_path=str(native or "").strip().casefold()
                if " > " in native_path:
                    return native_path==selected_path or native_path.startswith(selected_path+" > ")
                selected_leaf=normalize_category(selected_path.split(">")[-1])
                native_leaf=normalize_category(native_path.split(">")[-1])
                # If Vinted returns a flattened category label, preserve an
                # explicit audience instead of treating "Dam jeans" as a
                # match for "Herr > Kläder > Jeans" just because the leaf
                # text happens to be the same.
                def audience(path):
                    first=normalize_category(str(path).split(">",1)[0])
                    if any(term in first for term in ("dam","kvinna","female","woman","women","girl","flick")):
                        return "female"
                    if first in {"herr","man","male","men","mens","menswear","boy","boys","pojke","pojkar"} or first.startswith(("herr","mens","male","boyswear","pojke")):
                        return "male"
                    return None
                selected_audience=audience(selected_path)
                native_audience=audience(native_path)
                if selected_audience and native_audience and selected_audience!=native_audience:
                    return False
                return native_leaf==selected_leaf or (selected_leaf and native_leaf.endswith(selected_leaf))
            matched=any((category_matches(selected,native) if item.get("platform")=="Plick" else matches_official_path(selected,native)) for selected in vals for native in item_categories)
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
        elif k in {"colors","materials"}:
            field="color" if k=="colors" else "material"
            native_values=values(item.get(field))
            matched=any(filter_term_present(term,native)
                for value in vals for term in filter_text_terms(value)
                for native in native_values if term)
        else:
            native_values=values(item.get({"keywords":"title","colors":"color","materials":"material","special_categories":"special_categories"}.get(k,k)))
            if k=="keywords":
                # Vintrack discovery semantics: comma-separated alternatives,
                # with every word in one alternative required in title/brand.
                haystack=norm(f"{item.get('title') or ''} {item.get('brand') or ''}")
                matched=any(all(term in haystack for term in norm(value).split()) for value in vals if norm(value).strip())
            else:
                matched=any(norm(value) in norm(native) for value in vals for native in native_values)
        if not matched and k in {"categories","colors","materials","genders","special_categories"}:
            # Vinted's broad catalogue response omits several filter attributes.
            # Use visible listing text as a safe local fallback instead of
            # silently making these selected filters match nothing.
            visible_text=" ".join(str(item.get(field) or "") for field in ("title","description","brand"))
            if k=="categories":
                # Plick may not expose the same audience/category tree as Vinted.
                # Its title and description are the best available category signal.
                matched=any(category_matches(selected,visible_text) for selected in vals
                    if item.get("platform")=="Plick" or " > " not in str(selected))
            elif k=="genders":
                def gender_family(value):
                    normalized=normalize_category(value)
                    if "unisex" in normalized: return "unisex"
                    if any(term in normalized for term in ("dam","kvinna","female","woman","women","womens","girl","flick")): return "female"
                    if normalized in {"herr","man","male","men","mens","menswear","boy","boys","pojke","pojkar"} or any(normalized.startswith(term) for term in ("herr","menswear","mens","male","boys","boyswear","pojkar","pojke")): return "male"
                    return None
                visible_families={gender_family(part) for part in re.split(r"[^\w]+",visible_text,flags=re.UNICODE)}
                visible_families.discard(None)
                matched=bool(visible_families & {gender_family(value) for value in vals})
            elif k in {"colors","materials"}:
                # Only infer from title/description when the source omitted
                # that attribute. A labeled conflicting color must remain out.
                if not native_values:
                    matched=any(filter_term_present(term,visible_text)
                        for value in vals for term in filter_text_terms(value) if term)
            else:
                terms=[term for value in vals for term in (str(value),*TEXT_FILTER_ALIASES.get(normalize_category(value),()))]
                matched=any(norm(term) in norm(visible_text) for term in terms)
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


async def refresh_search(search_id:int,suppress_email:bool=False):
    with db() as c: row=c.execute("SELECT * FROM searches WHERE id=?",(search_id,)).fetchone()
    if row:
        platforms=json.loads(row["platforms"] or "[]")
        if "Vinted" in platforms: await asyncio.to_thread(poll_vinted_discovery,True)
        if "Plick" in platforms: await asyncio.to_thread(poll_plick_discovery,True)
        with db() as c: c.execute("UPDATE searches SET last_poll=? WHERE id=?",(time.time(),search_id))
        if not suppress_email: await asyncio.to_thread(dispatch_due_email_digests)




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
    next_catalog_poll=0.0
    while True:
        try:
            stamp=datetime.now(timezone.utc).timestamp()
            if stamp>=next_catalog_poll:
                try:
                    await asyncio.to_thread(poll_vinted_discovery)
                    await asyncio.to_thread(poll_plick_discovery)
                    next_catalog_poll=stamp+VINTED_DISCOVERY_INTERVAL
                    with db() as c: c.execute("UPDATE searches SET last_poll=?",(stamp,))
                except Exception as exc:
                    print("vinted discovery:",str(exc)[:300])
                    next_catalog_poll=max(stamp+VINTED_DISCOVERY_INTERVAL,VINTED_DISCOVERY_BACKOFF_UNTIL)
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
    return templates.TemplateResponse(request,"index.html",{"current_user":user,"platforms":PLATFORMS})

@app.get("/api/searches")
def list_searches(user=Depends(require_user)):
    with db() as c:return [dict(r) for r in c.execute("SELECT * FROM searches WHERE user_id=? ORDER BY id",(user["id"],))]


def requested_platforms(payload:dict[str,Any]) -> tuple[list[str],list[str]]:
    markets=[str(m).strip() for m in payload.get("markets",[]) if str(m).strip()]
    platforms=list(dict.fromkeys(MARKET_TO_PLATFORM.get(m.casefold()) for m in markets if MARKET_TO_PLATFORM.get(m.casefold())))
    if not platforms:raise HTTPException(400,"Välj minst en marknad.")
    return platforms,[PLATFORM_TO_MARKET[platform] for platform in platforms]

@app.post("/api/instant-search")
async def instant_search(payload:dict[str,Any],user=Depends(require_user)):
    if not user.get("api_access",1): raise HTTPException(403,"API-sökning är avstängd för ditt konto.")
    filters=payload.get("filters") or {}; sort=payload.get("sort","newest")
    if sort not in {"newest","cheapest","expensive"}: raise HTTPException(400,"Ogiltig sortering")
    platforms,_=requested_platforms(payload)
    discovery_errors=[]
    query_items={"Vinted":[],"Plick":[]}
    if "Vinted" in platforms:
        try:
            await asyncio.to_thread(poll_vinted_discovery,True)
            query_items["Vinted"]=await asyncio.to_thread(vinted_query_results,filters)
            await asyncio.to_thread(share_vinted_query_results,query_items["Vinted"])
        except Exception as exc:discovery_errors.append({"platform":"Vinted","error":str(exc)[:240]})
    if "Plick" in platforms:
        try:
            await asyncio.to_thread(poll_plick_discovery,True)
            query_items["Plick"]=await asyncio.to_thread(plick_query_results,filters)
            await asyncio.to_thread(share_plick_query_results,query_items["Plick"])
        except Exception as exc:discovery_errors.append({"platform":"Plick","error":str(exc)[:240]})
    async def fetch(platform):
        try:
            rows=await asyncio.to_thread(search_platform,platform,filters,sort)
            if platform in query_items:
                by_id={item["source_id"]:item for item in rows}
                by_id.update({item["source_id"]:item for item in query_items[platform]})
                rows=list(by_id.values())
            return (platform,[item for item in rows if item.get("status")!="sold" and matches(item,filters)],None)
        except Exception as exc: return (platform,[],str(exc)[:240])
    results=await asyncio.gather(*(fetch(p) for p in platforms))
    items=[]; errors=[]
    for platform,rows,error in results:
        items.extend(rows)
        if error: errors.append({"platform":platform,"error":error})
    errors.extend(discovery_errors)
    def price(item):
        try: return float(item["price"]) if item.get("price") is not None else None
        except (TypeError,ValueError): return None
    if sort=="cheapest": items.sort(key=lambda i:(price(i) is None,price(i) or 0))
    elif sort=="expensive": items.sort(key=lambda i:(price(i) is None,-(price(i) or 0)))
    return {"items":items[:500],"errors":errors,"count":len(items)}

@app.delete("/api/searches/{sid}")
def delete_search(sid:int,user=Depends(require_user)):
    with db() as c:
        owner_search(sid,user["id"])
        c.execute("DELETE FROM email_outbox WHERE search_id=?",(sid,))
        c.execute("DELETE FROM items WHERE search_id=?",(sid,))
        c.execute("DELETE FROM searches WHERE id=?",(sid,))
    return {"ok":True}

@app.post("/api/searches")
async def create_search(payload:dict[str,Any],background_tasks:BackgroundTasks,user=Depends(require_user)):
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
        interval=max(300,user["min_interval_seconds"],min(86400,requested_interval))
    except (TypeError,ValueError): raise HTTPException(400,"Ogiltigt uppdateringsintervall")
    selected_platforms,markets=requested_platforms(payload)
    with db() as c:
        row=c.execute("INSERT INTO searches(user_id,name,filters,platforms,markets,sort,interval_seconds,email_notifications_enabled,created_at) VALUES(?,?,?,?,?,?,?,?,?) RETURNING id",(user["id"],name,json.dumps(payload.get("filters",{})),json.dumps(selected_platforms),json.dumps(markets),payload.get("sort","newest"),interval,int(bool(payload.get("email_notifications_enabled",True))),now())).fetchone()
    search_id=int(row["id"])
    background_tasks.add_task(seed_search_from_vinted_cache,search_id)
    background_tasks.add_task(hydrate_watch_from_vinted,search_id)
    return {"id":search_id,"queued":True,"seeded":0}


@app.put("/api/searches/{sid}")
async def edit_search(sid:int,payload:dict[str,Any],background_tasks:BackgroundTasks,user=Depends(require_user)):
    raw_name=payload.get("name","Ny bevakning")
    name=str(raw_name).strip()[:80]
    if not name: raise HTTPException(400,"Namn krävs")
    selected_platforms,markets=requested_platforms(payload)
    sort=payload.get("sort","newest")
    if sort not in {"newest","cheapest","expensive"}: raise HTTPException(400,"Ogiltig sortering")
    try: interval=max(300,user["min_interval_seconds"],min(86400,int(payload.get("interval_seconds",300))))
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
    if filters_changed:
        # Repopulate immediately from the shared catalogue after changing
        # filters; otherwise existing matches disappear until future listings arrive.
        background_tasks.add_task(seed_search_from_vinted_cache,sid)
        background_tasks.add_task(hydrate_watch_from_vinted,sid)
    else:
        pass
    return {"id":sid,"updated":True,"queued":True,"results_reset":filters_changed,"seeded":0}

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
    selected=[x.strip() for x in categories.split("||") if x.strip()]
    try:
        return vinted_filter_payload(query[:160],selected)
    except RuntimeError as exc:
        raise HTTPException(502,str(exc)) from exc

@app.get("/api/admin/users")
def admin_users(user=Depends(require_admin)):
    with db() as c:
        rows=c.execute("""SELECT u.id,u.display_name,u.email,u.is_admin,u.is_active,u.api_access,u.min_interval_seconds,u.max_searches,u.created_at,
            (SELECT COUNT(*) FROM searches s WHERE s.user_id=u.id) AS search_count
            FROM app_users u ORDER BY u.is_admin DESC,u.id""").fetchall()
    return [dict(row) for row in rows]


@app.get("/api/admin/vinted-errors")
def admin_vinted_errors(limit:int=100,user=Depends(require_admin)):
    limit=max(1,min(500,limit))
    with db() as c:
        rows=c.execute("SELECT id,occurred_at,endpoint,query_text,status_code,error,retry_after FROM vinted_fetch_errors ORDER BY id DESC LIMIT ?",(limit,)).fetchall()
    return [dict(row) for row in rows]


@app.post("/api/admin/users")
def create_user(payload:dict[str,Any],user=Depends(require_admin)):
    name=str(payload.get("display_name","")).strip()[:80]
    email=str(payload.get("email","")).strip()
    try:
        minimum=max(300,min(86400,int(payload.get("min_interval_seconds",300))))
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
            minimum=max(300,min(86400,int(payload.get("min_interval_seconds",target["min_interval_seconds"]))))
            maximum=max(0,min(10000,int(payload.get("max_searches",target["max_searches"]))))
        except (TypeError,ValueError): raise HTTPException(400,"Ogiltiga kontogränser.")
        active=int(bool(payload.get("is_active",target["is_active"])))
        if not name: raise HTTPException(400,"Kontonamn krävs.")
        if email and ("@" not in email or "." not in email.rsplit("@",1)[-1]): raise HTTPException(400,"Ogiltig e-postadress.")
        if target["is_admin"] and not active: raise HTTPException(400,"Admin-kontot kan inte stängas av här.")
        api_access=int(bool(payload.get("api_access",target["api_access"])))
        c.execute("UPDATE app_users SET display_name=?,email=?,min_interval_seconds=?,max_searches=?,is_active=?,api_access=? WHERE id=?",(name,email,minimum,maximum,active,api_access,user_id))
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
    allowed = {"RESEND_API_KEY", "RESEND_FROM_EMAIL", "PLICK_JSON_URL"}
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
    allowed = {"RESEND_API_KEY", "RESEND_FROM_EMAIL", "PLICK_JSON_URL"}
    if name not in allowed:
        raise HTTPException(404, "Nyckeln hittades inte")
    with db() as c:
        c.execute("DELETE FROM settings WHERE key=?", (f"secret:{name}",))
    return {"ok":True}
