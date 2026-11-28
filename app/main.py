import asyncio
import json
import os
import sqlite3
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from cryptography.fernet import Fernet, InvalidToken
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from fastapi import Request

ROOT = Path(__file__).resolve().parent
DB_PATH = os.getenv("DATABASE_PATH", str(ROOT.parent / "market-search.db"))
PLATFORMS = ["Vinted", "Plick", "Sellpy", "Depop", "Grailed", "Vestiaire Collective", "Tradera", "Ekvinta", "Unmarket", "Loopi", "Nucha", "Thrift+"]
DB_LOCK = asyncio.Lock()
GENERAL_DEFAULTS = {"theme": "dark", "default_interval_seconds": 60}


@contextmanager
def db():
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS searches(id INTEGER PRIMARY KEY, name TEXT NOT NULL, filters TEXT NOT NULL, platforms TEXT NOT NULL, markets TEXT NOT NULL, sort TEXT NOT NULL DEFAULT 'newest', interval_seconds INTEGER NOT NULL DEFAULT 60, last_poll REAL NOT NULL DEFAULT 0, created_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS items(id INTEGER PRIMARY KEY, search_id INTEGER NOT NULL, platform TEXT NOT NULL, source_id TEXT NOT NULL, title TEXT NOT NULL, price REAL, currency TEXT NOT NULL DEFAULT 'SEK', image TEXT, url TEXT NOT NULL, brand TEXT, size TEXT, condition TEXT, color TEXT, material TEXT, status TEXT NOT NULL DEFAULT 'unknown', first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, notified INTEGER NOT NULL DEFAULT 0, UNIQUE(platform,source_id));
        CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        """)
        c.execute("INSERT OR IGNORE INTO settings(key,value) VALUES('general',?)", (json.dumps(GENERAL_DEFAULTS),))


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


def tradera_search(filters: dict[str, Any]) -> list[dict[str, Any]]:
    app_id = get_secret("TRADERA_APP_ID") or os.getenv("TRADERA_APP_ID")
    app_key = get_secret("TRADERA_APP_KEY") or os.getenv("TRADERA_APP_KEY")
    if not app_id or not app_key: return []
    query = " ".join(filters.get("keywords", []))
    if not query: query = " ".join(filters.get("brands", [])) or "kläder"
    try:
        with httpx.Client(timeout=15) as client:
            res = client.get("https://api.tradera.com/v4/search", params={"query": query}, headers={"X-App-Id": app_id,"X-App-Key":app_key})
            res.raise_for_status()
            data = res.json()
    except (httpx.HTTPError, ValueError): return []
    rows = data if isinstance(data,list) else data.get("items",data.get("results",[]))
    out=[]
    for x in rows:
        title=str(x.get("title") or x.get("name") or "")
        price=x.get("price") or x.get("buyItNowPrice") or x.get("currentBid")
        out.append({"platform":"Tradera","source_id":str(x.get("itemId") or x.get("id") or x.get("url")),"title":title,"price":float(price) if price is not None else None,"currency":"SEK","image":x.get("thumbnail") or x.get("imageUrl") or x.get("image"),"url":x.get("url") or ("https://www.tradera.com/item/"+str(x.get("itemId"))),"brand":x.get("brand"),"size":x.get("size"),"condition":x.get("condition"),"color":x.get("color"),"material":x.get("material"),"status":"active" if x.get("isSold") is False else "unknown"})
    return out


def matches(item: dict[str,Any], f:dict[str,Any]) -> bool:
    def norm(v): return str(v or "").casefold()
    text=" ".join([norm(item.get(k)) for k in ("title","brand","size","condition","color","material")])
    for k in ("keywords","brands","sizes","categories","conditions","colors","materials"):
        vals=f.get(k,[])
        if not vals: continue
        # multi-values are OR. Each filter group combines with AND.
        if not any(norm(v) in text for v in vals):
            # For filters unavailable from a source, query fallback can match title text.
            modes=f.get("fallback",{}).get(k,{})
            if not modes.get(item.get("platform"),False): return False
            if not any(norm(v) in norm(item.get("title")) for v in vals): return False
    p=item.get("price")
    if p is not None and f.get("price_min") not in (None,"") and p<float(f["price_min"]): return False
    if p is not None and f.get("price_max") not in (None,"") and p>float(f["price_max"]): return False
    return True


def record_item(search_id:int,item:dict[str,Any]):
    with db() as c:
        previous=c.execute("SELECT status FROM items WHERE platform=? AND source_id=?",(item["platform"],item["source_id"])).fetchone()
        if previous and item["status"]=="active":
            c.execute("UPDATE items SET status='sold',last_seen=? WHERE platform=? AND source_id=?",(now(),item["platform"],item["source_id"]))
            return
        c.execute("""INSERT INTO items(search_id,platform,source_id,title,price,currency,image,url,brand,size,condition,color,material,status,first_seen,last_seen,notified)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1) ON CONFLICT(platform,source_id) DO UPDATE SET title=excluded.title,price=excluded.price,image=excluded.image,url=excluded.url,status=excluded.status,last_seen=excluded.last_seen""",
        (search_id,item["platform"],item["source_id"],item["title"],item.get("price"),item.get("currency","SEK"),item.get("image"),item["url"],item.get("brand"),item.get("size"),item.get("condition"),item.get("color"),item.get("material"),item.get("status","unknown"),now(),now()))


async def refresh_search(search_id:int):
    with db() as c:
        row=c.execute("SELECT * FROM searches WHERE id=?",(search_id,)).fetchone()
    if not row:return
    filters=json.loads(row["filters"])
    if "Tradera" in json.loads(row["platforms"]):
        results=await asyncio.to_thread(tradera_search,filters)
        for item in results:
            if matches(item,filters): record_item(search_id,item)


async def scheduler():
    while True:
        try:
            with db() as c: rows=[dict(r) for r in c.execute("SELECT id,interval_seconds,last_poll FROM searches")]
            stamp=datetime.now(timezone.utc).timestamp()
            for row in rows:
                if stamp-row["last_poll"] >= row["interval_seconds"]:
                    await refresh_search(row["id"])
                    with db() as c: c.execute("UPDATE searches SET last_poll=? WHERE id=?",(stamp,row["id"]))
        except Exception as e: print("scheduler:",e)
        await asyncio.sleep(max(15,int(os.getenv("POLL_INTERVAL_SECONDS","60"))))


@asynccontextmanager
async def lifespan(app):
    init_db()
    task=asyncio.create_task(scheduler())
    yield
    task.cancel()


app=FastAPI(title="Market search",lifespan=lifespan)
app.mount("/static",StaticFiles(directory=ROOT/"static"),name="static")
templates=Jinja2Templates(directory=ROOT/"templates")

@app.get("/",response_class=HTMLResponse)
def home(request:Request):
    with db() as c: searches=[dict(r) for r in c.execute("SELECT * FROM searches ORDER BY id")]
    for s in searches:
        s["filters"]=json.loads(s["filters"])
        with db() as c: item=c.execute("SELECT * FROM items WHERE search_id=? AND status!='sold' ORDER BY first_seen DESC LIMIT 1",(s["id"],)).fetchone()
        s["preview"]=dict(item) if item else None
    return templates.TemplateResponse(request,"index.html",{"searches":searches,"platforms":PLATFORMS,"tradera_ready":bool(os.getenv("TRADERA_APP_ID") and os.getenv("TRADERA_APP_KEY"))})

@app.get("/api/searches")
def list_searches():
    with db() as c:return [dict(r) for r in c.execute("SELECT * FROM searches ORDER BY id")]

@app.post("/api/searches")
async def create_search(payload:dict[str,Any]):
    name=payload.get("name","Ny bevakning").strip()[:80]
    if not name: raise HTTPException(400,"Namn krävs")
    with db() as c:
        row=c.execute("SELECT value FROM settings WHERE key='general'").fetchone()
    defaults=GENERAL_DEFAULTS | (json.loads(row[0]) if row else {})
    interval=max(15,min(86400,int(payload.get("interval_seconds",defaults["default_interval_seconds"]))))
    with db() as c:
        cur=c.execute("INSERT INTO searches(name,filters,platforms,markets,sort,interval_seconds,created_at) VALUES(?,?,?,?,?,?,?)",(name,json.dumps(payload.get("filters",{})),json.dumps(payload.get("platforms",["Vinted"])),json.dumps(payload.get("markets",["Vinted Sverige"])),payload.get("sort","newest"),interval,now()))
        sid=cur.lastrowid
    await refresh_search(sid)
    return {"id":sid}

@app.get("/api/searches/{sid}/items")
def search_items(sid:int, sort:str|None=None):
    with db() as c:
        s=c.execute("SELECT sort FROM searches WHERE id=?",(sid,)).fetchone()
        if not s: raise HTTPException(404,"Bevakningen hittades inte")
        order={"newest":"first_seen DESC","cheapest":"price ASC","expensive":"price DESC"}.get(sort or s["sort"],"first_seen DESC")
        return [dict(r) for r in c.execute(f"SELECT * FROM items WHERE search_id=? AND status!='sold' ORDER BY {order}",(sid,))]

@app.patch("/api/searches/{sid}/settings")
def update_search_settings(sid:int,payload:dict[str,Any]):
    interval=max(15,min(86400,int(payload.get("interval_seconds",60))))
    sort=payload.get("sort","newest")
    if sort not in {"newest","cheapest","expensive"}: raise HTTPException(400,"Ogiltig sortering")
    with db() as c:
        cur=c.execute("UPDATE searches SET interval_seconds=?,sort=? WHERE id=?",(interval,sort,sid))
        if not cur.rowcount: raise HTTPException(404,"Bevakningen hittades inte")
    return {"ok":True}

@app.post("/api/searches/{sid}/refresh")
async def refresh(sid:int):
    await refresh_search(sid); return {"ok":True}

@app.get("/api/status")
def status():
    configured=bool((get_secret("TRADERA_APP_ID") or os.getenv("TRADERA_APP_ID")) and (get_secret("TRADERA_APP_KEY") or os.getenv("TRADERA_APP_KEY")))
    return {"tradera_configured":configured,"platforms":{p:("ready" if configured else "requires developer credentials") if p=="Tradera" else "connector not implemented / requires an accessible API or feed" for p in PLATFORMS}}


@app.get("/api/settings")
def read_settings():
    with db() as c:
        row = c.execute("SELECT value FROM settings WHERE key='general'").fetchone()
        configured = {r[0] for r in c.execute("SELECT key FROM settings WHERE key LIKE 'secret:%'")}
    general = GENERAL_DEFAULTS | (json.loads(row[0]) if row else {})
    return {"general": general, "configured_keys": [key.removeprefix("secret:") for key in configured]}


@app.put("/api/settings/general")
def save_general(payload: dict[str, Any]):
    theme = payload.get("theme", "dark")
    if theme not in {"dark", "light"}:
        raise HTTPException(400, "Ogiltigt tema")
    try:
        interval = max(15, min(86400, int(payload.get("default_interval_seconds", 60))))
    except (TypeError, ValueError):
        raise HTTPException(400, "Ogiltigt uppdateringsintervall")
    values = {"theme": theme, "default_interval_seconds": interval}
    with db() as c:
        c.execute("INSERT INTO settings(key,value) VALUES('general',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (json.dumps(values),))
    return {"general": values}


@app.put("/api/settings/keys")
def save_api_keys(payload: dict[str, Any]):
    # Only explicitly supported integrations are stored for use. Other fields remain future connector slots.
    allowed = {"TRADERA_APP_ID", "TRADERA_APP_KEY", "VINTED_API_KEY", "PLICK_API_KEY", "SELLPY_API_KEY", "DEPOP_API_KEY", "GRAILED_API_KEY", "VESTIAIRE_API_KEY", "EKVINTA_API_KEY", "UNMARKET_API_KEY", "LOOPI_API_KEY", "NUCHA_API_KEY", "THRIFTPLUS_API_KEY"}
    cipher = fernet()
    with db() as c:
        for name in allowed:
            if name not in payload:
                continue
            value = str(payload[name]).strip()
            if value:
                encrypted = cipher.encrypt(value.encode()).decode()
                c.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (f"secret:{name}", encrypted))
    return read_settings()


@app.delete("/api/settings/keys/{name}")
def delete_api_key(name: str):
    allowed = {"TRADERA_APP_ID", "TRADERA_APP_KEY", "VINTED_API_KEY", "PLICK_API_KEY", "SELLPY_API_KEY", "DEPOP_API_KEY", "GRAILED_API_KEY", "VESTIAIRE_API_KEY", "EKVINTA_API_KEY", "UNMARKET_API_KEY", "LOOPI_API_KEY", "NUCHA_API_KEY", "THRIFTPLUS_API_KEY"}
    if name not in allowed:
        raise HTTPException(404, "Nyckeln hittades inte")
    with db() as c:
        c.execute("DELETE FROM settings WHERE key=?", (f"secret:{name}",))
    return read_settings()
