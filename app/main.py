import asyncio
import json
import os
import sqlite3
import time
import threading
import unicodedata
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
PLATFORM_KEYS = {"Vinted":"VINTED", "Plick":"PLICK", "Sellpy":"SELLPY", "Depop":"DEPOP", "Grailed":"GRAILED", "Vestiaire Collective":"VESTIAIRE", "Ekvinta":"EKVINTA", "Unmarket":"UNMARKET", "Loopi":"LOOPI", "Nucha":"NUCHA", "Thrift+":"THRIFTPLUS"}
DB_LOCK = asyncio.Lock()
FX_CACHE: dict[str,tuple[float,float]] = {}
VINTED_SESSION = None
VINTED_SESSION_LOCK = threading.Lock()
VINTED_FACET_CACHE: dict[tuple[str,str],tuple[float,list[dict[str,Any]]]] = {}
VINTED_CATALOG_CACHE: tuple[float,list[dict[str,Any]]] | None = None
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
        CREATE TABLE IF NOT EXISTS connector_status(platform TEXT PRIMARY KEY,state TEXT NOT NULL,message TEXT NOT NULL,checked_at TEXT NOT NULL);
        """)
        sql=c.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='items'").fetchone()[0]
        if "UNIQUE(platform,source_id)" in sql.replace(" ",""):
            c.executescript("""
            ALTER TABLE items RENAME TO items_old;
            CREATE TABLE items(id INTEGER PRIMARY KEY, search_id INTEGER NOT NULL, platform TEXT NOT NULL, source_id TEXT NOT NULL, title TEXT NOT NULL, price REAL, currency TEXT NOT NULL DEFAULT 'SEK', image TEXT, url TEXT NOT NULL, brand TEXT, size TEXT, condition TEXT, color TEXT, material TEXT, status TEXT NOT NULL DEFAULT 'unknown', first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, notified INTEGER NOT NULL DEFAULT 0, UNIQUE(search_id,platform,source_id));
            INSERT INTO items SELECT * FROM items_old;
            DROP TABLE items_old;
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


def tradera_search(filters: dict[str, Any], sort: str = "newest") -> list[dict[str, Any]]:
    app_id = get_secret("TRADERA_APP_ID") or os.getenv("TRADERA_APP_ID")
    app_key = get_secret("TRADERA_APP_KEY") or os.getenv("TRADERA_APP_KEY")
    if not app_id or not app_key: return []
    query = " ".join(filters.get("keywords", []) + filters.get("brands", [])) or "kläder"
    order_by={"newest":"StartDateDescending","cheapest":"PriceAscending","expensive":"PriceDescending"}.get(sort,"StartDateDescending")
    body={"searchWords":query,"mode":"Or","itemStatus":"Active","orderBy":order_by,"itemsPerPage":240,"pageNumber":1}
    if filters.get("price_min") not in (None,""): body["priceMinimum"]=int(float(filters["price_min"]))
    if filters.get("price_max") not in (None,""): body["priceMaximum"]=int(float(filters["price_max"]))
    conditions=[str(x).casefold() for x in filters.get("conditions",[])]
    if conditions and all(any(word in x for word in ("ny","new")) for x in conditions): body["itemCondition"]="OnlyNew"
    elif conditions and all(any(word in x for word in ("bra","begagn","second hand","gott")) for x in conditions): body["itemCondition"]="OnlySecondHand"
    try:
        with httpx.Client(timeout=15) as client:
            res = client.post("https://api.tradera.com/v4/search/advanced", json=body, headers={"X-App-Id": app_id,"X-App-Key":app_key})
            res.raise_for_status()
            data = res.json()
    except (httpx.HTTPError, ValueError) as exc: raise RuntimeError(f"Tradera API-fel: {exc}") from exc
    # v4 returns { items: SearchItem[], errors: [...] }; the item field names
    # are id, shortDescription, buyItNowPrice, maxBid, thumbnailLink,
    # endDate, isEnded and itemUrl.
    rows = data if isinstance(data,list) else data.get("items",data.get("results",[]))
    out=[]
    for x in rows:
        title=str(x.get("shortDescription") or x.get("title") or x.get("name") or "")
        price=x.get("buyItNowPrice") if x.get("buyItNowPrice") is not None else x.get("maxBid",x.get("price"))
        item_id=x.get("id") or x.get("itemId")
        url=x.get("itemUrl") or x.get("url") or (f"https://www.tradera.com/item/{item_id}" if item_id else "")
        if not item_id or not url or not title: continue
        image_links=x.get("imageLinks") or []
        image=x.get("thumbnailLink") or x.get("thumbnail") or x.get("imageUrl") or x.get("image")
        if not image and image_links: image=image_links[0].get("url") or image_links[0].get("imageUrl")
        # Tradera reports ended, not necessarily sold. Keep the requested
        # conservative state until the API confirms a completed sale.
        out.append({"platform":"Tradera","source_id":str(item_id),"title":title,"price":float(price) if price is not None else None,"currency":"SEK","image":image,"url":url,"brand":x.get("brand"),"size":x.get("size"),"condition":x.get("condition"),"color":x.get("color"),"material":x.get("material"),"status":"unknown"})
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


def vinted_session():
    global VINTED_SESSION
    if VINTED_SESSION is None:
        with VINTED_SESSION_LOCK:
            if VINTED_SESSION is None:
                try:
                    import logging
                    from vinted import Vinted
                    # The wrapper currently bootstraps Vinted's Swedish web session;
                    # its old search method is no longer used (it calls a retired URL).
                    VINTED_SESSION=Vinted(domain="se",language="sv-SE")
                    VINTED_SESSION.set_log_level(logging.WARNING)
                    logging.getLogger().setLevel(logging.WARNING)
                except Exception as exc:
                    raise RuntimeError(f"Vinted Sverige kunde inte starta en session: {exc}") from exc
    return VINTED_SESSION


def vinted_headers_and_cookies(client) -> tuple[dict[str,str],dict[str,str]]:
    cookies=client.cookies.get_dict()
    token=cookies.get("access_token_web")
    anon=cookies.get("anon_id")
    if not token or not anon:
        raise RuntimeError("Vinted Sverige-sessionen saknar nödvändiga publika sessionvärden.")
    headers={k:v for k,v in client.headers.items() if k.lower()!="host"}
    headers.update({"Accept":"application/json, text/plain, */*","Authorization":f"Bearer {token}","x-anon-id":anon,"Locale":"sv-SE","Origin":"https://www.vinted.se","Referer":"https://www.vinted.se/"})
    return headers,cookies


def vinted_api_get(path: str, params: dict[str,Any]) -> dict[str,Any]:
    client=vinted_session()
    headers,cookies=vinted_headers_and_cookies(client)
    try:
        response=httpx.get(f"https://api.vinted.se{path}",headers=headers,cookies=cookies,params=params,timeout=20)
        if response.status_code==401:
            client.update_cookies()
            headers,cookies=vinted_headers_and_cookies(client)
            response=httpx.get(f"https://api.vinted.se{path}",headers=headers,cookies=cookies,params=params,timeout=20)
        response.raise_for_status()
        data=response.json()
        if not isinstance(data,dict): raise RuntimeError("Vinted API returnerade ett oväntat svar.")
        return data
    except RuntimeError:
        raise
    except (httpx.HTTPError,ValueError) as exc:
        code=getattr(getattr(exc,"response",None),"status_code",None)
        raise RuntimeError(f"Vinted Sverige API-fel{f' ({code})' if code else ''}. Kontrollera anslutningen eller försök senare.") from exc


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
            flattened.append({"id":str(catalog["id"]),"title":str(catalog["title"]),"label":" > ".join(titles)})
            walk_catalogs(catalog.get("catalogs"),titles)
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
        exact=[o for o in catalog_options if norm(o["label"])==norm(category) or norm(o["title"])==norm(category)]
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
    for category in categories:
        exact=[option for option in catalog_options if option["title"].casefold()==category.casefold() or option["label"].casefold()==category.casefold()]
        choices=exact or [option for option in catalog_options if category.casefold() in option["title"].casefold()]
        if choices:
            params["attribute_ids[catalog]"]=",".join(dict.fromkeys(option["id"] for option in choices))
            applied.append("categories")
        else: query.append(category)
    context=dict(params)
    for group,code in (("brands","brand"),("sizes","size"),("conditions","status"),("colors","color"),("materials","material")):
        values=[str(x).strip() for x in filters.get(group,[]) if str(x).strip()]
        ids=vinted_filter_ids(code,values,context,searchable=code=="brand") if values else []
        if ids:
            params[f"attribute_ids[{code}]"]=",".join(ids)
            if len(ids)==len(values): applied.append(group)
            context[f"attribute_ids[{code}]"]=",".join(ids)
        if group=="brands" and len(ids)<len(values): query.extend(value for value in values if vinted_filter_ids(code,[value],context,searchable=True)==[])
    if query: params["search_text"]=" ".join(query)
    if filters.get("price_min") not in (None,""): params["price_from"]=filters["price_min"]
    if filters.get("price_max") not in (None,""): params["price_to"]=filters["price_max"]
    data=vinted_api_get("/svc-catalogue/items",params)
    rows=data.get("items",[])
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


def search_platform(platform: str, filters: dict[str, Any], sort: str = "newest") -> list[dict[str, Any]]:
    if platform == "Tradera": return tradera_search(filters,sort)
    if platform=="Vinted":
        if secret_or_env("VINTED_FEED_URL"): return json_feed_search(platform,filters)
        return vinted_search(filters,sort)
    if platform in PLATFORM_KEYS: return json_feed_search(platform, filters)
    return []


def matches(item: dict[str,Any], f:dict[str,Any]) -> bool:
    def norm(v): return str(v or "").casefold()
    text=" ".join([norm(item.get(k)) for k in ("title","brand","size","condition","color","material")])
    for k in ("keywords","brands","sizes","categories","conditions","colors","materials"):
        vals=f.get(k,[])
        if not vals: continue
        if k in item.get("_filters_applied",[]): continue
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
        if item.get("status")=="sold":
            if previous: c.execute("UPDATE items SET status='sold',last_seen=? WHERE platform=? AND source_id=?",(now(),item["platform"],item["source_id"]))
            return
        c.execute("""INSERT INTO items(search_id,platform,source_id,title,price,currency,image,url,brand,size,condition,color,material,status,first_seen,last_seen,notified)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1) ON CONFLICT(search_id,platform,source_id) DO UPDATE SET title=excluded.title,price=excluded.price,image=excluded.image,url=excluded.url,status=excluded.status,last_seen=excluded.last_seen""",
        (search_id,item["platform"],item["source_id"],item["title"],item.get("price"),item.get("currency","SEK"),item.get("image"),item["url"],item.get("brand"),item.get("size"),item.get("condition"),item.get("color"),item.get("material"),item.get("status","unknown"),now(),now()))


async def refresh_search(search_id:int):
    with db() as c:
        row=c.execute("SELECT * FROM searches WHERE id=?",(search_id,)).fetchone()
    if not row:return
    filters=json.loads(row["filters"])
    for platform in json.loads(row["platforms"]):
        try:
            results=await asyncio.to_thread(search_platform,platform,filters,row["sort"])
            for item in results:
                local_filters=filters
                if platform=="Tradera":
                    local_filters=dict(filters)
                    if filters.get("conditions"): local_filters["conditions"]=[]
                    if filters.get("price_min") not in (None,""): local_filters["price_min"]=""
                    if filters.get("price_max") not in (None,""): local_filters["price_max"]=""
                if matches(item,local_filters): record_item(search_id,item)
            with db() as c: c.execute("INSERT INTO connector_status VALUES(?,?,?,?) ON CONFLICT(platform) DO UPDATE SET state=excluded.state,message=excluded.message,checked_at=excluded.checked_at",(platform,"connected" if results else "no_results","Anslutningen svarade utan fel.",now()))
        except RuntimeError as exc:
            print("connector:",exc)
            with db() as c: c.execute("INSERT INTO connector_status VALUES(?,?,?,?) ON CONFLICT(platform) DO UPDATE SET state=excluded.state,message=excluded.message,checked_at=excluded.checked_at",(platform,"error",str(exc)[:500],now()))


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


@app.get("/api/vinted/filter-options")
def vinted_filter_options_api(query:str="",categories:str=""):
    try:
        selected=[x.strip() for x in categories.split("||") if x.strip()]
        return vinted_filter_payload(query[:160],selected)
    except RuntimeError as exc:
        raise HTTPException(502,str(exc)) from exc

@app.get("/api/status")
def status():
    configured=bool((get_secret("TRADERA_APP_ID") or os.getenv("TRADERA_APP_ID")) and (get_secret("TRADERA_APP_KEY") or os.getenv("TRADERA_APP_KEY")))
    states={}
    for p in PLATFORMS:
        if p=="Tradera": states[p]="configured" if configured else "requires developer credentials"
        elif p=="Vinted": states[p]="ready (Vinted Sverige)" if not secret_or_env("VINTED_FEED_URL") else "configured (custom feed)"
        elif p in PLATFORM_KEYS:
            prefix=PLATFORM_KEYS[p]
            states[p]="configured (custom feed)" if secret_or_env(f"{prefix}_FEED_URL") else "requires a JSON API/feed endpoint"
        else: states[p]="no connector available"
    with db() as c: errors={r["platform"]:r["message"] for r in c.execute("SELECT platform,message FROM connector_status WHERE state='error'")}
    return {"tradera_configured":configured,"platforms":states,"errors":errors}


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
    allowed = {"TRADERA_APP_ID", "TRADERA_APP_KEY"} | {f"{prefix}_{suffix}" for prefix in PLATFORM_KEYS.values() for suffix in ("API_KEY","FEED_URL")}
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
    allowed = {"TRADERA_APP_ID", "TRADERA_APP_KEY"} | {f"{prefix}_{suffix}" for prefix in PLATFORM_KEYS.values() for suffix in ("API_KEY","FEED_URL")}
    if name not in allowed:
        raise HTTPException(404, "Nyckeln hittades inte")
    with db() as c:
        c.execute("DELETE FROM settings WHERE key=?", (f"secret:{name}",))
    return read_settings()
