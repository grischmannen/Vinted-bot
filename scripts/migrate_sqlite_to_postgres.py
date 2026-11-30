"""One-time, read-only SQLite export into the PostgreSQL schema.

Run locally with DATABASE_PATH, DATABASE_URL, APP_ENCRYPTION_KEY and
BOOTSTRAP_ADMIN_CODE set. The target must be empty apart from its bootstrap admin.
"""
from __future__ import annotations

import os
import sqlite3
import sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
source=Path(os.getenv("DATABASE_PATH",str(ROOT/"market-search.db"))).resolve()
target_url=os.getenv("DATABASE_URL","").replace("postgres://","postgresql://",1)
if not target_url.startswith("postgresql://"):
    raise SystemExit("Set DATABASE_URL to the Render PostgreSQL external connection string for this one-time local import.")
if not source.exists(): raise SystemExit(f"SQLite file not found: {source}")
if not os.getenv("BOOTSTRAP_ADMIN_CODE"):
    raise SystemExit("Set BOOTSTRAP_ADMIN_CODE before importing so the PostgreSQL database has a first admin.")

key_file=source.parent/".app-encryption-key"
if not os.getenv("APP_ENCRYPTION_KEY") and key_file.exists():
    os.environ["APP_ENCRYPTION_KEY"]=key_file.read_text(encoding="ascii").strip()
if not os.getenv("APP_ENCRYPTION_KEY"):
    raise SystemExit("Set APP_ENCRYPTION_KEY to the key used by SQLite; encrypted API/SMTP settings cannot be moved without it.")

os.environ["DATABASE_PATH"]=str(source)
os.environ["DATABASE_URL"]=target_url
sys.path.insert(0,str(ROOT))
from app import main  # noqa: E402
import psycopg  # noqa: E402

main.init_db()
src=sqlite3.connect(source.as_uri()+"?mode=ro",uri=True)
src.row_factory=sqlite3.Row

def table_exists(table:str):
    return src.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone() is not None

def rows(table:str):
    return [dict(row) for row in src.execute(f'SELECT * FROM "{table}"')] if table_exists(table) else []

def source_columns(table:str):
    return {row["name"] for row in src.execute(f'PRAGMA table_info("{table}")')} if table_exists(table) else set()

counts={}
user_map={}
search_map={}
item_map={}
from psycopg.rows import dict_row
with psycopg.connect(target_url,row_factory=dict_row) as dst:
    existing=dst.execute("SELECT (SELECT COUNT(*) FROM searches) AS searches,(SELECT COUNT(*) FROM items) AS items,(SELECT COUNT(*) FROM app_users) AS users").fetchone()
    if existing["searches"] or existing["items"] or existing["users"]>1:
        raise SystemExit("Target already contains user or listing data; refusing to merge into a non-empty database.")
    target_admin=dst.execute("SELECT id FROM app_users WHERE is_admin=1 ORDER BY id LIMIT 1").fetchone()
    if not target_admin: raise SystemExit("The target has no bootstrap admin.")
    admin_id=target_admin["id"]

    for u in rows("app_users"):
        result=dst.execute("""INSERT INTO app_users(code_hash,display_name,email,is_admin,is_active,min_interval_seconds,max_searches,created_at)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(code_hash) DO UPDATE SET
            display_name=EXCLUDED.display_name,email=EXCLUDED.email,is_admin=EXCLUDED.is_admin,
            is_active=EXCLUDED.is_active,min_interval_seconds=EXCLUDED.min_interval_seconds,
            max_searches=EXCLUDED.max_searches RETURNING id""",
            (u["code_hash"],u["display_name"],u.get("email",""),u.get("is_admin",0),u.get("is_active",1),u.get("min_interval_seconds",300),u.get("max_searches",3),u["created_at"]))
        user_map[u["id"]]=result.fetchone()["id"]

    search_cols=source_columns("searches")
    for s in rows("searches"):
        old_owner=s.get("user_id") if "user_id" in search_cols else None
        owner=user_map.get(old_owner,admin_id)
        result=dst.execute("""INSERT INTO searches(user_id,name,filters,platforms,markets,sort,interval_seconds,email_notifications_enabled,last_poll,created_at)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
            (owner,s["name"],s["filters"],s["platforms"],s["markets"],s.get("sort","newest"),s.get("interval_seconds",300),s.get("email_notifications_enabled",1),s.get("last_poll",0),s["created_at"]))
        search_map[s["id"]]=result.fetchone()["id"]

    item_fields=("platform","source_id","title","price","currency","image","url","brand","size","condition","color","material","status","first_seen","last_seen","notified")
    for item in rows("items"):
        new_search=search_map.get(item["search_id"])
        if new_search is None: continue
        values=[item.get(key) for key in item_fields]
        result=dst.execute("""INSERT INTO items(search_id,platform,source_id,title,price,currency,image,url,brand,size,condition,color,material,status,first_seen,last_seen,notified)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",(new_search,*values))
        item_map[item["id"]]=result.fetchone()["id"]

    for entry in rows("email_outbox"):
        mapped_search=search_map.get(entry["search_id"])
        mapped_item=item_map.get(entry["item_id"])
        if mapped_search is None or mapped_item is None: continue
        dst.execute("INSERT INTO email_outbox(search_id,item_id,created_at,attempts,last_error,sent_at) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(item_id) DO NOTHING",
            (mapped_search,mapped_item,entry["created_at"],entry.get("attempts",0),entry.get("last_error"),entry.get("sent_at")))

    for setting in rows("settings"):
        dst.execute("INSERT INTO settings(key,value) VALUES(%s,%s) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value",(setting["key"],setting["value"]))
    for state in rows("connector_status"):
        dst.execute("INSERT INTO connector_status(platform,state,message,checked_at) VALUES(%s,%s,%s,%s) ON CONFLICT(platform) DO UPDATE SET state=EXCLUDED.state,message=EXCLUDED.message,checked_at=EXCLUDED.checked_at",
            (state["platform"],state["state"],state["message"],state["checked_at"]))
    for limit in rows("api_limits"):
        dst.execute("INSERT INTO api_limits(platform,requests_per_minute,requests_per_day,slow_threshold_ms) VALUES(%s,%s,%s,%s) ON CONFLICT(platform) DO UPDATE SET requests_per_minute=EXCLUDED.requests_per_minute,requests_per_day=EXCLUDED.requests_per_day,slow_threshold_ms=EXCLUDED.slow_threshold_ms",
            (limit["platform"],limit.get("requests_per_minute"),limit.get("requests_per_day"),limit.get("slow_threshold_ms",5000)))
    metric_cols=source_columns("api_request_metrics")
    for metric in rows("api_request_metrics"):
        values=(metric["platform"],metric["endpoint"],metric["duration_ms"],metric.get("status_code"),metric.get("error_type"),metric.get("limit_value"),metric.get("remaining_value"),metric.get("retry_after"),metric["checked_at"],metric.get("metric_kind","http") if "metric_kind" in metric_cols else "http")
        if "diagnostic" in metric_cols:
            dst.execute("""INSERT INTO api_request_metrics(platform,endpoint,duration_ms,status_code,error_type,limit_value,remaining_value,retry_after,checked_at,metric_kind,diagnostic)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",(*values,metric.get("diagnostic","")))
        else:
            dst.execute("""INSERT INTO api_request_metrics(platform,endpoint,duration_ms,status_code,error_type,limit_value,remaining_value,retry_after,checked_at,metric_kind)
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",values)

    counts={"users":len(user_map),"searches":len(search_map),"items":len(item_map),"settings":len(rows("settings"))}
src.close()
print("Import complete. User sessions were not copied; users must log in again.")
print(counts)
