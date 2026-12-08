import asyncio
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlparse
from unittest.mock import patch
from cryptography.fernet import Fernet
from fastapi import BackgroundTasks

from app import main
from app.main import matches
from app.vinted_discovery import build_discovery_url, parse_page


class VintedDiscoveryTests(unittest.TestCase):
    def test_discovery_url_is_query_free_and_newest_first(self):
        parsed = urlparse(build_discovery_url(3))
        params = parse_qs(parsed.query)
        self.assertEqual(parsed.netloc, "api.vinted.se")
        self.assertEqual(params["order"], ["newest_first"])
        self.assertEqual(params["page"], ["3"])
        self.assertNotIn("search_text", params)

    def test_page_normalizes_item_fields(self):
        rows = parse_page({"items": [{
            "id": 123,
            "title": "Nike Air Max",
            "price": {"amount": "25.50", "currency_code": "SEK"},
            "url": "/items/123-nike-air-max",
            "photo": {"url": "https://images.example/item.jpg"},
            "brand_title": "Nike",
            "size_title": "42",
            "status": "Very good",
            "catalog_id": 2050,
            "color1": 1,
            "material_ids": [8],
        }]}, {"2050": "Shoes"}, {"color": {"1": "Black"}, "material": {"8": "Leather"}})
        self.assertEqual(len(rows), 1)
        item = rows[0]
        self.assertEqual(item["source_id"], "123")
        self.assertEqual(item["price"], 25.5)
        self.assertEqual(item["url"], "https://www.vinted.se/items/123-nike-air-max")
        self.assertEqual(item["color"], "Black")
        self.assertEqual(item["material"], "Leather")
        self.assertEqual(item["category"], "Shoes")

    def test_vinted_page_normalizes_nested_color_object(self):
        rows=parse_page({"items":[{"id":912,"title":"Black jeans","color1":{"id":4,"title":"Black"}}]})
        self.assertEqual(rows[0]["color"],"Black")

    def test_category_filters_keep_official_audience_and_path(self):
        selected = "Herr > Kläder > Jeans"
        self.assertTrue(matches({"title": "Nudie jeans", "category": selected}, {"categories": [selected]}))
        self.assertFalse(matches({"title": "Byxor", "category": "Herr > Kläder > Byxor"}, {"categories": [selected]}))
        self.assertFalse(matches({"title": "Damjeans", "category": "Dam > Kläder > Jeans"}, {"categories": [selected]}))
        self.assertFalse(matches({"title": "Dam jeans", "category": "Dam jeans"}, {"categories": [selected]}))
        self.assertTrue(matches({"title": "Herr jeans", "category": "Herr jeans"}, {"categories": [selected]}))

    def test_official_catalog_path_overrides_short_catalog_title(self):
        rows = parse_page({"items": [{
            "id": 456, "title": "Jeans", "catalog_id": 2050,
            "catalog": {"id": 2050, "title": "Jeans"},
        }]}, {"2050": "Herr > Kläder > Jeans"})
        self.assertEqual(rows[0]["category"], "Herr > Kläder > Jeans")

    def test_vintrack_keyword_and_exclusion_matching(self):
        item = {"platform": "Vinted", "title": "Nike Air Max 90", "brand": "Nike", "description": "Used", "price": 50}
        self.assertTrue(matches(item, {"keywords": ["nike air max", "adidas samba"]}))
        self.assertFalse(matches(item, {"keywords": ["nike adidas"]}))
        self.assertFalse(matches(item, {"keywords": ["nike air"], "exclude_keywords": ["used"]}))

    def test_brand_variants_match_vinted_brand_and_title(self):
        nudie_item = {"platform": "Vinted", "title": "Nudie jeans Lean Dean", "brand": "Nudie Jeans", "price": 50}
        levis_item = {"platform": "Vinted", "title": "Levi's 501 vintage jeans", "brand": "Levi's", "price": 50}
        brands = ["Nudie", "Nudie jeans", "Levis", "Levi's"]
        self.assertTrue(matches(nudie_item, {"keywords": ["jeans"], "brands": brands}))
        self.assertTrue(matches(levis_item, {"keywords": ["jeans"], "brands": brands}))

    def test_vinted_numeric_jeans_size_matches_w_prefixed_filter(self):
        self.assertTrue(matches({"platform":"Vinted","size":"29"},{"sizes":["W29"]}))
        self.assertTrue(matches({"platform":"Vinted","size":"W 30 L 32"},{"sizes":["W30"]}))
        self.assertFalse(matches({"platform":"Vinted","size":"30"},{"sizes":["W29"]}))

    def test_swedish_colors_match_english_source_labels_on_both_platforms(self):
        for platform in ("Vinted","Plick"):
            with self.subTest(platform=platform):
                self.assertTrue(matches({"platform":platform,"color":"Black"},{"colors":["Svart"]}))
                self.assertFalse(matches({"platform":platform,"color":"Red","title":"Black jeans"},{"colors":["Svart"]}))
                self.assertTrue(matches({"platform":platform,"color":"Green"},{"colors":["Grön"]}))
                self.assertTrue(matches({"platform":platform,"color":"Red"},{"colors":["Röd"]}))

    def test_color_text_fallback_only_applies_when_source_omits_color(self):
        self.assertTrue(matches({"platform":"Plick","title":"Black jeans","color":""},{"colors":["Svart"]}))
        self.assertFalse(matches({"platform":"Plick","title":"Black jeans","color":"Red"},{"colors":["Svart"]}))
        self.assertFalse(matches({"platform":"Vinted","title":"Red jeans","color":""},{"colors":["Svart"]}))

    def test_color_and_material_match_whole_words_and_phrases(self):
        self.assertFalse(matches({"platform":"Vinted","color":"Infrared"},{"colors":["Röd"]}))
        self.assertTrue(matches({"platform":"Vinted","color":"Dark red"},{"colors":["Röd"]}))
        self.assertFalse(matches({"platform":"Vinted","material":"Silkweed"},{"materials":["Silke"]}))
        self.assertTrue(matches({"platform":"Vinted","material":"Organic silk"},{"materials":["Silke"]}))

    def test_plick_json_normalizes_and_maps_shared_filters(self):
        item = main.normalize_plick_item({
            "id": "plick-1", "name": "Levi's 501", "price": {"amount": "450"},
            "image": {"url": "https://p-cdn.plick.se/item.jpg"}, "url": "https://plick.se/item/1",
            "brand": {"name": "Levi's"}, "size": "W32", "condition": "Ny",
            "category": {"name": "Jeans & Byxor"},
        })
        self.assertEqual(item["platform"], "Plick")
        self.assertEqual(item["price"], 450)
        self.assertTrue(matches(item, {"keywords": ["501"], "brands": ["Levis"],
                                       "categories": ["Herr > Kläder > Jeans"],
                                       "conditions": ["Ny utan prislapp"]}))

    def test_numeric_plick_color_id_uses_visible_text_fallback(self):
        item=main.normalize_plick_item({"id":"plick-color-id","title":"Svart vintage jeans","color":7})
        self.assertEqual(item["color"],"")
        self.assertTrue(matches(item,{"colors":["Svart"]}))

    def test_plick_hierarchical_category_uses_listing_text_when_api_omits_category(self):
        item = {"platform": "Plick", "title": "Vintage jeans från Levi's", "category": ""}
        self.assertTrue(matches(item, {"categories": ["Herr > Kläder > Jeans"]}))

    def test_plick_query_parses_standard_json_list(self):
        data = {"listings": [{"id": "plick-2", "title": "Nudie jeans", "price": 300,
                              "url": "https://plick.se/item/2", "brand": "Nudie Jeans"}]}
        with patch.object(main, "plick_json_url", return_value="https://approved.example/items?page={page}&query={query}"), \
             patch.object(main, "plick_json_get", return_value=data):
            rows = main.plick_query_results({"keywords": ["jeans"], "brands": ["Nudie"]})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["source_id"], "plick-2")

    def test_public_plick_listing_html_is_normalized_without_json_configuration(self):
        html = '''<div class="listing-card-component"><div class="listing-card-component__media">
            <a href="/byxor/nudie-jeans-plick123"><img class="listing-card-component__card-image"
            alt="Nudie jeans - Mörkblå jeans" src="https://p-cdn.plick.se/nudie.jpg"></a></div>
            <div class="listing-card-component__footer"><div><div class="listing-card-component__title">Nudie</div>
            <div class="listing-card-component__details">W32 · Nytt skick</div></div>
            <div><div class="listing-card-component__price">450 SEK</div></div></div></div>'''
        rows = main.plick_html_rows(html)
        self.assertEqual(rows[0]["id"], "nudie-jeans-plick123")
        self.assertEqual(rows[0]["brand"], "Nudie")
        self.assertEqual(rows[0]["category"], "Jeans & Byxor")
        self.assertEqual(rows[0]["condition"], "Nytt skick")
        item = main.normalize_plick_item(rows[0])
        self.assertTrue(matches(item, {"keywords": ["nudie jeans"], "conditions": ["Ny med prislapp"]}))

    def test_plick_category_mapping_uses_its_public_filter_id(self):
        self.assertEqual(main.plick_category_ids({"categories": ["Herr > Kläder > Jeans"]}), ("6",))

    def test_plick_queries_include_selected_brands_and_keywords_without_duplicates(self):
        self.assertEqual(
            main.plick_query_terms({"brands": ["Nudie", "Nudie Jeans", "Levis", "Levi's"], "keywords": ["jeans"]}),
            ["Nudie", "Levis", "jeans"],
        )

    def test_plick_platform_can_be_selected_without_an_api_key(self):
        platforms, markets = main.requested_platforms({"markets": ["Plick", "Vinted Sverige"]})
        self.assertEqual(platforms, ["Plick", "Vinted"])
        self.assertEqual(markets, ["Plick", "Vinted Sverige"])

    def test_query_page_is_shared_for_five_minutes(self):
        old_path, old_postgres = main.DB_PATH, main.USE_POSTGRES
        old_env = {key: os.environ.get(key) for key in ("BOOTSTRAP_ADMIN_CODE", "APP_ENCRYPTION_KEY")}
        with tempfile.TemporaryDirectory() as temp_dir:
            main.DB_PATH = str(Path(temp_dir) / "cache.db")
            main.USE_POSTGRES = False
            os.environ["BOOTSTRAP_ADMIN_CODE"] = "test-admin"
            os.environ["APP_ENCRYPTION_KEY"] = Fernet.generate_key().decode()
            try:
                main.init_db()
                response={"items":[{"id":1,"title":"Nudie jeans","brand_title":"Nudie Jeans","price":{"amount":"30","currency_code":"SEK"}}]}
                with patch.object(main,"vinted_api_get",return_value=response) as api_get, \
                     patch.object(main,"vinted_catalogs",return_value=[]), \
                     patch.object(main,"vinted_facet_options",return_value=[]):
                    first=main.vinted_query_page(" Jeans ",1)
                    second=main.vinted_query_page("jeans",1)
                self.assertEqual(len(first),1)
                self.assertEqual(first,second)
                self.assertEqual(api_get.call_count,1)
                self.assertEqual(api_get.call_args.args[1]["search_text"],"Jeans")
            finally:
                main.DB_PATH, main.USE_POSTGRES = old_path, old_postgres
                for key,value in old_env.items():
                    if value is None:os.environ.pop(key,None)
                    else:os.environ[key]=value

    def test_instant_search_results_are_shared_with_saved_watches(self):
        old_path, old_postgres = main.DB_PATH, main.USE_POSTGRES
        old_env = {key: os.environ.get(key) for key in ("BOOTSTRAP_ADMIN_CODE", "APP_ENCRYPTION_KEY")}
        with tempfile.TemporaryDirectory() as temp_dir:
            main.DB_PATH = str(Path(temp_dir) / "shared.db")
            main.USE_POSTGRES = False
            os.environ["BOOTSTRAP_ADMIN_CODE"] = "test-admin"
            os.environ["APP_ENCRYPTION_KEY"] = Fernet.generate_key().decode()
            try:
                main.init_db()
                filters = {"keywords": ["jeans"], "brands": ["Nudie"]}
                item = {"platform": "Vinted", "source_id": "123", "title": "Nudie Jeans Lean Dean",
                        "brand": "Nudie Jeans", "price": 40, "currency": "SEK",
                        "url": "https://www.vinted.se/items/123", "_filters_applied": ["brands"]}
                with main.db() as connection:
                    user = connection.execute("SELECT id FROM app_users LIMIT 1").fetchone()
                    connection.execute("INSERT INTO searches(user_id,name,filters,platforms,markets,sort,interval_seconds,email_notifications_enabled,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                        (user["id"], "Jeans", json.dumps(filters), '["Vinted"]', '["Vinted Sverige"]', "newest", 300, 0, main.now()))
                main.share_vinted_query_results([item])
                with main.db() as connection:
                    saved = connection.execute("SELECT COUNT(*) FROM items WHERE source_id='123'").fetchone()[0]
                    cached = connection.execute("SELECT payload FROM vinted_catalog_items WHERE source_id='123'").fetchone()
                self.assertEqual(saved, 1)
                self.assertNotIn("_filters_applied", json.loads(cached[0]))
            finally:
                main.DB_PATH, main.USE_POSTGRES = old_path, old_postgres
                for key, value in old_env.items():
                    if value is None: os.environ.pop(key, None)
                    else: os.environ[key] = value

    def test_vinted_direct_search_reads_five_pages_per_keyword(self):
        page_calls=[]
        def fake_page(query,page,*args):
            page_calls.append((query,page))
            return [{"platform":"Vinted","source_id":f"{page}-{index}","title":"jeans"}
                    for index in range(96)]
        with patch.object(main,"vinted_query_page",side_effect=fake_page):
            rows=main.vinted_query_results({"keywords":["jeans"]})
        self.assertEqual(len(rows),480)
        self.assertEqual(page_calls,[("jeans",page) for page in range(1,6)])

    def test_create_watch_queues_catalog_hydration_in_background(self):
        old_path,old_postgres=main.DB_PATH,main.USE_POSTGRES
        old_env={key:os.environ.get(key) for key in ("BOOTSTRAP_ADMIN_CODE","APP_ENCRYPTION_KEY")}
        with tempfile.TemporaryDirectory() as temp_dir:
            main.DB_PATH=str(Path(temp_dir)/"background-create.db")
            main.USE_POSTGRES=False
            os.environ["BOOTSTRAP_ADMIN_CODE"]="test-admin"
            os.environ["APP_ENCRYPTION_KEY"]=Fernet.generate_key().decode()
            try:
                main.init_db()
                with main.db() as connection:
                    user=dict(connection.execute("SELECT * FROM app_users WHERE is_admin=1").fetchone())
                tasks=BackgroundTasks()
                response=asyncio.run(main.create_search({"name":"Jeans","markets":["Vinted Sverige"],"filters":{"keywords":["jeans"]}},tasks,user))
                self.assertTrue(response["queued"])
                self.assertEqual([task.func for task in tasks.tasks],[main.seed_search_from_vinted_cache,main.hydrate_watch_from_vinted])
            finally:
                main.DB_PATH,main.USE_POSTGRES=old_path,old_postgres
                for key,value in old_env.items():
                    if value is None:os.environ.pop(key,None)
                    else:os.environ[key]=value

    def test_cache_seed_keeps_vinted_rows_for_mixed_market_watch(self):
        old_path,old_postgres=main.DB_PATH,main.USE_POSTGRES
        old_env={key:os.environ.get(key) for key in ("BOOTSTRAP_ADMIN_CODE","APP_ENCRYPTION_KEY")}
        with tempfile.TemporaryDirectory() as temp_dir:
            main.DB_PATH=str(Path(temp_dir)/"mixed-watch.db")
            main.USE_POSTGRES=False
            os.environ["BOOTSTRAP_ADMIN_CODE"]="test-admin"
            os.environ["APP_ENCRYPTION_KEY"]=Fernet.generate_key().decode()
            try:
                main.init_db()
                item={"platform":"Vinted","source_id":"vinted-29","title":"Nudie jeans","brand":"Nudie","size":"29","price":250,"currency":"SEK","url":"https://www.vinted.se/items/vinted-29"}
                plick_item={"platform":"Plick","source_id":"plick-29","title":"Nudie jeans","brand":"Nudie","size":"W29","price":300,"currency":"SEK","url":"https://plick.se/item/plick-29"}
                with main.db() as connection:
                    user=connection.execute("SELECT id FROM app_users WHERE is_admin=1").fetchone()["id"]
                    connection.execute("INSERT INTO searches(user_id,name,filters,platforms,markets,sort,interval_seconds,email_notifications_enabled,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                        (user,"Nudie",json.dumps({"sizes":["W29"]}), '["Vinted","Plick"]','["Vinted Sverige","Plick"]',"newest",300,0,main.now()))
                    search_id=connection.execute("SELECT id FROM searches ORDER BY id DESC").fetchone()["id"]
                    connection.execute("INSERT INTO vinted_catalog_items(source_id,payload,first_seen,last_seen) VALUES(?,?,?,?)",
                        (item["source_id"],json.dumps(item),main.now(),main.now()))
                    connection.execute("INSERT INTO plick_catalog_items(source_id,payload,first_seen,last_seen) VALUES(?,?,?,?)",
                        (plick_item["source_id"],json.dumps(plick_item),main.now(),main.now()))
                main.seed_search_from_vinted_cache(search_id)
                sorted_result=main.search_items(search_id,sort="cheapest",user={"id":user})
                self.assertEqual([row["platform"] for row in sorted_result["items"]],["Vinted","Plick"])
            finally:
                main.DB_PATH,main.USE_POSTGRES=old_path,old_postgres
                for key,value in old_env.items():
                    if value is None:os.environ.pop(key,None)
                    else:os.environ[key]=value

    def test_vinted_discovery_emails_only_new_items_for_mixed_market_watch(self):
        old_path,old_postgres=main.DB_PATH,main.USE_POSTGRES
        old_backoff=main.VINTED_DISCOVERY_BACKOFF_UNTIL
        old_env={key:os.environ.get(key) for key in ("BOOTSTRAP_ADMIN_CODE","APP_ENCRYPTION_KEY")}
        with tempfile.TemporaryDirectory() as temp_dir:
            main.DB_PATH=str(Path(temp_dir)/"vinted-email.db")
            main.USE_POSTGRES=False
            main.VINTED_DISCOVERY_BACKOFF_UNTIL=0
            os.environ["BOOTSTRAP_ADMIN_CODE"]="test-admin"
            os.environ["APP_ENCRYPTION_KEY"]=Fernet.generate_key().decode()
            try:
                main.init_db()
                with main.db() as connection:
                    user=connection.execute("SELECT id FROM app_users WHERE is_admin=1").fetchone()["id"]
                    connection.execute("UPDATE app_users SET email='alerts@example.com' WHERE id=?",(user,))
                    connection.execute("INSERT INTO searches(user_id,name,filters,platforms,markets,sort,interval_seconds,email_notifications_enabled,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                        (user,"Jeans",json.dumps({"keywords":["jeans"]}), '["Vinted","Plick"]','["Vinted Sverige","Plick"]',"newest",300,1,main.now()))
                older={"platform":"Vinted","source_id":"old-vinted","title":"Vintage jeans","price":200,"url":"https://www.vinted.se/items/old-vinted"}
                newest={"platform":"Vinted","source_id":"new-vinted","title":"New jeans","price":250,"url":"https://www.vinted.se/items/new-vinted"}
                with patch.object(main,"vinted_discovery_page",return_value=[older]) as page:
                    self.assertEqual(main.poll_vinted_discovery(force=True),1)
                    page.assert_called_once_with(1)
                with main.db() as connection:
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM email_outbox").fetchone()[0],0)
                    connection.execute("UPDATE vinted_discovery_state SET value='0' WHERE key='last_attempt_epoch'")
                with patch.object(main,"vinted_discovery_page",return_value=[newest]):
                    self.assertEqual(main.poll_vinted_discovery(force=True),1)
                with patch.object(main,"send_email") as send:
                    main.dispatch_due_email_digests()
                    send.assert_called_once()
                    self.assertEqual(send.call_args.args[0],"alerts@example.com")
                    self.assertIn("New jeans",send.call_args.args[2])
                with main.db() as connection:
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM email_outbox WHERE sent_at IS NOT NULL").fetchone()[0],1)
                    connection.execute("UPDATE vinted_discovery_state SET value='0' WHERE key='last_attempt_epoch'")
                with patch.object(main,"vinted_discovery_page",return_value=[newest]):
                    self.assertEqual(main.poll_vinted_discovery(force=True),0)
                with patch.object(main,"send_email") as send:
                    main.dispatch_due_email_digests()
                    send.assert_not_called()
            finally:
                main.DB_PATH,main.USE_POSTGRES=old_path,old_postgres
                main.VINTED_DISCOVERY_BACKOFF_UNTIL=old_backoff
                for key,value in old_env.items():
                    if value is None:os.environ.pop(key,None)
                    else:os.environ[key]=value

    def test_plick_first_poll_baselines_latest_page_without_email(self):
        old_path,old_postgres=main.DB_PATH,main.USE_POSTGRES
        old_backoff=main.PLICK_DISCOVERY_BACKOFF_UNTIL
        old_env={key:os.environ.get(key) for key in ("BOOTSTRAP_ADMIN_CODE","APP_ENCRYPTION_KEY")}
        with tempfile.TemporaryDirectory() as temp_dir:
            main.DB_PATH=str(Path(temp_dir)/"plick-baseline.db")
            main.USE_POSTGRES=False
            main.PLICK_DISCOVERY_BACKOFF_UNTIL=0
            os.environ["BOOTSTRAP_ADMIN_CODE"]="test-admin"
            os.environ["APP_ENCRYPTION_KEY"]=Fernet.generate_key().decode()
            try:
                main.init_db()
                with main.db() as connection:
                    user=connection.execute("SELECT id FROM app_users WHERE is_admin=1").fetchone()["id"]
                    connection.execute("UPDATE app_users SET email='alerts@example.com' WHERE id=?",(user,))
                    connection.execute("INSERT INTO searches(user_id,name,filters,platforms,markets,sort,interval_seconds,email_notifications_enabled,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                        (user,"Jeans",json.dumps({"keywords":["jeans"]}), '["Vinted","Plick"]','["Vinted Sverige","Plick"]',"newest",300,1,main.now()))
                listing={"platform":"Plick","source_id":"old-plick","title":"Vintage jeans","price":200,"url":"https://plick.se/item/old-plick"}
                with patch.object(main,"plick_json_url",return_value=""),patch.object(main,"plick_discovery_page",return_value=[listing]):
                    self.assertEqual(main.poll_plick_discovery(force=True),1)
                with main.db() as connection:
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM plick_catalog_items").fetchone()[0],1)
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM items").fetchone()[0],1)
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM email_outbox").fetchone()[0],0)
                    self.assertEqual(connection.execute("SELECT value FROM plick_discovery_state WHERE key='initialized'").fetchone()[0],"1")
                    connection.execute("UPDATE plick_discovery_state SET value='0' WHERE key='last_attempt_epoch'")
                new_listing={"platform":"Plick","source_id":"new-plick","title":"New jeans","price":250,"url":"https://plick.se/item/new-plick"}
                with patch.object(main,"plick_json_url",return_value=""),patch.object(main,"plick_discovery_page",return_value=[new_listing]):
                    self.assertEqual(main.poll_plick_discovery(force=True),1)
                with patch.object(main,"send_email") as send:
                    main.dispatch_due_email_digests()
                    send.assert_called_once()
                    self.assertEqual(send.call_args.args[0],"alerts@example.com")
                    self.assertIn("New jeans",send.call_args.args[2])
            finally:
                main.DB_PATH,main.USE_POSTGRES=old_path,old_postgres
                main.PLICK_DISCOVERY_BACKOFF_UNTIL=old_backoff
                for key,value in old_env.items():
                    if value is None:os.environ.pop(key,None)
                    else:os.environ[key]=value

    def test_new_watch_is_hydrated_from_the_direct_vinted_query(self):
        old_path, old_postgres = main.DB_PATH, main.USE_POSTGRES
        old_env = {key: os.environ.get(key) for key in ("BOOTSTRAP_ADMIN_CODE", "APP_ENCRYPTION_KEY")}
        with tempfile.TemporaryDirectory() as temp_dir:
            main.DB_PATH = str(Path(temp_dir) / "hydrate.db")
            main.USE_POSTGRES = False
            os.environ["BOOTSTRAP_ADMIN_CODE"] = "test-admin"
            os.environ["APP_ENCRYPTION_KEY"] = Fernet.generate_key().decode()
            try:
                main.init_db()
                filters = {"keywords": ["jeans"], "brands": ["Nudie"]}
                item = {"platform": "Vinted", "source_id": "456", "title": "Nudie Jeans Lean Dean",
                        "brand": "Nudie Jeans", "price": 40, "currency": "SEK",
                        "url": "https://www.vinted.se/items/456", "_filters_applied": ["brands"]}
                with main.db() as connection:
                    user = connection.execute("SELECT id FROM app_users LIMIT 1").fetchone()
                    connection.execute("INSERT INTO searches(user_id,name,filters,platforms,markets,sort,interval_seconds,email_notifications_enabled,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                        (user["id"], "Jeans", json.dumps(filters), '["Vinted"]', '["Vinted Sverige"]', "newest", 300, 0, main.now()))
                    search_id = connection.execute("SELECT id FROM searches ORDER BY id DESC LIMIT 1").fetchone()["id"]
                with patch.object(main, "vinted_query_results", return_value=[item]) as query:
                    self.assertEqual(main.hydrate_watch_from_vinted(search_id), 1)
                self.assertEqual(query.call_args.args[0], filters)
                with main.db() as connection:
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM items WHERE search_id=?", (search_id,)).fetchone()[0], 1)
            finally:
                main.DB_PATH, main.USE_POSTGRES = old_path, old_postgres
                for key, value in old_env.items():
                    if value is None: os.environ.pop(key, None)
                    else: os.environ[key] = value

    def test_text_fallback_for_vinted_filters_missing_from_broad_feed(self):
        item = {"platform": "Vinted", "title": "Black vintage leather jeans", "description": "", "brand": "", "price": 50}
        for field, selected in (("categories", "Jeans"), ("colors", "Svart"), ("materials", "Skinn"), ("special_categories", "Vintage")):
            with self.subTest(field=field):
                self.assertTrue(matches(item, {field: [selected]}))

    def test_requested_reset_runs_once_and_preserves_a_fresh_database(self):
        old_path, old_postgres = main.DB_PATH, main.USE_POSTGRES
        old_env = {key: os.environ.get(key) for key in ("RESET_APP_DATA_TOKEN", "BOOTSTRAP_ADMIN_CODE", "APP_ENCRYPTION_KEY")}
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "legacy.db"
            connection = sqlite3.connect(db_path)
            try:
                connection.executescript("""
                    CREATE TABLE app_users(id INTEGER PRIMARY KEY, code_hash TEXT);
                    INSERT INTO app_users VALUES(1, 'old-user');
                    CREATE TABLE searches(id INTEGER PRIMARY KEY);
                    INSERT INTO searches VALUES(1);
                    CREATE TABLE api_request_metrics(id INTEGER PRIMARY KEY);
                """)
            finally:
                connection.close()
            main.DB_PATH = str(db_path)
            main.USE_POSTGRES = False
            os.environ["RESET_APP_DATA_TOKEN"] = "test-reset-token"
            os.environ["BOOTSTRAP_ADMIN_CODE"] = "fresh-admin-code"
            os.environ["APP_ENCRYPTION_KEY"] = Fernet.generate_key().decode()
            try:
                main.init_db()
                with main.db() as connection:
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM app_users").fetchone()[0], 1)
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM searches").fetchone()[0], 0)
                    connection.execute("INSERT INTO vinted_catalog_items(source_id,payload,first_seen,last_seen) VALUES('keep','{}','now','now')")
                main.init_db()
                with main.db() as connection:
                    self.assertEqual(connection.execute("SELECT COUNT(*) FROM vinted_catalog_items WHERE source_id='keep'").fetchone()[0], 1)
                    old_tables=connection.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='api_request_metrics'").fetchall()
                    self.assertEqual(old_tables, [])
            finally:
                main.DB_PATH, main.USE_POSTGRES = old_path, old_postgres
                for key, value in old_env.items():
                    if value is None: os.environ.pop(key, None)
                    else: os.environ[key] = value


if __name__ == "__main__":
    unittest.main()
