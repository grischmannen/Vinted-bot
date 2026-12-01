import unittest
from urllib.parse import parse_qs, urlparse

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

    def test_vintrack_keyword_and_exclusion_matching(self):
        item = {"platform": "Vinted", "title": "Nike Air Max 90", "brand": "Nike", "description": "Used", "price": 50}
        self.assertTrue(matches(item, {"keywords": ["nike air max", "adidas samba"]}))
        self.assertFalse(matches(item, {"keywords": ["nike adidas"]}))
        self.assertFalse(matches(item, {"keywords": ["nike air"], "exclude_keywords": ["used"]}))

    def test_text_fallback_for_vinted_filters_missing_from_broad_feed(self):
        item = {"platform": "Vinted", "title": "Black vintage leather jeans", "description": "", "brand": "", "price": 50}
        for field, selected in (("categories", "Jeans"), ("colors", "Svart"), ("materials", "Skinn"), ("special_categories", "Vintage")):
            with self.subTest(field=field):
                self.assertTrue(matches(item, {field: [selected]}))


if __name__ == "__main__":
    unittest.main()
