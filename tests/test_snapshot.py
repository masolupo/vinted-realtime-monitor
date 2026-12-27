import json
import unittest
from unittest.mock import patch

from preindex_snapshot import parse_page
from capture import sample_id_for_block, should_snapshot
from vinted import proxy_label


HTML = """<!doctype html><html><head>
<title>Test Belt | Vinted</title>
<meta property="og:description" content="A belt"/>
<script type="application/ld+json">{
  "@type":"Product","name":"Belt","description":"Leather belt",
  "brand":{"@type":"Brand","name":"Acme"},
  "offers":{"@type":"Offer","price":12,"priceCurrency":"EUR","itemCondition":"NewCondition","availability":"InStock"},
  "category":"Accessories","color":"Black","image":"https://img.example/belt.webp"
}</script>
</head><body>
<div data-testid="item-attributes-size">Taille M</div>
<script>self.__next_f.push([1,"not-json-react-payload"])</script>
<script>self.__next_f.push([1,"{\\"itemId\\":1}"])</script>
</body></html>"""


class SnapshotParserTest(unittest.TestCase):
    def test_extracts_ld_product_and_preserves_scripts(self):
        parsed = parse_page(HTML, 1)
        normalized = parsed["normalized"]
        self.assertEqual(normalized["title"], "Belt")
        self.assertEqual(normalized["brand"], "Acme")
        self.assertEqual(normalized["price"], {"amount": 12, "currency": "EUR"})
        self.assertEqual(normalized["color"], "Black")
        self.assertIn("item-attributes-size", normalized["attribute_texts"])
        self.assertEqual(parsed["json_ld_count"], 1)
        self.assertEqual(parsed["next_f_count"], 2)
        kinds = [row["kind"] for row in parsed["payloads"]]
        self.assertIn("json_ld", kinds)
        self.assertEqual(kinds.count("next_f"), 2)

    def test_sample_every_block_is_inside_its_block(self):
        for stride in (1, 7, 100):
            seen = [sample_id_for_block(block, stride) for block in range(1, 50)]
            for block, item_id in enumerate(seen, 1):
                self.assertGreaterEqual(item_id, block * stride)
                self.assertLess(item_id, (block + 1) * stride)
            self.assertEqual(len(seen), len(set(seen)))

    def test_snapshot_policy_is_opt_in(self):
        with patch("capture.ENRICH_ALL", False), patch("capture.ENRICH_TITLE_REGEX", ""), \
                patch("capture.ENRICH_SAMPLE_MOD", 0):
            self.assertFalse(should_snapshot(123, "anything"))
        with patch("capture.ENRICH_ALL", False), \
                patch("capture.ENRICH_TITLE_REGEX", r"cop.?copine|robe"), \
                patch("capture.ENRICH_SAMPLE_MOD", 0):
            self.assertTrue(should_snapshot(123, "Robe Cop Copine vintage"))
            self.assertFalse(should_snapshot(123, "Nike sneakers"))

    def test_proxy_label_never_returns_credentials(self):
        value = proxy_label("http://user:secret-password@example-proxy.test:8080")
        self.assertEqual(value, "example-proxy.test:8080")
        self.assertNotIn("secret", value)


if __name__ == "__main__":
    unittest.main()
