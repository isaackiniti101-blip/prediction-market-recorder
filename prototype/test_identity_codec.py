import unittest

from identity_codec import (
    EncodingError,
    SourceArtifact,
    SourceReference,
    adapter_id,
    contract_version_id,
    event_node_id,
    record,
    text,
)


class IdentityCodecTests(unittest.TestCase):
    def fixtures(self):
        adapter = adapter_id("polymarket", "eip155:137", 1)
        artifacts = [
            SourceArtifact(2, b"rules-v1", "text/plain", "https://example/rules", 20),
            SourceArtifact(1, b"question", "text/plain", published_at=10),
        ]
        source = SourceReference(1, b"uma:question-id", "https://example/oracle")
        version = contract_version_id(
            adapter=adapter,
            platform_contract_id=b"condition-7",
            platform_market_id=b"market-2",
            source_artifacts=artifacts,
            resolution_source=source,
            observed_at=30,
        )
        return adapter, artifacts, source, version

    def test_stable_test_vectors(self):
        adapter, _, _, version = self.fixtures()
        self.assertEqual(adapter.hex(), "e2bd78ee49778d52e1ca345b10775cb7bacba3392857d8f32f1a3d620dc126cb")
        self.assertEqual(version.hex(), "286f8f2caa98d1af0366709a254ab41a977c435068d8abc2c4fded8c3f744f73")
        self.assertEqual(event_node_id(adapter, version, "YES").hex(), "787e202b4ea367b060e6e662b39d9247b678c248a249051d4de4e3a6c127cb20")
        self.assertEqual(event_node_id(adapter, version, "NO").hex(), "9d61ae1c1ce9484685bb0ecc24f0263ff18654da95fdfcb88b3e177d1d0f074b")

    def test_artifact_input_order_is_not_identity(self):
        adapter, artifacts, source, version = self.fixtures()
        reversed_version = contract_version_id(
            adapter=adapter,
            platform_contract_id=b"condition-7",
            platform_market_id=b"market-2",
            source_artifacts=list(reversed(artifacts)),
            resolution_source=source,
            observed_at=30,
        )
        self.assertEqual(version, reversed_version)

    def test_absent_and_empty_are_distinct(self):
        self.assertNotEqual(record([(1, None)]), record([(1, b"")]))

    def test_noncanonical_values_fail(self):
        with self.assertRaises(EncodingError):
            text("e\u0301")
        with self.assertRaises(EncodingError):
            record([(2, b"x"), (1, b"y")])
        with self.assertRaises(EncodingError):
            adapter_id("PolyMarket", "eip155:137", 1)


if __name__ == "__main__":
    unittest.main()
