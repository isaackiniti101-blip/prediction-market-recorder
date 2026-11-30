import unittest

from evidence_schema import Evidence, EvidenceProvenance, EvidenceValidationError


class EvidenceSchemaTests(unittest.TestCase):
    def fixture(self):
        return Evidence(
            url="https://learn.microsoft.com/example",
            title="Model capabilities",
            date="2026-07-19",
            extracted_claim="The deployment does not support tool calling.",
            quotation_or_snippet="Tool calling: No",
            confidence=0.98,
            provenance=EvidenceProvenance(
                adapter="azure-foundry-web-search",
                provider="bing-grounding",
                query="DeepSeek tool calling support",
                retrieved_at="2026-07-19T19:30:00Z",
                deployment="DeepSeek-R1",
                request_id="request-7",
                citation_start=10,
                citation_end=26,
            ),
        )

    def test_round_trip_is_json_ready(self):
        original = self.fixture()
        encoded = original.to_dict()
        self.assertEqual(encoded["date"], "2026-07-19")
        self.assertEqual(encoded["provenance"]["retrieved_at"], "2026-07-19T19:30:00Z")
        self.assertEqual(Evidence.from_dict(encoded), original)

    def test_rejects_invalid_confidence(self):
        value = self.fixture().to_dict()
        value["confidence"] = 1.01
        with self.assertRaises(EvidenceValidationError):
            Evidence.from_dict(value)

    def test_rejects_partial_or_invalid_offsets(self):
        with self.assertRaises(EvidenceValidationError):
            EvidenceProvenance(
                adapter="a", provider="p", query="q",
                retrieved_at="2026-07-19T00:00:00Z", citation_start=2,
            )

    def test_rejects_missing_required_field(self):
        value = self.fixture().to_dict()
        del value["extracted_claim"]
        with self.assertRaisesRegex(EvidenceValidationError, "extracted_claim"):
            Evidence.from_dict(value)


if __name__ == "__main__":
    unittest.main()
