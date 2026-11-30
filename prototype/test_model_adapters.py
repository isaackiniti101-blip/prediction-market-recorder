import asyncio
import os
import unittest
from unittest.mock import patch

from model_adapters import (
    AzureFoundryAdapter,
    AzureFoundryConfig,
    AzureFoundryWebSearchAdapter,
    Citation,
    WebSearchCapabilityUnavailable,
    WebSearchResult,
    _extract_url_citations,
)


class TrackingClient:
    def __init__(self):
        self.active = 0
        self.peak = 0
        self.deployments = []

    async def create_response(self, *, deployment, prompt):
        self.deployments.append(deployment)
        self.active += 1
        self.peak = max(self.peak, self.active)
        await asyncio.sleep(0.005)
        self.active -= 1
        return f"answer:{prompt}"


class FailingClient:
    async def create_response(self, *, deployment, prompt):
        raise RuntimeError("inference failed")


class UnsupportedSearchClient:
    async def create_web_response(self, *, deployment, query, tool_type):
        raise WebSearchCapabilityUnavailable(
            deployment=deployment,
            endpoint="https://example/openai/v1/",
            detail="tool calling is not supported by this DeepSeek deployment",
            status_code=400,
            request_id="request-7",
        )


class CitationFallback:
    async def search(self, query):
        return WebSearchResult(
            text=f"fallback:{query}",
            citations=(Citation("https://example.com/source", "Source"),),
            provider="test-search",
        )


class AzureFoundryAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_worker_queue_and_semaphore_bound_concurrency(self):
        client = TrackingClient()
        config = AzureFoundryConfig(
            "https://rika.services.ai.azure.com/openai/v1/",
            "DeepSeek-V3.1-custom-deployment",
            max_concurrency=3,
        )
        adapter = AzureFoundryAdapter(config, client=client)

        answers = await adapter.map_prompts(f"prompt-{i}" for i in range(20))

        self.assertEqual(answers, [f"answer:prompt-{i}" for i in range(20)])
        self.assertEqual(client.peak, 3)
        self.assertEqual(
            set(client.deployments), {"DeepSeek-V3.1-custom-deployment"}
        )

    async def test_empty_batch(self):
        adapter = AzureFoundryAdapter(
            AzureFoundryConfig("https://rika.openai.azure.com/openai/v1/", "any", 2),
            client=TrackingClient(),
        )
        self.assertEqual(await adapter.map_prompts([]), [])

    async def test_worker_error_is_propagated_without_deadlock(self):
        adapter = AzureFoundryAdapter(
            AzureFoundryConfig("https://rika.openai.azure.com/openai/v1/", "any", 2),
            client=FailingClient(),
        )
        with self.assertRaisesRegex(RuntimeError, "inference failed"):
            await asyncio.wait_for(adapter.map_prompts(["one", "two"]), timeout=1)

    def test_configuration_uses_names_not_secrets(self):
        environment = {
            "AZURE_AI_ENDPOINT": "https://rika.services.ai.azure.com",
            "AZURE_AI_DEPLOYMENT": "my-deepseek-r1",
            "AZURE_AI_MAX_CONCURRENCY": "11",
            "AZURE_CLIENT_ID": "managed-identity-client-id",
        }
        with patch.dict(os.environ, environment, clear=True):
            config = AzureFoundryConfig.from_env()
        self.assertEqual(config.deployment, "my-deepseek-r1")
        self.assertEqual(config.max_concurrency, 11)
        self.assertEqual(
            config.endpoint, "https://rika.services.ai.azure.com/openai/v1/"
        )

    def test_rejects_bad_endpoint_and_concurrency(self):
        with patch.dict(
            os.environ,
            {
                "AZURE_AI_ENDPOINT": "http://insecure.example",
                "AZURE_AI_DEPLOYMENT": "model",
            },
            clear=True,
        ):
            with self.assertRaises(ValueError):
                AzureFoundryConfig.from_env()

    async def test_search_fallback_preserves_blocker_and_citations(self):
        adapter = AzureFoundryWebSearchAdapter(
            AzureFoundryConfig("https://example/openai/v1/", "DeepSeek-R1", 2),
            client=UnsupportedSearchClient(),
            fallback=CitationFallback(),
        )
        result = await adapter.search("current market")
        self.assertEqual(result.citations[0].url, "https://example.com/source")
        self.assertIn("tool calling is not supported", result.fallback_reason)
        self.assertIn("request_id=request-7", result.fallback_reason)

    async def test_search_without_fallback_raises_typed_blocker(self):
        adapter = AzureFoundryWebSearchAdapter(
            AzureFoundryConfig("https://example/openai/v1/", "DeepSeek-R1", 2),
            client=UnsupportedSearchClient(),
        )
        with self.assertRaises(WebSearchCapabilityUnavailable):
            await adapter.search("current market")

    def test_extracts_flat_and_nested_url_citations(self):
        response = {
            "output": [{
                "type": "message",
                "content": [{"annotations": [
                    {"type": "url_citation", "url": "https://a.example", "title": "A", "start_index": 1, "end_index": 2},
                    {"type": "url_citation", "url_citation": {"url": "https://b.example", "title": "B"}},
                ]}],
            }]
        }
        self.assertEqual(
            [citation.url for citation in _extract_url_citations(response)],
            ["https://a.example", "https://b.example"],
        )


if __name__ == "__main__":
    unittest.main()
