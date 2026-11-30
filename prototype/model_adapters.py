"""Model adapters and bounded-concurrency execution for validation prototypes."""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from typing import Any, Iterable, Protocol
from urllib.parse import urlsplit, urlunsplit


class AsyncTextClient(Protocol):
    async def create_response(self, *, deployment: str, prompt: str) -> str: ...


@dataclass(frozen=True)
class Citation:
    url: str
    title: str | None = None
    start_index: int | None = None
    end_index: int | None = None


@dataclass(frozen=True)
class WebSearchResult:
    text: str
    citations: tuple[Citation, ...]
    provider: str
    fallback_reason: str | None = None


class WebSearchAdapter(Protocol):
    async def search(self, query: str) -> WebSearchResult: ...


class WebSearchCapabilityUnavailable(RuntimeError):
    """The endpoint accepted inference but cannot provide native web search."""

    def __init__(self, *, deployment: str, endpoint: str, detail: str,
                 status_code: int | None = None, request_id: str | None = None) -> None:
        self.deployment = deployment
        self.endpoint = endpoint
        self.detail = detail
        self.status_code = status_code
        self.request_id = request_id
        parts = [f"Azure Foundry deployment {deployment!r} cannot use native web search",
                 f"endpoint={endpoint}", f"detail={detail}"]
        if status_code is not None:
            parts.append(f"status={status_code}")
        if request_id:
            parts.append(f"request_id={request_id}")
        super().__init__("; ".join(parts))


def _positive_int(value: str, name: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if parsed < 1:
        raise ValueError(f"{name} must be at least 1")
    return parsed


def _foundry_base_url(endpoint: str) -> str:
    """Normalize a resource endpoint to the Foundry OpenAI-compatible v1 URL."""
    endpoint = endpoint.strip()
    parts = urlsplit(endpoint)
    if parts.scheme != "https" or not parts.netloc or parts.query or parts.fragment:
        raise ValueError("AZURE_AI_ENDPOINT must be an HTTPS resource endpoint")
    path = parts.path.rstrip("/")
    if not path:
        path = "/openai/v1"
    elif not path.endswith("/openai/v1"):
        raise ValueError("endpoint path must be empty or end in /openai/v1")
    return urlunsplit((parts.scheme, parts.netloc, path + "/", "", ""))


@dataclass(frozen=True)
class AzureFoundryConfig:
    endpoint: str
    deployment: str
    max_concurrency: int = 8
    token_scope: str = "https://ai.azure.com/.default"
    web_search_tool: str = "web_search"

    @classmethod
    def from_env(cls) -> "AzureFoundryConfig":
        endpoint = os.environ.get("AZURE_AI_ENDPOINT", "").strip()
        deployment = os.environ.get("AZURE_AI_DEPLOYMENT", "").strip()
        if not endpoint:
            raise ValueError("AZURE_AI_ENDPOINT is required")
        if not deployment:
            raise ValueError("AZURE_AI_DEPLOYMENT is required")
        concurrency = _positive_int(
            os.environ.get("AZURE_AI_MAX_CONCURRENCY", "8"),
            "AZURE_AI_MAX_CONCURRENCY",
        )
        scope = os.environ.get("AZURE_AI_TOKEN_SCOPE", cls.token_scope).strip()
        if not scope:
            raise ValueError("AZURE_AI_TOKEN_SCOPE cannot be empty")
        search_tool = os.environ.get("AZURE_AI_WEB_SEARCH_TOOL", "web_search").strip()
        if search_tool not in {"web_search", "web_search_preview"}:
            raise ValueError("AZURE_AI_WEB_SEARCH_TOOL must be web_search or web_search_preview")
        return cls(_foundry_base_url(endpoint), deployment, concurrency, scope, search_tool)


class _OpenAIResponsesClient:
    def __init__(self, *, endpoint: str, token_scope: str) -> None:
        try:
            from azure.identity import DefaultAzureCredential, get_bearer_token_provider
            from openai import AsyncOpenAI
        except ImportError as exc:
            raise RuntimeError(
                "Azure Foundry support requires openai and azure-identity"
            ) from exc

        # DefaultAzureCredential supports workload/managed identity and the
        # AZURE_TENANT_ID/AZURE_CLIENT_ID/AZURE_CLIENT_SECRET environment flow.
        credential = DefaultAzureCredential()
        token_provider = get_bearer_token_provider(credential, token_scope)
        self._client = AsyncOpenAI(base_url=endpoint, api_key=token_provider)

    async def create_response(self, *, deployment: str, prompt: str) -> str:
        response = await self._client.responses.create(model=deployment, input=prompt)
        output = response.output_text
        if not isinstance(output, str):
            raise RuntimeError("Foundry response did not contain text output")
        return output

    async def create_web_response(self, *, deployment: str, query: str,
                                  tool_type: str) -> WebSearchResult:
        try:
            response = await self._client.responses.create(
                model=deployment, input=query, tools=[{"type": tool_type}],
                tool_choice="required",
            )
        except Exception as exc:
            status = getattr(exc, "status_code", None)
            http_response = getattr(exc, "response", None)
            request_id = None
            if http_response is not None:
                headers = getattr(http_response, "headers", {})
                request_id = headers.get("x-request-id") or headers.get("apim-request-id")
            detail = str(exc) or type(exc).__name__
            markers = ("tool", "web_search", "unsupported", "not supported", "invalid")
            if status in {400, 404, 422} and any(marker in detail.lower() for marker in markers):
                raise WebSearchCapabilityUnavailable(
                    deployment=deployment, endpoint=str(self._client.base_url),
                    detail=detail, status_code=status, request_id=request_id,
                ) from exc
            raise
        citations = _extract_url_citations(response)
        if not citations:
            raise WebSearchCapabilityUnavailable(
                deployment=deployment, endpoint=str(self._client.base_url),
                detail="response contained no URL citation annotations",
            )
        return WebSearchResult(response.output_text, tuple(citations),
                               "azure-foundry-native-web-search")


def _value(item: Any, name: str, default: Any = None) -> Any:
    return item.get(name, default) if isinstance(item, dict) else getattr(item, name, default)


def _extract_url_citations(response: Any) -> list[Citation]:
    """Extract Responses API URL annotations without relying on SDK internals."""
    found: list[Citation] = []
    seen: set[tuple[str, int | None, int | None]] = set()
    for output in _value(response, "output", []) or []:
        if _value(output, "type") != "message":
            continue
        for content in _value(output, "content", []) or []:
            for annotation in _value(content, "annotations", []) or []:
                if _value(annotation, "type") != "url_citation":
                    continue
                citation = _value(annotation, "url_citation", annotation)
                url = _value(citation, "url")
                if not isinstance(url, str) or not url.startswith(("https://", "http://")):
                    continue
                start, end = _value(citation, "start_index"), _value(citation, "end_index")
                key = (url, start, end)
                if key not in seen:
                    seen.add(key)
                    found.append(Citation(url, _value(citation, "title"), start, end))
    return found


class AzureFoundryAdapter:
    """Secretless Azure Foundry adapter with per-process concurrency control."""

    def __init__(
        self,
        config: AzureFoundryConfig,
        *,
        client: AsyncTextClient | None = None,
    ) -> None:
        if config.max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1")
        self.config = config
        self._client = client or _OpenAIResponsesClient(
            endpoint=_foundry_base_url(config.endpoint),
            token_scope=config.token_scope,
        )
        self._semaphore = asyncio.Semaphore(config.max_concurrency)

    @classmethod
    def from_env(cls) -> "AzureFoundryAdapter":
        return cls(AzureFoundryConfig.from_env())

    async def complete(self, prompt: str) -> str:
        if not isinstance(prompt, str) or not prompt:
            raise ValueError("prompt must be a nonempty string")
        async with self._semaphore:
            return await self._client.create_response(
                deployment=self.config.deployment,
                prompt=prompt,
            )

    async def map_prompts(self, prompts: Iterable[str]) -> list[str]:
        """Process prompts with a bounded worker queue, preserving input order."""
        items = list(prompts)
        results: list[str | None] = [None] * len(items)
        errors: list[BaseException] = []
        queue: asyncio.Queue[tuple[int, str] | None] = asyncio.Queue()
        for item in enumerate(items):
            queue.put_nowait(item)

        async def worker() -> None:
            while True:
                item = await queue.get()
                try:
                    if item is None:
                        return
                    index, prompt = item
                    if not errors:
                        try:
                            results[index] = await self.complete(prompt)
                        except BaseException as exc:
                            errors.append(exc)
                finally:
                    queue.task_done()

        worker_count = min(self.config.max_concurrency, len(items))
        workers = [asyncio.create_task(worker()) for _ in range(worker_count)]
        try:
            await queue.join()
        except BaseException:
            for task in workers:
                task.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise
        for _ in workers:
            queue.put_nowait(None)
        await asyncio.gather(*workers)
        if errors:
            raise errors[0]
        if any(value is None for value in results):
            raise RuntimeError("model worker completed without a result")
        return [value for value in results if value is not None]


class AzureFoundryWebSearchAdapter:
    """Native Foundry search with an explicit, citation-preserving fallback."""

    def __init__(self, config: AzureFoundryConfig, *, client: Any | None = None,
                 fallback: WebSearchAdapter | None = None) -> None:
        self.config = config
        self._client = client or _OpenAIResponsesClient(
            endpoint=_foundry_base_url(config.endpoint), token_scope=config.token_scope)
        self._fallback = fallback
        self._semaphore = asyncio.Semaphore(config.max_concurrency)

    async def search(self, query: str) -> WebSearchResult:
        if not isinstance(query, str) or not query:
            raise ValueError("query must be a nonempty string")
        try:
            async with self._semaphore:
                return await self._client.create_web_response(
                    deployment=self.config.deployment, query=query,
                    tool_type=self.config.web_search_tool)
        except WebSearchCapabilityUnavailable as blocker:
            if self._fallback is None:
                raise
            result = await self._fallback.search(query)
            if not result.citations:
                raise RuntimeError("web-search fallback returned no citations")
            return WebSearchResult(result.text, result.citations, result.provider, str(blocker))
