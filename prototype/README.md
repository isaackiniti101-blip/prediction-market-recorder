# Identity codec prototype

`identity_codec.py` is the executable reference for the V1 canonical encoding
defined in the contract-specific event model. It implements adapter,
contract-version, and YES/NO event-node IDs using only Python's standard
library. The tests contain fixed cross-implementation vectors and rejection
cases.

Run from this directory:

```text
python -m unittest -v
```

This prototype does not ingest a venue or decide whether a rules change is
material. Those remain adapter and active-version-policy responsibilities.

## Azure Foundry model adapter

`model_adapters.py` supplies an asynchronous Azure AI Foundry adapter and a
bounded worker queue. A semaphore limits requests inside the process; running
100 validations does not require or create 100 VMs.

Runtime dependencies:

```text
pip install openai azure-identity
```

Configuration:

```text
AZURE_AI_ENDPOINT=https://<resource>.services.ai.azure.com
AZURE_AI_DEPLOYMENT=<any deployed model name>
AZURE_AI_MAX_CONCURRENCY=8
```

The deployment is always configuration, so DeepSeek and other Foundry model
names are not hardcoded. Authentication uses `DefaultAzureCredential`: managed
identity works in Azure, while local/service-principal environments may use
the standard `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, and `AZURE_CLIENT_SECRET`
variables. No API-key setting is accepted by this adapter.

### Web search and citations

`AzureFoundryWebSearchAdapter` requests the Foundry Responses API web-search
tool and returns structured `Citation` records extracted from URL annotations.
It fails closed if a nominally successful response contains no citations.

Set `AZURE_AI_WEB_SEARCH_TOOL=web_search` for the current Foundry API. An older
Azure OpenAI region exposing only the preview name can explicitly set
`web_search_preview`; the adapter never retries a different paid tool silently.

The exact DeepSeek blocker is model capability, not authentication: Microsoft's
current model catalog marks relevant DeepSeek deployments as not supporting
tool calling, while native Responses web search requires a deployment that can
invoke the platform tool. Region availability and subscription-level tool
blocking can impose additional restrictions. The adapter surfaces a typed
`WebSearchCapabilityUnavailable` containing deployment, endpoint, HTTP status,
request ID, and Azure's service detail.

The constructor accepts any separate `WebSearchAdapter` as a fallback. Fallback
results must contain structured citations, and the returned result retains the
exact native blocker in `fallback_reason`. This keeps retrieval swappable—for
example, a licensed search API or Foundry project agent—without coupling it to
DeepSeek synthesis or fabricating citations.

### Structured evidence

`evidence_schema.py` defines the durable evidence object used after retrieval;
`evidence.schema.json` provides the equivalent JSON Schema 2020-12 contract:

```text
url
title
date
extracted_claim
quotation_or_snippet
confidence                 # normalized 0.0 through 1.0
provenance:
  adapter
  provider
  query
  retrieved_at             # timezone-aware, serialized as UTC
  deployment               # optional
  request_id               # optional
  citation_start/end       # optional paired offsets
  fallback_reason          # optional exact native-search blocker
```

The source date may be null when the publisher exposes no reliable publication
date; retrieval time remains mandatory. The extracted claim is an interpretation
and is kept separate from the verbatim quotation or search snippet. Records
validate on construction and round-trip to JSON-ready dictionaries.
