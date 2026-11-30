"""Validated, serializable evidence records for semantic-review workflows."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from typing import Any, Mapping
from urllib.parse import urlsplit


class EvidenceValidationError(ValueError):
    pass


def _required_text(value: str, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise EvidenceValidationError(f"{field} must be a nonempty string")
    return value.strip()


def _optional_date(value: date | str | None) -> date | None:
    if value is None:
        return value
    if isinstance(value, datetime):
        raise EvidenceValidationError("date must not include a time")
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise EvidenceValidationError("date must be ISO 8601 YYYY-MM-DD") from exc


def _timestamp(value: datetime | str) -> datetime:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise EvidenceValidationError("retrieved_at must be ISO 8601") from exc
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise EvidenceValidationError("retrieved_at must include a timezone")
    return value.astimezone(timezone.utc)


@dataclass(frozen=True)
class EvidenceProvenance:
    adapter: str
    provider: str
    query: str
    retrieved_at: datetime | str
    deployment: str | None = None
    request_id: str | None = None
    citation_start: int | None = None
    citation_end: int | None = None
    fallback_reason: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "adapter", _required_text(self.adapter, "adapter"))
        object.__setattr__(self, "provider", _required_text(self.provider, "provider"))
        object.__setattr__(self, "query", _required_text(self.query, "query"))
        object.__setattr__(self, "retrieved_at", _timestamp(self.retrieved_at))
        if (self.citation_start is None) != (self.citation_end is None):
            raise EvidenceValidationError("citation offsets must be supplied together")
        if self.citation_start is not None:
            if self.citation_start < 0 or self.citation_end < self.citation_start:
                raise EvidenceValidationError("citation offsets are invalid")


@dataclass(frozen=True)
class Evidence:
    url: str
    title: str
    date: date | str | None
    extracted_claim: str
    quotation_or_snippet: str
    confidence: float
    provenance: EvidenceProvenance

    def __post_init__(self) -> None:
        url = _required_text(self.url, "url")
        parts = urlsplit(url)
        if parts.scheme not in {"https", "http"} or not parts.netloc:
            raise EvidenceValidationError("url must be an absolute HTTP(S) URL")
        object.__setattr__(self, "url", url)
        object.__setattr__(self, "title", _required_text(self.title, "title"))
        object.__setattr__(self, "date", _optional_date(self.date))
        object.__setattr__(self, "extracted_claim", _required_text(
            self.extracted_claim, "extracted_claim"))
        object.__setattr__(self, "quotation_or_snippet", _required_text(
            self.quotation_or_snippet, "quotation_or_snippet"))
        if isinstance(self.confidence, bool) or not isinstance(self.confidence, (int, float)):
            raise EvidenceValidationError("confidence must be numeric")
        if not 0.0 <= float(self.confidence) <= 1.0:
            raise EvidenceValidationError("confidence must be between 0 and 1")
        object.__setattr__(self, "confidence", float(self.confidence))
        if not isinstance(self.provenance, EvidenceProvenance):
            raise EvidenceValidationError("provenance must be EvidenceProvenance")

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        value["date"] = self.date.isoformat() if self.date else None
        value["provenance"]["retrieved_at"] = (
            self.provenance.retrieved_at.isoformat().replace("+00:00", "Z")
        )
        return value

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "Evidence":
        try:
            provenance = EvidenceProvenance(**value["provenance"])
            return cls(
                url=value["url"],
                title=value["title"],
                date=value.get("date"),
                extracted_claim=value["extracted_claim"],
                quotation_or_snippet=value["quotation_or_snippet"],
                confidence=value["confidence"],
                provenance=provenance,
            )
        except KeyError as exc:
            raise EvidenceValidationError(f"missing evidence field: {exc.args[0]}") from exc
