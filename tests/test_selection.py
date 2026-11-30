import json
from pathlib import Path

import pytest

from rika_pipeline.config import Settings
from rika_pipeline.selection import (
    MarketSelectionError,
    parse_market_allowlist_json,
    select_markets,
)


def test_parse_allowlist_normalizes_venues_and_sorts_market_ids() -> None:
    parsed = parse_market_allowlist_json(
        json.dumps({" Polymarket ": ["market-b", "market-a"], "opinion": []})
    )

    assert parsed == {
        "polymarket": ("market-a", "market-b"),
        "opinion": (),
    }
    assert parse_market_allowlist_json(None) is None
    assert parse_market_allowlist_json("  ") is None


@pytest.mark.parametrize(
    "raw, message",
    [
        ("[]", "must be an object"),
        ('{"polymarket":"market"}', "must be a JSON array"),
        ('{"polymarket":[""]}', "empty market ID"),
        ('{"polymarket":["same","same"]}', "duplicate market"),
        ('{"Polymarket":[]," polymarket ":[]}', "duplicate normalized venue"),
    ],
)
def test_parse_allowlist_rejects_ambiguous_shapes(raw: str, message: str) -> None:
    with pytest.raises(MarketSelectionError, match=message):
        parse_market_allowlist_json(raw)


def test_selection_is_deterministic_and_capped_at_500_by_default() -> None:
    candidates = [f"market-{index:04d}" for index in reversed(range(600))]

    selected = select_markets("POLYMARKET", candidates, identifier=lambda value: value)

    assert len(selected) == 500
    assert selected[0] == "market-0000"
    assert selected[-1] == "market-0499"


def test_allowlist_is_fail_closed_for_omitted_venues() -> None:
    allowlist = {"polymarket": ("market-3", "market-1", "missing")}
    candidates = ["market-1", "market-2", "market-3"]

    selected = select_markets(
        "polymarket",
        candidates,
        identifier=lambda value: value,
        allowlist=allowlist,
    )
    omitted = select_markets(
        "opinion",
        candidates,
        identifier=lambda value: value,
        allowlist=allowlist,
    )

    assert selected == ("market-1", "market-3")
    assert omitted == ()


def test_unbounded_mode_requires_explicit_boolean_opt_in() -> None:
    candidates = [f"market-{index:04d}" for index in range(600)]

    selected = select_markets(
        "polymarket",
        candidates,
        identifier=lambda value: value,
        max_markets=500,
        allow_unbounded=True,
    )

    assert len(selected) == 600
    with pytest.raises(MarketSelectionError, match="must be a boolean"):
        select_markets(
            "polymarket",
            candidates,
            identifier=lambda value: value,
            allow_unbounded=1,  # type: ignore[arg-type]
        )


def test_selection_rejects_duplicate_candidate_identifiers() -> None:
    with pytest.raises(MarketSelectionError, match="duplicate market"):
        select_markets(
            "polymarket",
            ["same", "same"],
            identifier=lambda value: value,
        )


def test_settings_load_selection_policy_from_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv(
        "RIKA_MARKET_ALLOWLIST_JSON",
        '{"polymarket":["market-b","market-a"]}',
    )
    monkeypatch.setenv("RIKA_MAX_MARKETS_PER_VENUE", "37")
    monkeypatch.setenv("RIKA_ALLOW_UNBOUNDED_MARKETS", "true")
    manifest_path = tmp_path / "polymarket.json"
    monkeypatch.setenv("RIKA_POLYMARKET_MANIFEST_PATH", str(manifest_path))

    settings = Settings.from_env()

    assert settings.market_allowlist == {"polymarket": ("market-a", "market-b")}
    assert settings.max_markets_per_venue == 37
    assert settings.allow_unbounded_markets is True
    assert settings.polymarket_manifest_path == manifest_path.resolve()


@pytest.mark.parametrize(
    "name, value, message",
    [
        ("RIKA_MAX_MARKETS_PER_VENUE", "0", "positive integer"),
        ("RIKA_MAX_MARKETS_PER_VENUE", "many", "positive integer"),
        ("RIKA_ALLOW_UNBOUNDED_MARKETS", "maybe", "true or false"),
    ],
)
def test_settings_reject_invalid_selection_policy(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    value: str,
    message: str,
) -> None:
    monkeypatch.setenv(name, value)
    with pytest.raises(ValueError, match=message):
        Settings.from_env()
