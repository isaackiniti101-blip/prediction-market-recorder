from __future__ import annotations

import pathlib

import pytest


ROOT = pathlib.Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    ("venue", "key_name"),
    [
        ("opinion", "OPINION_API_KEY"),
        ("predictfun", "PREDICTFUN_API_KEY"),
    ],
)
def test_keyed_installer_is_single_process_and_secret_safe(venue: str, key_name: str) -> None:
    script = (ROOT / "deploy" / f"install-{venue}-service-v1.sh").read_text()

    assert f"RIKA_VENUES={venue}" in script
    assert "RIKA_SHARD_COUNT=1" in script
    assert "RIKA_SHARD_INDEX=0" in script
    assert "RIKA_MAX_MARKETS_PER_VENUE=500" in script
    assert f'values.get("{key_name}")' in script
    assert "EnvironmentFile=/etc/rika/runtime.env" in script
    assert "OPINION_API_KEY=" not in script
    assert "PREDICTFUN_API_KEY=" not in script


@pytest.mark.parametrize("venue", ["opinion", "predictfun"])
def test_keyed_live_verifier_checks_replay_and_normalization(venue: str) -> None:
    script = (ROOT / "deploy" / f"verify-{venue}-live-v1.sh").read_text()

    assert f"unit=rika-{venue}.service" in script
    assert '[[ "$restarts" == "0" ]]' in script
    assert "sha256" in script
    assert "iter_segment" in script
    assert "normalize_record" in script
    assert f"rika-westeurope-{venue}/shard-000/{venue}/" in script
