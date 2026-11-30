from __future__ import annotations

import pytest

from rika_pipeline.wallets.rpc import transfer_participants


def _topic(address: str) -> str:
    return "0x" + "0" * 24 + address.removeprefix("0x")


def test_transfer_participants_extracts_from_and_to() -> None:
    first = "0x" + "11" * 20
    second = "0x" + "22" * 20
    event = {
        "topics": [
            "0x" + "aa" * 32,
            "0x" + "bb" * 32,
            _topic(first),
            _topic(second),
        ]
    }
    assert transfer_participants(event) == {first, second}


def test_transfer_participants_ignores_mint_zero_address() -> None:
    recipient = "0x" + "22" * 20
    event = {
        "topics": [
            "0x" + "aa" * 32,
            "0x" + "bb" * 32,
            _topic("0x" + "00" * 20),
            _topic(recipient),
        ]
    }
    assert transfer_participants(event) == {recipient}


def test_transfer_participants_rejects_malformed_log() -> None:
    with pytest.raises(ValueError):
        transfer_participants({"topics": []})
