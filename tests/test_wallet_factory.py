from __future__ import annotations

from rika_pipeline.wallets.factory import FACTORIES, extract_factory_wallet


def _word(address: str) -> str:
    return "0x" + "0" * 24 + address.removeprefix("0x")


def test_extract_deposit_factory_wallet_from_indexed_topic() -> None:
    wallet = "0x" + "12" * 20
    event = {"topics": ["0x" + "00" * 32, _word("0x" + "34" * 20), _word(wallet)]}
    assert extract_factory_wallet(event, FACTORIES["deposit"]) == wallet


def test_extract_safe_factory_wallet_from_first_data_word() -> None:
    wallet = "0x" + "56" * 20
    singleton = "0x" + "78" * 20
    event = {"data": _word(wallet) + _word(singleton).removeprefix("0x")}
    assert extract_factory_wallet(event, FACTORIES["safe"]) == wallet
