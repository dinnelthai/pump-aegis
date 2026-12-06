"""Acceptance Redline #1: Causal Replay Alignment on OOS Blind-Test Fixture & Full 3,992 Dataset."""

from __future__ import annotations

from pathlib import Path

from pump_aegis.config import FORBIDDEN_FEATURE_COLUMNS, assert_no_leakage_columns
from pump_aegis.engine import PumpAegisEngine
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "oos_sample_slice.parquet"
FULL_OOS_3992 = REPO_ROOT / "seed_data" / "oos_3992_blind_test.parquet"

EXPECTED_S1_MINT_SET = {
    "ENkfkHFWr7qk9j3cGi2EjK2sFAwhpAorm6waNUbPpump",
    "7NLjtHjrSEZ1g4LHLFWUbezCRpfVavMfBhHcStpQpump",
    "Hh9rQFjvkaqCd2jSxsQRQWgMdWtKGW9BY2pvxyWBpump",
    "DWjj6PzD3K1UFvs4LpscZDRScsEntpLYDE6A8Kafpump",
    "FpcscyAqBJEhzmEJQ2dSgaGnmK8UVyJfNc8E8hxupump",
    "CyScmUUfas6XJP67Ed7XEfRHQU5dVhAA9wqE4utSpump",
    "2eGPVuhr6nceBAhjYMaBF4atHpgoeMSEqcuSHEmbpump",
    "GbgJagmDth2EcGuTpuCTvjcng5BswXbco3272cTepump",
    "GhbkKZKMW9pVQuZhcCdsb8h1gpaxJxPryjLjkw5Ppump",
    "78RabRK1pAqKo27V5seaerNd6epR1NpKYrye93F8pump",
    "77VEe7CUCFpa34r3QWnTrWCcdSYAXQGbb8pZqN6Dpump",
    "2bzUcFsjMzKJUHnz1nJsbvaxWJEogbMHTzMJcSRRpump",
}

MUST_BLOCK_BURNER_OR_FACTORY = {
    "CTZiwiTSo59qT748vZTUKBedQc8uskQ8sQujDpnwpump",  # Blocked by L1b (4xY9T1Q7... blacklist bridge)
    "6atMhVYYUJA2QKR1KtU68RhFitZjyRCa1WPi3NxVpump",  # Blocked by L1b (4xY9T1Q7... blacklist bridge)
    "BAfabBDBoAmJ2dmbvPaVtnE6TcKa6aVCCf1MYhypump",   # Blocked by L1b (SYN_0002 dKMjeGJ4...)
    "CFRZhzXfH9LdbdZsXi3vnSSseUrsK8ZbGJxmD594pump",  # Blocked by L1b
    "FsmUbKfYttVftHiwxkgwAHRvdXC4K1EDtiEwZN3Jpump",  # Blocked by L1 (prior_launches >= 1)
}


def test_anti_leakage_redline_guard() -> None:
    for bad_col in FORBIDDEN_FEATURE_COLUMNS:
        with pytest.raises(ValueError, match="ANTI-LEAKAGE"):
            assert_no_leakage_columns(["curve_pct", bad_col])


def test_oos_sample_slice_causal_alignment() -> None:
    """Fast CI regression (<0.5s): verifies exact S1=12, pure S3=1 (fake 63% insider sprint blocked), L1/L1b blocks, and positive EV."""
    engine = PumpAegisEngine(enforce_buy_slippage_guard=False)
    snap = engine.replay_parquet(SAMPLE_FIXTURE)
    sigs = snap["signals_by_structure"]

    assert set(sigs["S1"]) == EXPECTED_S1_MINT_SET
    assert len(sigs["S1"]) == 12
    assert sigs["S3"] == ["77VEe7CUCFpa34r3QWnTrWCcdSYAXQGbb8pZqN6Dpump"]
    assert "6HKKe3gRf7dhNxTbtfHrqp8T7JfWBXyCYYxVVkzcpump" not in sigs["S3"]

    all_triggered = set(sigs["S1"]) | set(sigs["S2"]) | set(sigs["S3"])
    assert all_triggered.isdisjoint(MUST_BLOCK_BURNER_OR_FACTORY)

    # Verify top +427% runner and strong positive Profit Factor
    assert snap["shadow_trading"]["closed_trades"] == 12
    assert snap["shadow_trading"]["profit_factor"] > 4.0
    assert snap["shadow_trading"]["mean_ev_pct"] > 20.0


@pytest.mark.skipif(not FULL_OOS_3992.exists(), reason="Full 3,992 OOS parquet is gitignored locally")
def test_full_3992_blind_test_causal_regression() -> None:
    """Redline #1 Full Verification: Replays all 3,992 zero-overlap blind-test tokens causally."""
    engine = PumpAegisEngine(enforce_buy_slippage_guard=False)
    snap = engine.replay_parquet(FULL_OOS_3992)
    sigs = snap["signals_by_structure"]

    assert set(sigs["S1"]) == EXPECTED_S1_MINT_SET
    assert len(sigs["S1"]) == 12
    assert sigs["S3"] == ["77VEe7CUCFpa34r3QWnTrWCcdSYAXQGbb8pZqN6Dpump"]
    assert "6HKKe3gRf7dhNxTbtfHrqp8T7JfWBXyCYYxVVkzcpump" not in sigs["S3"]
    assert snap["shadow_trading"]["closed_trades"] == 12
    assert snap["shadow_trading"]["profit_factor"] > 4.0
