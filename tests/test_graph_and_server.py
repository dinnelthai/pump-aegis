"""Tests for L6 Incremental Master 5 / Master 1 Graph Self-Evolution & FastAPI Signal Server."""

from __future__ import annotations

from fastapi.testclient import TestClient

from pump_aegis.config import StrategyConfig
from pump_aegis.engine import PumpAegisEngine
from pump_aegis.graph_worker.syndicate_updater import SyndicateGraphUpdater
from pump_aegis.models import CompletedPoolSummary
from pump_aegis.server import create_signal_app
from pump_aegis.state.reputation_store import ReputationStore


def test_incremental_master5_and_master1_self_evolution() -> None:
    cfg = StrategyConfig.load()
    rep = ReputationStore(cfg)
    updater = SyndicateGraphUpdater(cfg, rep)

    # 3 fresh burner devs sharing exclusive private bundler bridge `BridgeEvil99` (0% grad, positive insider profit)
    shared_bridge = "BridgeEvil999999999999999999999999999999999"
    cabal_w1 = "GasSybilA1111111111111111111111111111111111"
    cabal_w2 = "GasSybilB1111111111111111111111111111111111"

    for k in range(3):
        summary = CompletedPoolSummary(
            mint=f"RugPool_{k}_11111111111111111111111111111pump",
            dev_wallet=f"BurnerDev_{k}_11111111111111111111111111111",
            has_genesis_mint=True,
            is_graduated=False,
            genesis_slot=1000 + k * 100,
            genesis_ts=10_000 + k * 2000,
            end_ts=10_500 + k * 2000,
            all_traders={shared_bridge, cabal_w1, cabal_w2},
            bundler_bridge_candidates={shared_bridge},
            insider_net_sol=3.5,
            has_spl_dispersion=False,
            # Exact synchronous non-default gas 5450 lamports co-occurring across >=3 pools
            sync_gas_buckets={(1005 + k * 100, 1, 5450): {cabal_w1, cabal_w2}},
            wallet_buy_tokens={cabal_w1: 10_000_000.0, cabal_w2: 10_000_000.0},
            wallet_sell_tokens={cabal_w1: 9_800_000.0, cabal_w2: 9_800_000.0},
        )
        updater.ingest_completed_pool(summary)

    updater.refresh_master5_syndicates()
    updater.refresh_master1_cabals()

    # Now `shared_bridge` MUST be auto-blacklisted in L1b (`BLACKLIST_BURNER_RUG_EMPIRE`)!
    assert rep.is_blacklist_burner_bridge(shared_bridge) is True
    # And `cabal_w1`, `cabal_w2` MUST be auto-flagged in L3 (`SERIAL_RUGGER`)!
    assert rep.is_serial_rugger(cabal_w1) is True
    assert rep.is_serial_rugger(cabal_w2) is True


def test_signal_terminal_server_rest_and_websocket() -> None:
    engine = PumpAegisEngine()
    app = create_signal_app(engine)
    client = TestClient(app)

    r_home = client.get("/")
    assert r_home.status_code == 200
    assert "Pump-Aegis" in r_home.text

    r_status = client.get("/api/status")
    assert r_status.status_code == 200
    data = r_status.json()
    assert data["schema_version"] == "2.2.0"
    assert data["reputation"]["syndicate_wallets_total"] >= 1505
    assert data["reputation"]["blacklist_burner_wallets"] >= 1248

    with client.websocket_connect("/ws/signals") as ws:
        init_msg = ws.receive_json()
        assert init_msg["type"] == "INIT"
        ws.send_text("ping")
        pong = ws.receive_json()
        assert pong["type"] == "PONG"
