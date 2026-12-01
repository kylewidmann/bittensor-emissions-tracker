"""Mining ledger: delegated validator stake, incentive refills, fees, outbound TAO."""

from unittest.mock import Mock

import pytest

from emissions_tracker.models import (
    AlphaLot,
    LotStatus,
    SourceType,
    StakeAction,
    TaoLot,
    TaoStatsTransfer,
)
from tests.fixtures.mock_config import TEST_MINER_HOTKEY_SS58
from tests.unit.test_multi_source_contract import RAO, balance, emitted, event

VALIDATOR = "5FakeDelegatedValidator11111111111111111"
OWNER_WALLET = "5FakeSubnetOwner111111111111111111111111"


@pytest.fixture
def tracker(mining_tracker):
    mining_tracker.hotkeys = [TEST_MINER_HOTKEY_SS58, VALIDATOR]
    mining_tracker.coldkey_ss58 = "5FakeColdkey1111111111111111111111111111"
    return mining_tracker


def test_delegated_stake_earns_staking_not_mining(tracker):
    assert tracker._emission_source(TEST_MINER_HOTKEY_SS58, SourceType.MINING) == (
        SourceType.MINING
    )
    assert tracker._emission_source(VALIDATOR, SourceType.MINING) == SourceType.STAKING


def test_miner_position_refills_after_empty_without_stake(tracker):
    """Mirrors 2026-08-21..30: sold out, then incentive lands with no stake event."""
    balances = [
        balance("2025-08-20", 289.4698, TEST_MINER_HOTKEY_SS58),
        balance("2025-08-30", 2.6910, TEST_MINER_HOTKEY_SS58),
    ]
    sell_all = event(
        "2025-08-21T22:57:00", StakeAction.UNSTAKE, 289.4698, TEST_MINER_HOTKEY_SS58
    )

    lots = tracker._calculate_daily_emissions(
        balances, [sell_all], hotkey=TEST_MINER_HOTKEY_SS58
    )

    assert emitted(lots) == {"2025-08-30": 2.691}


def test_validator_position_keeps_guard(tracker):
    """The guard still protects delegated positions on the mining wallet."""
    balances = [
        balance("2025-08-20", 100.0, VALIDATOR),
        balance("2025-08-30", 5.0, VALIDATOR),
    ]
    sell_all = event("2025-08-21T22:57:00", StakeAction.UNSTAKE, 100.0, VALIDATOR)

    with pytest.raises(ValueError, match="missing a balance snapshot"):
        tracker._calculate_daily_emissions(balances, [sell_all], hotkey=VALIDATOR)


def test_inbound_stake_from_unknown_wallet_is_transfer_in(tracker):
    """Mirrors Feb 2026: the subnet owner wallet staked ALPHA to us."""
    tracker.wallet_client = Mock()
    tracker.wallet_client.get_delegations.side_effect = lambda **kw: (
        [event("2025-02-13T08:21:00", StakeAction.STAKE, 1.0, VALIDATOR, OWNER_WALLET)]
        if kw["hotkey"] == VALIDATOR
        else []
    )
    tracker.alpha_lots = []

    lots = tracker.process_inbound_transfers(start_time=1, end_time=2)

    assert [(lot.source_type, lot.transfer_address) for lot in lots] == [
        (SourceType.TRANSFER_IN, OWNER_WALLET)
    ]
    assert lots[0].category == ""


def _tao_lot(rao, usd_per_tao=300.0):
    return TaoLot(
        lot_id="TAO-9001",
        timestamp=1,
        block_number=1,
        source_sale_id="",
        rao=rao,
        rao_remaining=rao,
        usd_per_tao=usd_per_tao,
        usd_basis=rao / RAO * usd_per_tao,
        status=LotStatus.OPEN,
    )


def test_plain_unstake_deducts_its_extrinsic_fee(tracker):
    """A mining sale has no fee transfer; its TAO tx fee comes out of free TAO."""
    tracker.alpha_lots = [
        AlphaLot(
            lot_id="ALPHA-9001",
            timestamp=1,
            block_number=1,
            source_type=SourceType.MINING,
            alpha_rao=200 * RAO,
            alpha_rao_remaining=200 * RAO,
            usd_fmv=2000.0,
            usd_per_alpha=10.0,
            tao_equivalent=0.0,
        )
    ]
    tracker.sales, tracker.tao_lots = [], []
    tracker.wallet_client = Mock()
    tracker.wallet_client.get_extrinsic_fee.return_value = 1_489_928
    sale_event = event(
        "2025-04-27T10:00:00", StakeAction.UNSTAKE, 100.0, TEST_MINER_HOTKEY_SS58
    )

    sale, tao_lot = tracker._create_alpha_sale(sale_event, {})

    assert sale.network_fee_tao == pytest.approx(0.001489928)
    assert tao_lot.rao == sale_event.amount - 1_489_928


def test_tao_sent_elsewhere_is_a_disposal_to_categorize(tracker):
    """Mirrors 2026-10-07: 1 TAO funding another wallet must leave the books."""
    tracker.tao_lots = [_tao_lot(5 * RAO)]
    tracker.transfers = []
    tracker.price_client = Mock()
    tracker.price_client.get_price_at_timestamp.return_value = 250.0
    out = TaoStatsTransfer(
        block_number=9,
        timestamp="2025-10-07T10:34:00.000Z",
        transaction_hash="0x1",
        extrinsic_id="9-0009",
        amount=str(RAO),
        fee="83125",
        from_address=tracker.coldkey_ss58,
        to_address="5FakeOpCoWallet11111111111111111111111111",
    )
    fee_for_sale = TaoStatsTransfer(
        block_number=8,
        timestamp="2025-10-06T10:34:00.000Z",
        transaction_hash="0x2",
        extrinsic_id="8-0001",
        amount="5000",
        fee="1000",
        from_address=tracker.coldkey_ss58,
        to_address="5FakeFeeCollector11111111111111111111111",
    )
    unstake = event(
        "2025-10-06T10:34:00", StakeAction.UNSTAKE, 1.0, TEST_MINER_HOTKEY_SS58
    )
    unstake.extrinsic_id = "8-0001"

    events = tracker._other_outbound_transfer_events([unstake], [out, fee_for_sale])
    assert [e.event.extrinsic_id for e in events] == ["9-0009"]

    xfer = events[0].process()
    assert xfer.category == "" and xfer.to_address.startswith("5FakeOpCo")
    assert xfer.usd_proceeds == pytest.approx(250.0)
    # Basis of the TAO sent excludes the fee's basis; the fee is expensed apart
    assert xfer.cost_basis == pytest.approx(300.0)
    assert xfer.fee_cost_basis_usd == pytest.approx(83125 / RAO * 300.0)
    assert xfer.realized_gain_loss == pytest.approx(250.0 - 300.0)


def test_uncategorized_transfer_out_blocks_journal(tracker):
    rows = [
        {
            "Timestamp": 100,
            "Transfer ID": "XFER-1",
            "To Address": "5Fake",
            "Category": "",
        }
    ]
    with pytest.raises(ValueError, match="uncategorized TAO transfer"):
        tracker._check_uncategorized_transfers_out(rows, 0, 200, "2025-10")


def test_transfer_journal_credits_tao_exactly_the_lots_consumed(tracker):
    """Regression: the transfer fee's basis was credited to TAO twice."""
    from emissions_tracker.journal import aggregate_monthly_journal_entries

    tracker.tao_lots = [_tao_lot(5 * RAO)]
    tracker.transfers = []
    tracker.price_client = Mock()
    tracker.price_client.get_price_at_timestamp.return_value = 250.0
    out = TaoStatsTransfer(
        block_number=9,
        timestamp="2025-10-07T10:34:00.000Z",
        transaction_hash="0x1",
        extrinsic_id="9-0009",
        amount=str(2 * RAO),
        fee="100000000",  # 0.1 TAO fee to make the effect visible
        from_address=tracker.coldkey_ss58,
        to_address=tracker.brokerage_ss58,
    )
    xfer = tracker._create_tao_transfer(out)
    row = dict(zip(type(xfer).sheet_headers(), xfer.to_sheet_row()))

    entries, _ = aggregate_monthly_journal_entries(
        "2025-10",
        income_records=[],
        sales_records=[],
        expense_records=[],
        transfer_records=[row],
        deposit_records=[],
        wave_config=tracker.wave_config,
        start_ts=xfer.timestamp - 1,
        end_ts=xfer.timestamp + 1,
        tao_asset_account="TAO Holdings - Mining",
    )
    tao_credit = sum(
        float(e.credit or 0) - float(e.debit or 0)
        for e in entries
        if e.account == "TAO Holdings - Mining"
    )
    consumed_basis = 2.1 * 300.0
    assert tao_credit == pytest.approx(consumed_basis, abs=0.01)
    assert sum(float(e.debit or 0) for e in entries) == pytest.approx(
        sum(float(e.credit or 0) for e in entries)
    )


def test_unlinked_extrinsic_costs_are_recorded(tracker):
    """Mirrors 2026-01-08: burned_register withdrew a 282,010 fee + 500,000 burn.

    Extrinsics already behind a sale or transfer are skipped; the rest record
    everything they withdrew as Blockchain Fees at the basis of TAO consumed.
    """
    tracker.tao_lots = [_tao_lot(5 * RAO)]
    tracker.sales, tracker.transfers = [], []
    tracker.wallet_client = Mock()
    tracker.wallet_client.get_signed_extrinsics.return_value = [
        {
            "id": "7277580-0013",
            "name": "burned_register",
            "block_number": 7277580,
            "timestamp": "2025-01-08T16:26:12.000Z",
            "fee": "282010",
            "success": True,
        },
        {
            "id": "7300000-0001",
            "name": "remove_stake_limit",
            "block_number": 7300000,
            "timestamp": "2025-01-09T00:00:00.000Z",
            "fee": "135687",
            "success": True,
        },
    ]
    tracker.wallet_client.get_extrinsic_withdrawn.return_value = 782_010
    sale = event(
        "2025-01-09T00:00:00", StakeAction.UNSTAKE, 1.0, TEST_MINER_HOTKEY_SS58
    )
    sale.extrinsic_id = "7300000-0001"

    events = tracker._unlinked_extrinsic_cost_events(1, 2, [sale], [])

    assert [e.extrinsic_id for e in events] == ["7277580-0013"]
    cost = events[0].process()
    assert cost.tao_amount == 0 and cost.total_outflow_tao == pytest.approx(0.000782010)
    assert cost.category == tracker.wave_config.blockchain_fee_account
    assert cost.fee_cost_basis_usd == pytest.approx(0.000782010 * 300.0)
    assert cost.realized_gain_loss == 0
    assert tracker.tao_lots[0].rao_remaining == 5 * RAO - 782_010
