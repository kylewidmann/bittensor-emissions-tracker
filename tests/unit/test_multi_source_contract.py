"""Tests for contract income from several payers and positions on several hotkeys.

Covers:
- Inferring empty-position days that TaoStats has no snapshot for
- Labelling income by known payer address
- Fetching disposals across every tracked hotkey
- Config parsing for CONTRACT_HOTKEYS_SS58 / CONTRACT_INCOME_SOURCES
"""

from unittest.mock import Mock, patch

import pytest

from emissions_tracker.config import TrackerSettings
from emissions_tracker.models import (
    SourceType,
    StakeAction,
    TaoStatsDelegation,
    TaoStatsStakeBalance,
)
from tests.fixtures.mock_config import (
    TEST_PAYOUT_COLDKEY_SS58,
    TEST_SMART_CONTRACT_SS58,
    TEST_SUBNET_ID,
    TEST_VALIDATOR_SS58,
)

RAO = 10**9
SECOND_HOTKEY = "5FakeSecondHotkey111111111111111111111111"
MULTISIG = "5FakeMultisig1111111111111111111111111111"
CONTRACTOR = "5FakeContractor111111111111111111111111111"
STRANGER = "5FakeStranger1111111111111111111111111111"
ALPHA_PRICE_TAO = 0.07


def balance(day: str, alpha: float, hotkey: str = TEST_VALIDATOR_SS58):
    """End-of-day snapshot like /v1/alpha/history returns."""
    rao = int(alpha * RAO)
    return TaoStatsStakeBalance(
        block_number=1,
        timestamp=f"{day}T23:59:48.000Z",
        hotkey_name="",
        hotkey=hotkey,
        coldkey=TEST_PAYOUT_COLDKEY_SS58,
        netuid=TEST_SUBNET_ID,
        balance=str(rao),
        balance_as_tao=str(int(rao * ALPHA_PRICE_TAO)),
    )


def event(
    ts: str,
    action: StakeAction,
    alpha: float,
    hotkey: str = TEST_VALIDATOR_SS58,
    transfer_address: str | None = None,
):
    """Stake event like /v1/subnets/stake-events returns."""
    alpha_rao = int(alpha * RAO)
    return TaoStatsDelegation(
        block_number=2,
        timestamp=f"{ts}.000Z",
        action=action,
        coldkey=TEST_PAYOUT_COLDKEY_SS58,
        hotkey=hotkey,
        netuid=TEST_SUBNET_ID,
        amount=int(alpha_rao * ALPHA_PRICE_TAO),
        alpha=alpha_rao,
        usd=alpha * 15.0,
        alpha_price_in_usd=15.0,
        alpha_price_in_tao=ALPHA_PRICE_TAO,
        slippage=0.0,
        extrinsic_id=f"{ts}-x",
        is_transfer=transfer_address is not None,
        transfer_address=transfer_address,
        fee=0,
    )


def emitted(lots):
    """Map lot day -> emitted ALPHA, rounded to avoid RAO float noise."""
    return {lot.notes.split()[-1]: round(lot.alpha_rao / RAO, 4) for lot in lots}


@pytest.fixture
def tracker(contract_tracker):
    contract_tracker.hotkeys = [TEST_VALIDATOR_SS58, SECOND_HOTKEY]
    contract_tracker.income_sources = {
        TEST_SMART_CONTRACT_SS58: "Smart contract",
        MULTISIG: "OpCo multisig",
        CONTRACTOR: "Contractor",
    }
    return contract_tracker


# ---------------------------------------------------------------------------
# Empty-position inference
# ---------------------------------------------------------------------------


def test_position_emptied_then_reopened(tracker):
    """Mirrors Aug/Sep: full unstake, idle weeks, new stake, full unstake.

    The emptying days and the day before reopening have no snapshot; without
    treating them as zero the reopen day compares against a stale balance and
    the final day's emissions are lost.
    """
    balances = [
        balance("2025-08-19", 300.0),
        balance("2025-08-20", 300.3),
        # 2025-08-21: fully unstaked, no snapshot
        balance("2025-09-10", 600.4),
        balance("2025-09-11", 601.0),
        # 2025-09-14: fully unstaked, no snapshot
    ]
    events = [
        event("2025-08-21T22:54:00", StakeAction.UNSTAKE, 300.5),
        event(
            "2025-09-10T08:48:00", StakeAction.STAKE, 600.0, transfer_address=MULTISIG
        ),
        event("2025-09-14T23:13:00", StakeAction.UNSTAKE, 601.2),
    ]

    lots = tracker._calculate_daily_emissions(
        balances, events, hotkey=TEST_VALIDATOR_SS58
    )

    assert emitted(lots) == {
        "2025-08-20": 0.3,
        "2025-08-21": 0.2,  # 0 - 300.3 + 300.5
        "2025-09-10": 0.4,  # 600.4 - 0 - 600.0
        "2025-09-11": 0.6,
        "2025-09-14": 0.2,  # 0 - 601.0 + 601.2
    }
    # Every ALPHA unstaked is covered by stake + emissions
    stake_in = 300.0 + 600.0
    assert round(stake_in + sum(emitted(lots).values()), 4) == 300.5 + 601.2


def test_position_opened_and_closed_same_day(tracker):
    """Mirrors Oct/Nov on the new hotkey: no snapshot ever exists for the day."""
    events = [
        event(
            "2025-11-10T14:19:00", StakeAction.STAKE, 1000.0, SECOND_HOTKEY, MULTISIG
        ),
        event("2025-11-10T16:46:00", StakeAction.UNSTAKE, 1000.05, SECOND_HOTKEY),
    ]

    lots = tracker._calculate_daily_emissions([], events, hotkey=SECOND_HOTKEY)

    assert emitted(lots) == {"2025-11-10": 0.05}
    # Valued from the day's event price since the position ended empty
    assert lots[0].tao_equivalent == pytest.approx(0.05 * ALPHA_PRICE_TAO)


def test_position_opened_from_zero(tracker):
    """First snapshot day with a stake: the prior day is inferred empty."""
    balances = [balance("2025-10-13", 1200.3, SECOND_HOTKEY)]
    events = [
        event("2025-10-13T17:00:00", StakeAction.STAKE, 1200.0, SECOND_HOTKEY, MULTISIG)
    ]

    lots = tracker._calculate_daily_emissions(balances, events, hotkey=SECOND_HOTKEY)

    assert emitted(lots) == {"2025-10-13": 0.3}


def test_missing_snapshot_after_partial_unstake_raises(tracker):
    """A partial unstake whose snapshot is missing must not invent emissions."""
    balances = [
        balance("2025-08-19", 300.0),
        # 2025-08-20: partial unstake, balance really 150 but snapshot missing
        balance("2025-08-21", 150.2),
    ]
    events = [event("2025-08-20T10:00:00", StakeAction.UNSTAKE, 150.0)]

    # Zero-filling the missing day makes it look like more ALPHA left than was
    # unstaked; either guard stops the run before anything is invented.
    with pytest.raises(
        ValueError, match="Unexplained ALPHA decrease|missing a balance snapshot"
    ):
        tracker._calculate_daily_emissions(balances, events, hotkey=TEST_VALIDATOR_SS58)


def test_gap_without_events_is_not_zero_filled(tracker):
    """A missing day with no activity keeps the prior two-day delta behaviour."""
    balances = [balance("2025-08-19", 300.0), balance("2025-08-21", 300.6)]

    lots = tracker._calculate_daily_emissions(balances, [], hotkey=TEST_VALIDATOR_SS58)

    assert emitted(lots) == {"2025-08-21": 0.6}


# ---------------------------------------------------------------------------
# Income labelling
# ---------------------------------------------------------------------------


def test_income_labelled_by_payer(tracker):
    """Known payers become CONTRACT income; anyone else is a TRANSFER_IN."""
    events = [
        event(
            "2025-08-10T09:00:00",
            StakeAction.STAKE,
            45.0,
            transfer_address=TEST_SMART_CONTRACT_SS58,
        ),
        event(
            "2025-08-15T12:47:00", StakeAction.STAKE, 600.0, transfer_address=CONTRACTOR
        ),
        event(
            "2025-10-13T17:00:00", StakeAction.STAKE, 1200.0, SECOND_HOTKEY, MULTISIG
        ),
        event("2025-10-14T09:00:00", StakeAction.STAKE, 5.0, transfer_address=STRANGER),
        # Untracked hotkey is ignored entirely
        event(
            "2025-10-15T09:00:00",
            StakeAction.STAKE,
            9.0,
            "5FakeOtherHotkey11111",
            MULTISIG,
        ),
    ]

    lots = tracker._convert_delegations_to_alpha_lots(events)

    assert [(lot.source_type, lot.transfer_address) for lot in lots] == [
        (SourceType.CONTRACT, TEST_SMART_CONTRACT_SS58),
        (SourceType.CONTRACT, CONTRACTOR),
        (SourceType.CONTRACT, MULTISIG),
        (SourceType.TRANSFER_IN, STRANGER),
    ]
    assert lots[0].notes.startswith("Income from Smart contract")
    assert lots[1].notes.startswith("Income from Contractor")
    assert lots[2].notes.startswith("Income from OpCo multisig")
    assert all(lot.extrinsic_id for lot in lots)


def test_contract_income_fetches_every_hotkey(tracker):
    """process_contract_income queries inbound transfers on each tracked hotkey."""
    tracker.wallet_client = Mock()
    tracker.wallet_client.get_delegations.side_effect = lambda **kw: (
        [
            event(
                "2025-10-13T17:00:00",
                StakeAction.STAKE,
                1200.0,
                SECOND_HOTKEY,
                MULTISIG,
            )
        ]
        if kw["hotkey"] == SECOND_HOTKEY
        else [
            event(
                "2025-08-15T12:47:00",
                StakeAction.STAKE,
                600.0,
                transfer_address=CONTRACTOR,
            )
        ]
    )

    lots = tracker.process_contract_income(start_time=1, end_time=2)

    queried = {
        c.kwargs["hotkey"] for c in tracker.wallet_client.get_delegations.call_args_list
    }
    assert queried == {TEST_VALIDATOR_SS58, SECOND_HOTKEY}
    assert [lot.transfer_address for lot in lots] == [CONTRACTOR, MULTISIG]


# ---------------------------------------------------------------------------
# Disposals across hotkeys
# ---------------------------------------------------------------------------


def test_disposal_fetch_covers_every_hotkey(tracker):
    """Sales on the second hotkey must be seen, or their Kraken transfers can't be matched."""
    tracker.wallet_client = Mock()
    tracker.wallet_client.get_delegations.side_effect = lambda **kw: [
        event(
            (
                "2025-10-14T12:28:00"
                if kw["hotkey"] == SECOND_HOTKEY
                else "2025-09-14T23:13:00"
            ),
            StakeAction.UNSTAKE,
            100.0,
            kw["hotkey"],
        )
    ]
    tracker.wallet_client.get_transfers.return_value = []

    delegations, _ = tracker._fetch_disposal_events(1, 2)

    assert [d.hotkey for d in delegations] == [TEST_VALIDATOR_SS58, SECOND_HOTKEY]
    for c in tracker.wallet_client.get_delegations.call_args_list:
        assert c.kwargs["action"] == StakeAction.UNSTAKE


def test_unstake_moved_to_tracked_hotkey_is_not_an_expense(tracker):
    """Moving stake between our own hotkeys is not a disposal."""
    move = event(
        "2025-09-01T00:00:00", StakeAction.UNSTAKE, 10.0, transfer_address=SECOND_HOTKEY
    )
    expense = event(
        "2025-09-02T00:00:00", StakeAction.UNSTAKE, 10.0, transfer_address=STRANGER
    )

    events = tracker._create_disposal_events([move, expense], [])

    assert [e.event.transfer_address for e in events] == [STRANGER]


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


def _settings(**env):
    base = {
        "BROKER_SS58": "b",
        "VALIDATOR_SS58": TEST_VALIDATOR_SS58,
        "PAYOUT_COLDKEY_SS58": TEST_PAYOUT_COLDKEY_SS58,
        "SMART_CONTRACT_SS58": TEST_SMART_CONTRACT_SS58,
        "TRACKER_SHEET_ID": "s",
        "TRACKER_GOOGLE_CREDENTIALS": "c",
        # Typed str without Optional in TrackerSettings, so they must be present
        "MINER_HOTKEY_SS58": "m",
        "MINER_COLDKEY_SS58": "m",
        "PAYMENT_COLDKEY_SS58": "p",
        "MINING_TRACKER_SHEET_ID": "m",
        "PAYMENT_TRACKER_SHEET_ID": "p",
    }
    with patch.dict("os.environ", {**base, **env}, clear=True):
        return TrackerSettings(_env_file=None)


def test_config_defaults_to_validator_and_contract():
    settings = _settings()
    assert settings.contract_hotkeys == [TEST_VALIDATOR_SS58]
    assert settings.contract_income_sources == {
        TEST_SMART_CONTRACT_SS58: "Smart contract"
    }


def test_config_parses_hotkeys_and_income_sources():
    settings = _settings(
        CONTRACT_HOTKEYS_SS58=f" {SECOND_HOTKEY} , {TEST_VALIDATOR_SS58},",
        CONTRACT_INCOME_SOURCES=f'{{"{MULTISIG}": "OpCo multisig"}}',
    )
    assert settings.contract_hotkeys == [TEST_VALIDATOR_SS58, SECOND_HOTKEY]
    assert settings.contract_income_sources == {
        TEST_SMART_CONTRACT_SS58: "Smart contract",
        MULTISIG: "OpCo multisig",
    }


def test_incremental_run_does_not_duplicate_last_recorded_day(tracker):
    """Emission lots are dated at day start, so resuming must skip that day.

    Regression: the ledger's last lot (2025-06-16 00:00) put the next window
    inside 2025-06-16, which was computed and recorded a second time.
    """
    tracker.hotkeys = [TEST_VALIDATOR_SS58]
    tracker.alpha_lots = []
    day_start = 1750032000  # 2025-06-16T00:00:00Z
    tracker.last_staking_income_timestamp = day_start
    tracker.last_income_timestamp = day_start
    tracker.wallet_client = Mock()
    tracker.wallet_client.get_stake_balance_history.return_value = [
        balance("2025-06-15", 100.0),
        balance("2025-06-16", 100.5),  # already recorded
        balance("2025-06-17", 101.0),
    ]
    tracker.wallet_client.get_delegations.return_value = []

    lots = tracker.process_staking_emissions(end_time=day_start + 3 * 86400)

    assert emitted(lots) == {"2025-06-17": 0.5}


def test_move_day_is_priced_from_a_priced_event(tracker):
    """Mirrors 2026-05-23: stake moved off a hotkey, leaving it empty.

    The move itself has no price (amount/usd/alpha_price all 0); valuing the
    day's emissions from it gave $0. The earlier priced stake is used instead.
    """
    old = "5FakeOldValidator11111111111111111111111"
    balances = [balance("2025-05-22", 3818.0, old)]
    priced = event(
        "2025-05-23T11:35:00", StakeAction.STAKE, 44.0, old, TEST_SMART_CONTRACT_SS58
    )
    move = event(
        "2025-05-23T12:41:00", StakeAction.UNSTAKE, 3864.0, old, TEST_VALIDATOR_SS58
    )
    move.amount, move.usd, move.alpha_price_in_tao = 0, 0.0, 0.0

    lots = tracker._calculate_daily_emissions(balances, [priced, move], hotkey=old)

    assert emitted(lots) == {"2025-05-23": 2.0}  # 0 - 3818 - 44 + 3864
    assert lots[0].tao_equivalent == pytest.approx(2.0 * ALPHA_PRICE_TAO)
    assert lots[0].usd_fmv > 0


def test_unpriced_empty_day_falls_back_to_previous_snapshot(tracker):
    """With no priced event at all, the previous snapshot's ratio is used."""
    old = "5FakeOldValidator11111111111111111111111"
    balances = [balance("2025-05-22", 100.0, old)]
    move = event(
        "2025-05-23T12:41:00", StakeAction.UNSTAKE, 100.5, old, TEST_VALIDATOR_SS58
    )
    move.amount, move.usd, move.alpha_price_in_tao = 0, 0.0, 0.0

    lots = tracker._calculate_daily_emissions(balances, [move], hotkey=old)

    assert lots[0].tao_equivalent == pytest.approx(0.5 * ALPHA_PRICE_TAO, rel=1e-6)


# ---------------------------------------------------------------------------
# Fees
# ---------------------------------------------------------------------------


def test_unstake_fee_is_added_back_to_emissions(tracker):
    """The ALPHA swap fee leaves the position with the unstake; emissions
    must include it rather than net it away (2026-07-13 came out negative)."""
    balances = [balance("2025-07-12", 1624.4235), balance("2025-07-13", 1474.4740)]
    unstake = event("2025-07-13T11:53:00", StakeAction.UNSTAKE, 149.9245)
    unstake.fee = 75_546_000  # 0.0504% of the ALPHA sold

    lots = tracker._calculate_daily_emissions(
        balances, [unstake], hotkey=TEST_VALIDATOR_SS58
    )

    assert emitted(lots) == {"2025-07-13": 0.0505}


def test_unexplained_decrease_stops_the_run(tracker):
    """ALPHA leaving beyond unstakes + fees must not be silently dropped."""
    balances = [balance("2025-07-12", 100.0), balance("2025-07-13", 99.0)]

    with pytest.raises(ValueError, match="Unexplained ALPHA decrease"):
        tracker._calculate_daily_emissions(balances, [], hotkey=TEST_VALIDATOR_SS58)


def test_event_after_snapshot_counts_toward_next_day(tracker):
    """An unstake after the 23:59:48 snapshot is in the next day's balance."""
    balances = [
        balance("2025-07-12", 100.0),
        balance("2025-07-13", 100.1),  # snapshot at 23:59:48, before the unstake
        balance("2025-07-14", 50.2),
    ]
    late = event("2025-07-13T23:59:54", StakeAction.UNSTAKE, 50.0)

    lots = tracker._calculate_daily_emissions(
        balances, [late], hotkey=TEST_VALIDATOR_SS58
    )

    assert emitted(lots) == {"2025-07-13": 0.1, "2025-07-14": 0.1}


def test_sale_disposes_alpha_fee_at_fmv(tracker):
    """A sale consumes ALPHA sold + swap fee; the fee is valued at FMV."""
    from emissions_tracker.models import AlphaLot

    tracker.alpha_lots = [
        AlphaLot(
            lot_id="ALPHA-9001",
            timestamp=1,
            block_number=1,
            source_type=SourceType.STAKING,
            alpha_rao=200 * RAO,
            alpha_rao_remaining=200 * RAO,
            usd_fmv=2000.0,
            usd_per_alpha=10.0,
            tao_equivalent=0.0,
        )
    ]
    tracker.sales, tracker.tao_lots = [], []
    sale_event = event("2025-08-21T22:54:48", StakeAction.UNSTAKE, 100.0)
    sale_event.fee = int(0.0504 * RAO)

    sale, _ = tracker._create_alpha_sale(sale_event, {})

    assert sale.alpha_fee == pytest.approx(0.0504)
    assert sale.alpha_disposed == pytest.approx(100.0504)
    assert sale.alpha_fee_usd == pytest.approx(0.0504 * 15.0)
    assert sale.cost_basis == pytest.approx(100.0504 * 10.0)
    # amount realized = TAO proceeds + fee FMV, against basis of all ALPHA
    assert sale.realized_gain_loss == pytest.approx(
        sale.usd_proceeds + sale.alpha_fee_usd - sale.cost_basis
    )
    assert tracker.alpha_lots[0].alpha_rao_remaining == 200 * RAO - 100_050_400_000


def test_journal_posts_alpha_fee_and_balances(tracker):
    """The sale's ALPHA fee is a Blockchain Fees debit and the entry balances."""
    from emissions_tracker.journal import aggregate_monthly_journal_entries

    ts = 1755816888  # 2025-08-21
    sale_row = {
        "Timestamp": ts,
        "Sale ID": "SALE-1",
        "USD Proceeds": 1500.0,
        "Cost Basis": 1000.504,
        "Realized Gain/Loss": 1500.0 + 0.756 - 1000.504,
        "Gain Type": "Short-term",
        "Network Fee (USD)": 0.0,
        "Alpha Fee (USD)": 0.756,
    }
    entries, summary = aggregate_monthly_journal_entries(
        "2025-08",
        income_records=[],
        sales_records=[sale_row],
        expense_records=[],
        transfer_records=[],
        deposit_records=[],
        wave_config=tracker.wave_config,
        start_ts=ts - 1000,
        end_ts=ts + 1000,
    )

    debits = sum(float(e.debit or 0) for e in entries)
    credits = sum(float(e.credit or 0) for e in entries)
    assert debits == pytest.approx(credits)
    fee = [
        e for e in entries if e.account == tracker.wave_config.blockchain_fee_account
    ]
    assert fee and float(fee[0].debit) == pytest.approx(0.76)  # journal rounds to cents
    assert summary["sales_fees"] == pytest.approx(0.756)


def test_expense_pays_tao_transaction_fee(tracker):
    """A stake transfer's TAO tx fee consumes TAO lots and is journalized."""
    from emissions_tracker.models import AlphaLot, LotStatus, TaoLot

    tracker.alpha_lots = [
        AlphaLot(
            lot_id="ALPHA-9001",
            timestamp=1,
            block_number=1,
            source_type=SourceType.STAKING,
            alpha_rao=100 * RAO,
            alpha_rao_remaining=100 * RAO,
            usd_fmv=1000.0,
            usd_per_alpha=10.0,
            tao_equivalent=0.0,
        )
    ]
    tracker.tao_lots = [
        TaoLot(
            lot_id="TAO-9001",
            timestamp=1,
            block_number=1,
            source_sale_id="",
            rao=RAO,
            rao_remaining=RAO,
            usd_per_tao=300.0,
            usd_basis=300.0,
            status=LotStatus.OPEN,
        )
    ]
    payment = event(
        "2026-02-14T21:18:48", StakeAction.UNSTAKE, 53.0, transfer_address=STRANGER
    )
    tracker.wallet_client = Mock()
    tracker.wallet_client.get_extrinsic_fee.return_value = 59_857

    expense = tracker._create_expense(payment)

    tracker.wallet_client.get_extrinsic_fee.assert_called_once_with(
        payment.extrinsic_id
    )
    assert expense.network_fee_tao == pytest.approx(0.000059857)
    assert expense.fee_cost_basis_usd == pytest.approx(0.000059857 * 300.0)
    assert [c.lot_id for c in expense.tao_fee_consumed_lots] == ["TAO-9001"]
    assert tracker.tao_lots[0].rao_remaining == RAO - 59_857


def test_move_between_tracked_hotkeys_is_not_income(tracker):
    """Mirrors 2026-05-23: stake moved old validator -> current validator.

    Both legs are on tracked hotkeys; the inbound leg's counterparty is our own
    hotkey, so it must not become a TRANSFER_IN lot (that double-counted
    3,864 ALPHA). The outbound leg is likewise not an expense.
    """
    move_in = event(
        "2025-05-23T12:41:00",
        StakeAction.STAKE,
        3864.4,
        SECOND_HOTKEY,
        TEST_VALIDATOR_SS58,
    )
    move_out = event(
        "2025-05-23T12:41:00",
        StakeAction.UNSTAKE,
        3864.4,
        TEST_VALIDATOR_SS58,
        SECOND_HOTKEY,
    )

    assert tracker._convert_delegations_to_alpha_lots([move_in]) == []
    assert tracker._create_disposal_events([move_out], []) == []


def test_sheet_records_are_read_unformatted(tracker):
    """Formatted reads return ~10 significant digits and round RAO amounts."""
    worksheet = Mock()
    worksheet.get_all_records.return_value = []

    tracker._get_records_with_retry(worksheet)

    worksheet.get_all_records.assert_called_once_with(
        value_render_option="UNFORMATTED_VALUE"
    )
