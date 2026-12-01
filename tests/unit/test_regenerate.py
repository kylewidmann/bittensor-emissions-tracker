"""Regression tests for --regenerate behavior.

Verifies that regenerate_from properly clears data and resets counters,
including opening balance lots that have timestamps before start_time.
"""

from datetime import datetime, timezone
from unittest.mock import patch

import pytest


def test_regenerate_from_beginning_clears_everything(
    get_contract_tracker,
    seed_contract_sheets,
):
    """When regenerating from the same start_date used to create data,
    ALL lots (including opening balance lots) should be cleared and
    counters should reset to 1.

    This is the exact scenario: track-contract --start-date X --regenerate
    where X was the original start date.
    """
    start_date = datetime(2025, 11, 1, tzinfo=timezone.utc)
    end_date = datetime(2025, 11, 6, 23, 59, 59, tzinfo=timezone.utc)

    # Seed sheets with data starting from start_date (opening lot is day before)
    seed_contract_sheets(start_date, end_date)
    tracker = get_contract_tracker()

    start_time = int(start_date.timestamp())
    end_time = int(end_date.timestamp())

    # First run — populates sheets with lots/disposals
    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)

    lots_after_first = len(tracker.alpha_lots)
    tao_after_first = len(tracker.tao_lots)
    sales_after_first = len(tracker.sales)
    assert lots_after_first > 0, "First run should create lots"

    # Regenerate from the same start date — should clear EVERYTHING
    tracker.regenerate_from(start_time, end_time=end_time)

    assert (
        len(tracker.alpha_lots) == 0
    ), f"No ALPHA lots should survive full regeneration, got {len(tracker.alpha_lots)}"
    assert (
        len(tracker.tao_lots) == 0
    ), f"No TAO lots should survive full regeneration, got {len(tracker.tao_lots)}"
    assert (
        tracker.alpha_lot_counter == 1
    ), f"ALPHA counter should reset to 1, got {tracker.alpha_lot_counter}"
    assert (
        tracker.tao_lot_counter == 1
    ), f"TAO counter should reset to 1, got {tracker.tao_lot_counter}"
    assert (
        tracker.sale_counter == 1
    ), f"Sale counter should reset to 1, got {tracker.sale_counter}"

    # Re-create opening lots and run again
    tracker.create_opening_lots(start_time)
    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)

    # Second run should produce identical results
    assert (
        len(tracker.alpha_lots) == lots_after_first
    ), f"Second run lot count mismatch: {len(tracker.alpha_lots)} vs {lots_after_first}"
    assert (
        len(tracker.tao_lots) == tao_after_first
    ), f"Second run TAO lot count mismatch: {len(tracker.tao_lots)} vs {tao_after_first}"
    assert (
        len(tracker.sales) == sales_after_first
    ), f"Second run sale count mismatch: {len(tracker.sales)} vs {sales_after_first}"

    # No duplicate lot IDs
    alpha_ids = [lot.lot_id for lot in tracker.alpha_lots]
    assert len(alpha_ids) == len(set(alpha_ids)), "Duplicate ALPHA lot IDs found"
    tao_ids = [lot.lot_id for lot in tracker.tao_lots]
    assert len(tao_ids) == len(set(tao_ids)), "Duplicate TAO lot IDs found"


def test_frozen_until_timestamp(mock_tracker_settings):
    """frozen_until_timestamp is midnight UTC on the day AFTER frozen_through."""
    settings = mock_tracker_settings

    assert settings.frozen_until_timestamp is None

    settings.frozen_through = "2025-12-31"
    assert settings.frozen_until_timestamp == int(
        datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
    )


def test_regenerate_refused_before_freeze(
    get_contract_tracker,
    seed_contract_sheets,
):
    """regenerate_from must refuse a start_time on or before the freeze boundary
    so a filed tax year can never be altered."""
    start_date = datetime(2025, 11, 1, tzinfo=timezone.utc)
    end_date = datetime(2025, 11, 6, 23, 59, 59, tzinfo=timezone.utc)
    seed_contract_sheets(start_date, end_date)
    tracker = get_contract_tracker()

    # All of 2025 is filed/frozen.
    tracker.config.frozen_through = "2025-12-31"

    start_time = int(start_date.timestamp())
    lots_before = len(tracker.alpha_lots)

    with pytest.raises(ValueError, match="FROZEN_THROUGH"):
        tracker.regenerate_from(start_time, end_time=int(end_date.timestamp()))

    # Nothing should have been deleted — the guard fires before any mutation.
    assert len(tracker.alpha_lots) == lots_before


def test_regenerate_after_freeze_preserves_frozen_rows(
    get_contract_tracker,
    seed_contract_sheets,
):
    """Regenerating from after the freeze boundary is allowed, and rows in the
    frozen period are preserved rather than deleted or reset."""
    seed_date = datetime(2025, 10, 15, tzinfo=timezone.utc)
    start_date = datetime(2025, 11, 1, tzinfo=timezone.utc)
    end_date = datetime(2025, 11, 6, 23, 59, 59, tzinfo=timezone.utc)

    seed_contract_sheets(seed_date, end_date)
    tracker = get_contract_tracker()

    start_time = int(start_date.timestamp())
    end_time = int(end_date.timestamp())

    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)

    # Everything through Oct 31 is filed; the open period starts Nov 1.
    tracker.config.frozen_through = "2025-10-31"

    # start_time == frozen_until (Nov 1 00:00) — allowed (not strictly before).
    tracker.regenerate_from(start_time, end_time=end_time)

    # Pre-freeze (October) lots must survive.
    surviving = [l for l in tracker.alpha_lots if l.timestamp < start_time]
    assert surviving, "Frozen October lots should be preserved through regenerate"
    assert all(
        l.timestamp < start_time for l in tracker.alpha_lots
    ), "No post-freeze lots should remain after regenerating the open period"


def test_partial_regenerate_preserves_history(
    get_contract_tracker,
    seed_contract_sheets,
):
    """When regenerating from a date AFTER the initial seed date,
    lots before that date should survive and counters should continue
    from the surviving data."""
    seed_date = datetime(2025, 10, 15, tzinfo=timezone.utc)
    start_date = datetime(2025, 11, 1, tzinfo=timezone.utc)
    end_date = datetime(2025, 11, 6, 23, 59, 59, tzinfo=timezone.utc)

    # Seed with historical data from Oct 15 through Nov 6
    seed_contract_sheets(seed_date, end_date)
    tracker = get_contract_tracker()

    start_time = int(start_date.timestamp())
    end_time = int(end_date.timestamp())

    # First run — processes Nov 1 through Nov 6
    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)

    lots_after_first = len(tracker.alpha_lots)

    # Regenerate from Nov 1 — should preserve lots BEFORE Nov 1
    tracker.regenerate_from(start_time, end_time=end_time)

    surviving_lots = len(tracker.alpha_lots)
    assert surviving_lots > 0, "Partial regeneration should preserve historical lots"
    assert (
        surviving_lots < lots_after_first
    ), "Partial regeneration should have fewer lots than before"
    assert (
        tracker.alpha_lot_counter == surviving_lots + 1
    ), f"Counter should be {surviving_lots + 1}, got {tracker.alpha_lot_counter}"

    # Run again from Nov 1 — should produce same total as first run
    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)

    assert len(tracker.alpha_lots) == lots_after_first, (
        f"After partial regenerate + run, lot count should match first run: "
        f"{len(tracker.alpha_lots)} vs {lots_after_first}"
    )

    # No duplicate lot IDs
    alpha_ids = [lot.lot_id for lot in tracker.alpha_lots]
    assert len(alpha_ids) == len(set(alpha_ids)), "Duplicate ALPHA lot IDs found"


def test_regenerate_with_frozen_carryover_is_idempotent(
    get_contract_tracker,
    seed_contract_sheets,
):
    """Regenerating the open period must reproduce the same disposals.

    Regression: frozen carryover lots kept the consumption of the deleted
    disposals (they were skipped by the reset), so re-running consumed them a
    second time; unfrozen lots were reset to full, undoing earlier disposals.
    """
    seed_date = datetime(2025, 10, 15, tzinfo=timezone.utc)
    start_date = datetime(2025, 11, 1, tzinfo=timezone.utc)
    end_date = datetime(2025, 11, 6, 23, 59, 59, tzinfo=timezone.utc)
    seed_contract_sheets(seed_date, end_date)
    tracker = get_contract_tracker()
    start_time, end_time = int(start_date.timestamp()), int(end_date.timestamp())

    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)

    def snapshot(t):
        return (
            [(s.alpha_disposed, round(s.cost_basis, 6)) for s in t.sales],
            [(x.tao_amount, round(x.cost_basis, 6)) for x in t.transfers],
            # By amount, not ID: the fixture seeds open-period lots in an older
            # format (snapshot-time stamps, blank notes) so IDs are reordered.
            sorted((lot.alpha_rao, lot.alpha_rao_remaining) for lot in t.alpha_lots),
            sorted((lot.rao, lot.rao_remaining) for lot in t.tao_lots),
        )

    first = snapshot(tracker)
    assert first[0], "fixture should produce sales in the open period"

    tracker.config.frozen_through = "2025-10-31"
    tracker.regenerate_from(start_time, end_time=end_time)

    # Every surviving lot is back to its state before the open period
    carry = [lot for lot in tracker.alpha_lots if lot.timestamp < start_time]
    assert carry and all(lot.alpha_rao_remaining == lot.alpha_rao for lot in carry)

    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)

    assert snapshot(tracker) == first


def test_regenerate_keeps_hand_entered_categories(
    get_contract_tracker,
    seed_contract_sheets,
):
    """Categories can't be re-derived from the chain; regenerate must carry them.

    Regression: rerunning 2026 recreated a hosting expense with a blank
    Category, which blocks journal generation.
    """
    seed_date = datetime(2025, 10, 15, tzinfo=timezone.utc)
    start_date = datetime(2025, 11, 1, tzinfo=timezone.utc)
    end_date = datetime(2025, 11, 30, 23, 59, 59, tzinfo=timezone.utc)
    seed_contract_sheets(seed_date, end_date)
    tracker = get_contract_tracker()
    start_time, end_time = int(start_date.timestamp()), int(end_date.timestamp())

    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)
    in_period = [e for e in tracker.expenses if e.timestamp >= start_time]
    assert in_period, "fixture should produce an expense in the regenerated period"
    for expense in in_period:
        expense.category = "Computer - Hosting"
    tracker.write_all_data_to_sheets()

    tracker.regenerate_from(start_time, end_time=end_time)
    with patch("time.time", return_value=end_time):
        tracker.run(start_time=start_time, end_time=end_time)

    redone = [e for e in tracker.expenses if e.timestamp >= start_time]
    assert [e.category for e in redone] == ["Computer - Hosting"] * len(in_period)


def test_resume_points_never_fall_inside_the_frozen_period(contract_tracker):
    """Regression: a ledger whose last sale was in November resumed disposals
    there and re-recorded a filed-year transfer."""
    contract_tracker.config.frozen_through = "2025-12-31"
    frozen_until = contract_tracker.config.frozen_until_timestamp
    contract_tracker.last_disposal_timestamp = frozen_until - 50 * 86400
    contract_tracker.last_staking_income_timestamp = frozen_until + 86400

    contract_tracker._clamp_resume_points_to_freeze()

    assert contract_tracker.last_disposal_timestamp == frozen_until - 1
    assert contract_tracker.last_staking_income_timestamp == frozen_until + 86400
