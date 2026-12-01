import time
from abc import abstractmethod
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, List, Optional, Tuple

import backoff

from emissions_tracker.clients.price import PriceClient
from emissions_tracker.clients.wallet import WalletClientInterface
from emissions_tracker.config import TrackerSettings, WaveAccountSettings
from emissions_tracker.exceptions import DuplicateExtrinsicError, PriceNotAvailableError
from emissions_tracker.models import (
    AlphaLot,
    AlphaLotConsumption,
    AlphaSale,
    CostBasisMethod,
    DisposalEvent,
    DisposalType,
    GainType,
    LotStatus,
    SourceType,
    StakeAction,
    TaoLot,
    TaoLotConsumption,
    TaoStatsDelegation,
    TaoStatsStakeBalance,
    TaoStatsTransfer,
    TaoTransfer,
)
from emissions_tracker.utils import col_idx_to_letter


def _row_ts(row: list, ts_idx: int) -> int:
    """Extract a timestamp integer from a raw row value list."""
    try:
        return int(row[ts_idx])
    except (IndexError, ValueError, TypeError):
        return 0


SECONDS_PER_DAY = 86400
RAO_PER_TAO = 10**9

# Upper bound on a single day's emissions as a fraction of the closing balance,
# applied only to days following an inferred empty position. Real daily
# emissions are ~0.1%; anything above this means a snapshot is missing rather
# than the position actually having been empty.
MAX_EMISSION_FRACTION_AFTER_EMPTY = 0.01


def _day_offset(day: str, days: int) -> str:
    """Shift a 'YYYY-MM-DD' string by ``days``."""
    return (
        datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        + timedelta(days=days)
    ).strftime("%Y-%m-%d")


def _empty_position_snapshot(
    day: str, hotkey: str, coldkey: str, netuid: int, block_number: int
) -> TaoStatsStakeBalance:
    """Zero-balance end-of-day snapshot for a day TaoStats has no row for."""
    return TaoStatsStakeBalance(
        block_number=block_number,
        timestamp=f"{day}T23:59:59Z",
        hotkey_name="",
        hotkey=hotkey,
        coldkey=coldkey,
        netuid=netuid,
        balance="0",
        balance_as_tao="0",
    )


def _fill_empty_position_days(
    balances_by_day: dict[str, TaoStatsStakeBalance],
    delegations_by_day: dict[str, list[TaoStatsDelegation]],
    hotkey: str,
    coldkey: str,
    netuid: int,
) -> set[str]:
    """Insert zero snapshots for days the position was empty. Mutates the dict.

    TaoStats only records a daily snapshot while a position holds a balance at
    end of day, so a position that is opened or closed leaves no row for its
    empty days. Two cases are inferred:

    - A day with stake events but no snapshot: the position was emptied by
      end of day (e.g. a full unstake, or staked and unstaked the same day).
    - The day before a position's first snapshot, when that first day has a
      stake: the position opened from zero.

    Returns the set of days that were filled in.
    """
    filled: set[str] = set()
    for day, events in delegations_by_day.items():
        if day not in balances_by_day:
            block = max(e.block_number for e in events)
            balances_by_day[day] = _empty_position_snapshot(
                day, hotkey, coldkey, netuid, block
            )
            filled.add(day)

    if balances_by_day:
        first_day = min(balances_by_day)
        opened = any(
            e.action == StakeAction.STAKE for e in delegations_by_day.get(first_day, [])
        )
        if opened:
            prev_day = _day_offset(first_day, -1)
            balances_by_day[prev_day] = _empty_position_snapshot(
                prev_day,
                hotkey,
                coldkey,
                netuid,
                balances_by_day[first_day].block_number,
            )
            filled.add(prev_day)

    return filled


def _is_rate_limit_error(e: Exception) -> bool:
    """Check if an exception is a Google Sheets rate limit error."""
    error_str = str(e)
    error_type = type(e).__name__
    return (
        "429" in error_str or "Quota exceeded" in error_str or "APIError" in error_type
    )


class BittensorTracker:
    # Set by each subclass's _initialize(); declared here so shared logic is typed.
    config: TrackerSettings
    wave_config: WaveAccountSettings
    coldkey_ss58: str
    hotkey_ss58: str
    brokerage_ss58: str
    subnet_id: int
    alpha_lots: List[AlphaLot]
    tao_lots: List[TaoLot]
    sales: List[AlphaSale]
    transfers: List[TaoTransfer]
    last_staking_income_timestamp: int
    last_income_timestamp: int
    last_disposal_timestamp: int
    _next_alpha_lot_id: Callable[[], str]
    _next_tao_lot_id: Callable[[], str]
    _next_sale_id: Callable[[], str]
    _next_transfer_id: Callable[[], str]

    def __init__(
        self,
        wallet_client: WalletClientInterface,
        price_client: PriceClient,
    ):
        self.wallet_client = wallet_client
        self.price_client = price_client
        self._initialize()

    @abstractmethod
    def _initialize(self): ...

    @abstractmethod
    def run(self, start_time: int, end_time: Optional[int] = None): ...

    def _emission_source(self, hotkey: str, default: SourceType) -> SourceType:
        """Source type for emissions earned on ``hotkey`` (subclasses refine)."""
        return default

    def _incentive_hotkeys(self) -> List[str]:
        """Hotkeys whose position grows without stake events (a miner's own
        incentive). The empty-position plausibility guard doesn't apply."""
        return []

    def _tracked_hotkeys(self) -> List[str]:
        """Hotkeys whose positions this ledger tracks.

        Subclasses that stake on several hotkeys set ``self.hotkeys``; otherwise
        the single ``hotkey_ss58`` is used. ALPHA on one subnet is the same asset
        on every hotkey, so all tracked positions share one pool of lots.
        """
        hotkeys = getattr(self, "hotkeys", None)
        if hotkeys:
            return list(hotkeys)
        hotkey = getattr(self, "hotkey_ss58", "")
        return [hotkey] if hotkey else []

    @staticmethod
    def _resolve_time_window(
        label: str,
        last_timestamp: int,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
    ) -> Tuple[Optional[int], Optional[int]]:
        """Determine the (start_time, end_time) timestamps for a processing window.

        Args:
            label: Description of what's being processed (for error messages)
            last_timestamp: Last processed timestamp from sheet state
            start_time: Explicit start time (overrides last_timestamp if provided)
            end_time: Explicit end time (defaults to now if not provided)

        Returns:
            Tuple of (start_time, end_time) as Unix timestamps, or (None, None) if
            the requested range has already been fully processed

        Raises:
            ValueError: If no start_time provided and no last_timestamp exists
        """
        # End time defaults to now
        resolved_end = end_time if end_time is not None else int(time.time())

        # If explicit start_time provided, check if range overlaps with already processed data
        if start_time is not None:
            # If we've already processed data up to or past the requested end time, skip entirely
            if last_timestamp >= resolved_end:
                return None, None

            # If last_timestamp is within the requested range, continue from there
            if last_timestamp >= start_time:
                return last_timestamp + 1, resolved_end

            # Otherwise use the explicit start_time
            return start_time, resolved_end

        # Otherwise, continue from last processed timestamp
        if last_timestamp > 0:
            return last_timestamp + 1, resolved_end

        raise ValueError(
            f"No previous {label} timestamp found; please provide --start-date to seed the tracker."
        )

    # -------------------------------------------------------------------------
    # Sheet Operations (with retry logic for rate limiting)
    # -------------------------------------------------------------------------

    @backoff.on_exception(
        backoff.expo,
        Exception,
        max_tries=5,
        max_time=180,
        base=10,
        factor=5,
        giveup=lambda e: not _is_rate_limit_error(e),
        on_backoff=lambda details: print(
            f"  Warning: opening sheet failed (attempt {details['tries']}), retrying in {details['wait']:.1f}s..."
        ),
    )
    def _open_sheet_with_retry(self, sheet_id: str):
        """Open a Google Sheet by ID with retry logic for rate limiting."""
        return self.sheets_client.open_by_key(sheet_id)

    @backoff.on_exception(
        backoff.expo,
        Exception,
        max_tries=5,
        max_time=180,
        base=10,
        factor=5,
        giveup=lambda e: not _is_rate_limit_error(e),
        on_backoff=lambda details: print(
            f"  Warning: get records failed (attempt {details['tries']}), retrying in {details['wait']:.1f}s..."
        ),
    )
    def _get_records_with_retry(self, worksheet):
        """Get all records from a worksheet with retry logic for rate limiting.

        Reads unformatted values: the default (formatted) read returns what the
        sheet displays, ~10 significant digits, which silently rounds ALPHA/TAO
        quantities by up to hundreds of RAO and lot USD bases on reload.
        """
        return worksheet.get_all_records(value_render_option="UNFORMATTED_VALUE")

    @backoff.on_exception(
        backoff.expo,
        Exception,
        max_tries=5,
        max_time=180,
        base=10,
        factor=5,
        giveup=lambda e: not _is_rate_limit_error(e),
        on_backoff=lambda details: print(
            f"  Warning: append rows failed (attempt {details['tries']}), retrying in {details['wait']:.1f}s..."
        ),
    )
    def _append_rows_with_retry(self, worksheet, rows: List[List[Any]]):
        """Append rows to a worksheet with retry logic for rate limiting."""
        worksheet.append_rows(rows, value_input_option="RAW")

    def _sort_sheet_by_timestamp(
        self, worksheet, timestamp_col: int, label: str, range_str: str = "A2:Z"
    ):
        """Sort a worksheet by a timestamp column (ascending) excluding header row."""
        try:
            worksheet.sort((timestamp_col, "asc"), range=range_str)
        except Exception as e:
            print(f"  Warning: Could not sort {label} sheet: {e}")

    # -------------------------------------------------------------------------
    # Regenerate helpers (shared by ContractTracker and MiningTracker)
    # -------------------------------------------------------------------------

    def _replace_sheet_data(
        self,
        worksheet,
        keep_rows: list,
        total: int,
        deleted: int,
        label: str,
        reason: str,
    ) -> int:
        """Clear a sheet and rewrite it with only the filtered rows.

        Args:
            worksheet: The gspread worksheet.
            keep_rows: Data rows to keep (headers excluded).
            total: Row count before filtering.
            deleted: Number of rows removed.
            label: Sheet name for logging.
            reason: Filter description for the log message.

        Returns:
            Number of rows deleted.
        """
        if deleted == 0:
            return 0

        headers = worksheet.row_values(1)
        worksheet.clear()
        if keep_rows:
            worksheet.update("A1", [headers] + keep_rows)
        else:
            worksheet.update("A1", [headers])
        print(f"  ✓ Cleared {deleted} {label.lower()} rows ({reason})")
        return deleted

    def _filter_with_freeze(self, data_rows, ts_idx, should_delete, label) -> list:
        """Return rows to keep: those that don't match ``should_delete``, plus any
        row in a frozen (filed) period, which is always protected.

        ``should_delete`` is a predicate over a row's integer timestamp. When
        ``FROZEN_THROUGH`` is set, rows on or before the freeze boundary are kept
        even if they match the deletion predicate, so filed data can never be
        removed regardless of which caller invoked the deletion.
        """
        frozen_until = self.config.frozen_until_timestamp
        keep = []
        protected = 0
        for row in data_rows:
            ts = _row_ts(row, ts_idx)
            if not should_delete(ts):
                keep.append(row)
                continue
            if frozen_until is not None and ts < frozen_until:
                protected += 1
                keep.append(row)
        if protected:
            print(
                f"  🔒 Kept {protected} frozen {label.lower()} row(s) "
                f"on/before FROZEN_THROUGH={self.config.frozen_through}"
            )
        return keep

    def _delete_sheet_rows_where_timestamp_gte(
        self, worksheet, timestamp_col: str, min_timestamp: int, label: str
    ) -> int:
        """Delete rows where record[timestamp_col] >= min_timestamp. Returns count deleted."""
        try:
            all_values = worksheet.get_all_values()
        except Exception as e:
            print(f"  Warning: Could not read {label} sheet: {e}")
            return 0
        if len(all_values) <= 1:
            return 0
        headers = all_values[0]
        try:
            ts_idx = headers.index(timestamp_col)
        except ValueError:
            print(f"  Warning: Column '{timestamp_col}' not found in {label}")
            return 0
        data_rows = all_values[1:]
        keep = self._filter_with_freeze(
            data_rows, ts_idx, lambda ts: ts >= min_timestamp, label
        )
        deleted = len(data_rows) - len(keep)
        return self._replace_sheet_data(
            worksheet,
            keep,
            len(data_rows),
            deleted,
            label,
            f"timestamp >= {min_timestamp}",
        )

    def _delete_sheet_rows_where_timestamp_between(
        self, worksheet, timestamp_col: str, min_ts: int, max_ts: int, label: str
    ) -> int:
        """Delete rows where min_ts <= record[timestamp_col] <= max_ts. Returns count deleted."""
        try:
            all_values = worksheet.get_all_values()
        except Exception as e:
            print(f"  Warning: Could not read {label} sheet: {e}")
            return 0
        if len(all_values) <= 1:
            return 0
        headers = all_values[0]
        try:
            ts_idx = headers.index(timestamp_col)
        except ValueError:
            print(f"  Warning: Column '{timestamp_col}' not found in {label}")
            return 0
        data_rows = all_values[1:]
        keep = self._filter_with_freeze(
            data_rows, ts_idx, lambda ts: min_ts <= ts <= max_ts, label
        )
        deleted = len(data_rows) - len(keep)
        return self._replace_sheet_data(
            worksheet, keep, len(data_rows), deleted, label, "timestamp in range"
        )

    def _delete_sheet_rows_where_timestamp_gt(
        self, worksheet, timestamp_col: str, max_timestamp: int, label: str
    ) -> int:
        """Delete rows where record[timestamp_col] > max_timestamp. Returns count deleted."""
        try:
            all_values = worksheet.get_all_values()
        except Exception as e:
            print(f"  Warning: Could not read {label} sheet: {e}")
            return 0
        if len(all_values) <= 1:
            return 0
        headers = all_values[0]
        try:
            ts_idx = headers.index(timestamp_col)
        except ValueError:
            print(f"  Warning: Column '{timestamp_col}' not found in {label}")
            return 0
        data_rows = all_values[1:]
        keep = self._filter_with_freeze(
            data_rows, ts_idx, lambda ts: ts > max_timestamp, label
        )
        deleted = len(data_rows) - len(keep)
        return self._replace_sheet_data(
            worksheet,
            keep,
            len(data_rows),
            deleted,
            label,
            f"timestamp > {max_timestamp}",
        )

    @staticmethod
    def _status_for(remaining: int, original: int) -> LotStatus:
        if remaining == 0:
            return LotStatus.CLOSED
        return LotStatus.OPEN if remaining == original else LotStatus.PARTIAL

    def _restore_surviving_lot_balances(self) -> Tuple[List[AlphaLot], List[TaoLot]]:
        """Recompute each surviving lot's remaining from the surviving disposals.

        After a regenerate deletes disposals on/after the start date, a
        surviving lot's remaining must equal its original amount minus what the
        surviving (earlier) disposals consumed, as recorded in their consumed-lot
        columns. Resetting to "full" would undo those earlier disposals, and
        leaving it untouched would keep consumption by the deleted ones (which
        then get re-consumed). Filed lots are restored the same way: the result
        is exactly their state at the freeze, derived only from filed records.

        Returns the ALPHA and TAO lots whose remaining/status changed.
        """
        alpha_used: defaultdict[str, int] = defaultdict(int)
        for disposal in [*self.sales, *getattr(self, "expenses", [])]:
            for c in disposal.consumed_lots:
                alpha_used[c.lot_id] += round(c.alpha_consumed * RAO_PER_TAO)

        tao_used: defaultdict[str, int] = defaultdict(int)
        for transfer in self.transfers:
            for t in transfer.consumed_tao_lots:
                tao_used[t.lot_id] += round(t.tao_consumed * RAO_PER_TAO)
        for expense in getattr(self, "expenses", []):
            for t in expense.tao_fee_consumed_lots:
                tao_used[t.lot_id] += round(t.tao_consumed * RAO_PER_TAO)

        changed_alpha: List[AlphaLot] = []
        for lot in self.alpha_lots:
            remaining = lot.alpha_rao - alpha_used.pop(lot.lot_id, 0)
            if remaining < 0:
                raise ValueError(
                    f"Surviving disposals consume more than ALPHA lot {lot.lot_id} holds"
                )
            status = self._status_for(remaining, lot.alpha_rao)
            if (remaining, status) != (lot.alpha_rao_remaining, lot.status):
                lot.alpha_rao_remaining, lot.status = remaining, status
                changed_alpha.append(lot)

        changed_tao: List[TaoLot] = []
        for tao_lot in self.tao_lots:
            remaining = tao_lot.rao - tao_used.pop(tao_lot.lot_id, 0)
            if remaining < 0:
                raise ValueError(
                    f"Surviving disposals consume more than TAO lot {tao_lot.lot_id} holds"
                )
            status = self._status_for(remaining, tao_lot.rao)
            if (remaining, status) != (tao_lot.rao_remaining, tao_lot.status):
                tao_lot.rao_remaining, tao_lot.status = remaining, status
                changed_tao.append(tao_lot)

        orphans = sorted(k for k, v in {**alpha_used, **tao_used}.items() if v)
        if orphans:
            raise ValueError(
                f"Surviving disposals reference lots that no longer exist: {orphans[:5]}"
            )
        return changed_alpha, changed_tao

    def _write_lot_balances(
        self, worksheet, lots: list, id_header: str, remaining_header: str, headers
    ) -> int:
        """Write remaining/status for the given lots to their rows on a sheet."""
        by_id = {lot.lot_id: lot for lot in lots}
        if not by_id:
            return 0
        rao_col = col_idx_to_letter(remaining_header, headers)
        status_col = col_idx_to_letter("Status", headers)
        remaining_attr = (
            "alpha_rao_remaining" if hasattr(lots[0], "alpha_rao") else "rao_remaining"
        )
        updates = []
        for idx, rec in enumerate(self._get_records_with_retry(worksheet), start=2):
            lot = by_id.get(str(rec.get(id_header, "")))
            if lot is None:
                continue
            updates.append(
                {"range": f"{rao_col}{idx}", "values": [[getattr(lot, remaining_attr)]]}
            )
            updates.append(
                {"range": f"{status_col}{idx}", "values": [[lot.status.value]]}
            )
        if updates:
            worksheet.batch_update(updates, value_input_option="RAW")
        return len(updates) // 2

    @abstractmethod
    def _get_regen_disposal_sheets(self) -> List[Tuple[Any, str, str]]:
        """Return list of (worksheet, label, timestamp_column_name) for disposal sheets to clear from start_time."""
        ...

    @abstractmethod
    def _get_regen_income_sheets(self) -> List[Tuple[Any, str]]:
        """Return (worksheet, label) pairs for ALPHA income sheets to clear from start_time."""
        ...

    @abstractmethod
    def _reset_regen_timestamps(self, start_time: int) -> None:
        """Set last_* timestamps to start_time - 1 so processing resumes from start_time."""
        ...

    def regenerate_from(self, start_time: int, end_time: Optional[int] = None) -> None:
        """Delete all data from ``start_time`` onward and reload in-memory state.

        Opening-balance lots are always stamped at ``start_time - 1``, so
        using ``start_time - 1`` as the lot-deletion threshold catches them
        without affecting any earlier historical data.

        1. Delete income/TAO lots >= ``start_time - 1``.
        2. Delete disposal/deposit rows >= ``start_time``.
        3. If ``end_time`` given, also delete income/TAO lots past it.
        4. Reset surviving lots to full remaining.
        5. Reload in-memory data and counters from the now-pruned sheets.
        """
        frozen_until = self.config.frozen_until_timestamp
        if frozen_until is not None and start_time < frozen_until:
            raise ValueError(
                f"Refusing to regenerate from "
                f"{datetime.fromtimestamp(start_time, tz=timezone.utc).date()}: "
                f"FROZEN_THROUGH={self.config.frozen_through} marks all data on or "
                f"before that date as filed and immutable. Regenerate from "
                f"{datetime.fromtimestamp(frozen_until, tz=timezone.utc).date()} "
                f"or later, or clear FROZEN_THROUGH if the filing was withdrawn."
            )

        resolved_end = end_time if end_time is not None else int(time.time())
        print(
            f"\n⚠️  Regenerating from {datetime.fromtimestamp(start_time, tz=timezone.utc).date()} "
            f"to {datetime.fromtimestamp(resolved_end, tz=timezone.utc).date()}..."
        )

        # start_time - 1 catches the opening-balance lot (always at start_time - 1)
        lot_threshold = start_time - 1

        # Categories are entered by hand and can't be re-derived from the chain;
        # remember them so the recreated rows get them back.
        self._carried_categories = self._categories_from(start_time)

        # Delete income lots >= lot_threshold
        for income_ws, label in self._get_regen_income_sheets():
            self._delete_sheet_rows_where_timestamp_gte(
                income_ws, "Timestamp", lot_threshold, label
            )

        # Delete TAO lots >= lot_threshold
        self._delete_sheet_rows_where_timestamp_gte(
            self.tao_lots_sheet, "Timestamp", lot_threshold, self.tao_lots_sheet.title
        )

        # Delete disposal/deposit rows >= start_time
        for worksheet, label, ts_col in self._get_regen_disposal_sheets():
            self._delete_sheet_rows_where_timestamp_gte(
                worksheet, ts_col, start_time, label
            )

        # If end_date given, also delete lots past it
        if end_time is not None:
            for income_ws, label in self._get_regen_income_sheets():
                self._delete_sheet_rows_where_timestamp_gt(
                    income_ws, "Timestamp", end_time, label
                )
            self._delete_sheet_rows_where_timestamp_gt(
                self.tao_lots_sheet, "Timestamp", end_time, self.tao_lots_sheet.title
            )

        # Reload what survived, then rebuild each surviving lot's remaining
        # from the surviving disposals and persist only what changed.
        self._reload_after_regenerate()
        changed_alpha, changed_tao = self._restore_surviving_lot_balances()
        alpha_written = 0
        for income_ws, _ in self._get_regen_income_sheets():
            alpha_written += self._write_lot_balances(
                income_ws,
                changed_alpha,
                "Lot ID",
                "Alpha RAO Remaining",
                AlphaLot.sheet_headers(),
            )
        tao_written = self._write_lot_balances(
            self.tao_lots_sheet,
            changed_tao,
            "TAO Lot ID",
            "TAO RAO Remaining",
            TaoLot.sheet_headers(),
        )
        if alpha_written or tao_written:
            print(
                f"  ✓ Restored {alpha_written} ALPHA and {tao_written} TAO lot balances "
                "from surviving disposals"
            )

        self._reset_regen_timestamps(start_time)
        self._clamp_resume_points_to_freeze()

        print("✓ Regenerate complete\n")

    @staticmethod
    def _check_uncategorized_transfers_out(
        transfer_records: List[dict], start_ts: int, end_ts: int, period_name: str
    ) -> None:
        """Refuse to journal TAO sent somewhere other than the brokerage until
        it has a Category (the account its value is debited to)."""
        missing = [
            r
            for r in transfer_records
            if start_ts <= int(r.get("Timestamp") or 0) < end_ts
            and str(r.get("To Address") or "").strip()
            and not str(r.get("Category") or "").strip()
        ]
        if missing:
            for r in missing:
                print(
                    f"  - {r.get('Transfer ID')} ({r.get('Date')}): "
                    f"{r.get('TAO Amount')} TAO to {str(r.get('To Address'))[:8]}..."
                )
            raise ValueError(
                f"Cannot generate journal entries for {period_name}: "
                f"{len(missing)} uncategorized TAO transfer(s). Fill in the "
                "Category column in the TAO Transfers sheet."
            )

    @staticmethod
    def _check_uncategorized_transfers_in_income(
        income_records: List[dict], start_ts: int, end_ts: int, period_name: str
    ) -> None:
        """Refuse to journal inbound ALPHA from an unknown sender until it has a
        Category (income account, equity, etc.); it would otherwise be skipped."""
        missing = [
            r
            for r in income_records
            if start_ts <= int(r.get("Timestamp") or 0) < end_ts
            and r.get("Source Type") == SourceType.TRANSFER_IN.value
            and not str(r.get("Category") or "").strip()
        ]
        if missing:
            for r in missing:
                print(
                    f"  - {r.get('Lot ID')} ({r.get('Date')}): "
                    f"{r.get('Alpha Quantity')} ALPHA from {str(r.get('Transfer Address'))[:8]}..."
                )
            raise ValueError(
                f"Cannot generate journal entries for {period_name}: "
                f"{len(missing)} uncategorized ALPHA transfer(s) in. Fill in the "
                "Category column on those Income rows."
            )

    def _clamp_resume_points_to_freeze(self) -> None:
        """Never resume processing inside the filed (frozen) period.

        Resume points are derived from the newest record of each kind; when a
        ledger's last record of some kind is well before the freeze boundary
        (e.g. one sale in November), processing would otherwise restart in the
        filed year and record events there.
        """
        frozen_until = self.config.frozen_until_timestamp
        if frozen_until is None:
            return
        for name, value in list(vars(self).items()):
            if (
                name.startswith("last_")
                and name.endswith("_timestamp")
                and isinstance(value, int)
                and value < frozen_until - 1
            ):
                setattr(self, name, frozen_until - 1)

    def _categorized_items(self) -> list:
        """In-memory records that carry a hand-entered Category."""
        return [
            *self.alpha_lots,
            *getattr(self, "expenses", []),
            *getattr(self, "deposits", []),
            *self.transfers,
        ]

    def _categories_from(self, start_time: int) -> dict:
        """Map extrinsic id -> category for categorized records at/after start_time."""
        return {
            item.extrinsic_id: item.category
            for item in self._categorized_items()
            if item.timestamp >= start_time - 1
            and getattr(item, "category", "")
            and getattr(item, "extrinsic_id", "")
        }

    def _apply_carried_categories(self) -> int:
        """Restore categories captured by regenerate onto recreated records."""
        carried = getattr(self, "_carried_categories", {})
        applied = 0
        for item in self._categorized_items():
            category = carried.get(getattr(item, "extrinsic_id", "") or "")
            if category and not getattr(item, "category", ""):
                item.category = category
                applied += 1
        if applied:
            print(f"  ✓ Restored {applied} hand-entered categories")
        return applied

    def _reload_after_regenerate(self):
        """Reload in-memory data and counters from sheets after regeneration."""
        self.alpha_lots.clear()
        self.tao_lots.clear()
        self.sales.clear()
        if hasattr(self, "expenses"):
            self.expenses.clear()
        if hasattr(self, "deposits"):
            self.deposits.clear()
        self.transfers.clear()
        if hasattr(self, "transfers_in"):
            self.transfers_in.clear()
        self._load_all_data_from_sheets()
        self._load_state()
        self._clamp_resume_points_to_freeze()
        self._load_counters()
        print("  ✓ Reloaded state from sheets")

    # -------------------------------------------------------------------------
    # Lot Consumption (FIFO/HIFO strategies)
    # -------------------------------------------------------------------------

    def _consume_alpha_lots(
        self, amount_rao: int, timestamp: int
    ) -> tuple[list[AlphaLotConsumption], float]:
        """Consume ALPHA lots according to configured strategy.

        Args:
            amount_rao: Amount to consume in RAO
            timestamp: Timestamp of the consumption event
        Returns:
            Tuple of (consumed_lots list, total_basis_consumed)
        """
        # Sort lots by strategy
        if self.config.lot_strategy == CostBasisMethod.FIFO:
            # First In First Out - oldest first
            sorted_lots = sorted(self.alpha_lots, key=lambda x: x.timestamp)
        else:  # HIFO
            # Highest In First Out - highest basis first
            sorted_lots = sorted(
                self.alpha_lots, key=lambda x: x.usd_per_alpha, reverse=True
            )

        available_lots = [
            l
            for l in sorted_lots
            if l.alpha_rao_remaining > 0 and l.timestamp <= timestamp
        ]

        consumed_lots = []
        total_basis = 0.0
        remaining_needed = amount_rao

        for lot in available_lots:
            if remaining_needed <= 0:
                break

            if lot.alpha_rao_remaining <= 0:
                continue

            # Consume from this lot
            consume_amount = min(lot.alpha_rao_remaining, remaining_needed)
            consume_alpha = consume_amount / RAO_PER_TAO

            # Calculate pro-rata basis
            basis_consumed = (consume_amount / lot.alpha_rao) * lot.usd_fmv

            consumed_lots.append(
                AlphaLotConsumption(
                    lot_id=lot.lot_id,
                    alpha_consumed=consume_alpha,
                    cost_basis_consumed=basis_consumed,
                    acquisition_timestamp=lot.timestamp,
                )
            )

            # Update lot remaining
            lot.alpha_rao_remaining -= consume_amount
            if lot.alpha_rao_remaining == 0:
                lot.status = LotStatus.CLOSED
            else:
                lot.status = LotStatus.PARTIAL

            total_basis += basis_consumed
            remaining_needed -= consume_amount

        if remaining_needed > 0:
            raise ValueError(
                f"Insufficient ALPHA lots to consume {amount_rao / RAO_PER_TAO:.4f} ALPHA at timestamp {timestamp}. "
                f"Shortfall of {remaining_needed / RAO_PER_TAO:.4f} ALPHA. "
                f"Available lots (acquired before disposal): {len(available_lots)}. "
                f"Total lots: {len(self.alpha_lots)}. "
                f"Lots with remaining balance: {len([l for l in self.alpha_lots if l.alpha_rao_remaining > 0])}."
            )

        return consumed_lots, total_basis

    def _consume_tao_lots(
        self, amount_rao: int, disposal_timestamp: int
    ) -> tuple[list[TaoLotConsumption], float]:
        """Consume TAO lots according to configured strategy.

        Args:
            amount_rao: Amount to consume in RAO
            disposal_timestamp: Timestamp of the disposal event

        Returns:
            Tuple of (consumed_lots list, total_basis_consumed)
        """
        # Sort lots by strategy
        if self.config.lot_strategy == CostBasisMethod.FIFO:
            # First In First Out - oldest first
            sorted_lots = sorted(self.tao_lots, key=lambda x: x.timestamp)
        else:  # HIFO
            # Highest In First Out - highest basis first
            sorted_lots = sorted(
                self.tao_lots, key=lambda x: x.usd_per_tao, reverse=True
            )

        consumed_lots = []
        total_basis = 0.0
        remaining_needed = amount_rao

        available_lots = [
            l
            for l in sorted_lots
            if l.rao_remaining > 0 and l.timestamp <= disposal_timestamp
        ]

        for lot in available_lots:
            if remaining_needed <= 0:
                break

            if lot.rao_remaining <= 0:
                continue

            # Consume from this lot
            consume_amount = min(lot.rao_remaining, remaining_needed)
            consume_tao = consume_amount / RAO_PER_TAO

            # Calculate pro-rata basis
            basis_consumed = (consume_amount / lot.rao) * lot.usd_basis

            consumed_lots.append(
                TaoLotConsumption(
                    lot_id=lot.lot_id,
                    tao_consumed=consume_tao,
                    cost_basis_consumed=basis_consumed,
                    acquisition_timestamp=lot.timestamp,
                )
            )

            # Update lot remaining
            lot.rao_remaining -= consume_amount
            if lot.rao_remaining == 0:
                lot.status = LotStatus.CLOSED
            else:
                lot.status = LotStatus.PARTIAL

            total_basis += basis_consumed
            remaining_needed -= consume_amount

        if remaining_needed > 0:
            # Not enough lots available
            return [], 0.0

        return consumed_lots, total_basis

    # -------------------------------------------------------------------------
    # Sale and Transfer Creation
    # -------------------------------------------------------------------------

    def _create_alpha_sale(
        self,
        undelegate: TaoStatsDelegation,
        transfers_by_extrinsic: dict[str, TaoStatsTransfer],
    ) -> tuple[AlphaSale, TaoLot]:
        """Create AlphaSale record from an UNDELEGATE event.

        Args:
            undelegate: UNDELEGATE delegation event
            transfers_by_extrinsic: Dict of transfers indexed by extrinsic_id for fee matching

        Returns:
            Tuple of (AlphaSale, TaoLot) objects
        """
        # Find matching fee transfer (may be absent when unstaking to same coldkey - no transfer)
        fee_transfer = transfers_by_extrinsic.get(undelegate.extrinsic_id)
        if undelegate.coldkey != self.coldkey_ss58 and not fee_transfer:
            raise ValueError(
                f"No fee transfer found for extrinsic {undelegate.extrinsic_id} "
                f"at block {undelegate.block_number}. This indicates a data integrity issue."
            )
        # TAO network fee for the sale. A batched sale carries it on its fee
        # transfer (amount + the extrinsic's fee). A plain unstake has no such
        # transfer: its extrinsic fee is paid from free TAO, so look it up and
        # deduct it here; ignoring it let the TAO books drift above the chain.
        if fee_transfer:
            fee_amount = fee_transfer.amount_rao + fee_transfer.fee_rao
        elif undelegate.extrinsic_id:
            fee_amount = self.wallet_client.get_extrinsic_fee(undelegate.extrinsic_id)
        else:
            fee_amount = 0

        # The protocol charges its swap fee in ALPHA on top of the ALPHA sold
        # (TaoStats reports it as the unstake ``fee``), so the position gives
        # up alpha + fee. Consume both; the fee is expensed at FMV below.
        alpha_fee_rao = int(undelegate.fee or 0)
        alpha_rao_needed = int(undelegate.alpha) + alpha_fee_rao
        consumed_lots, total_basis = self._consume_alpha_lots(
            alpha_rao_needed, undelegate.timestamp_unix
        )

        if not consumed_lots:
            raise ValueError(
                f"Insufficient ALPHA lots to cover sale of {alpha_rao_needed / RAO_PER_TAO:.4f} ALPHA "
                f"at block {undelegate.block_number}. This indicates missing income lots or incorrect lot consumption."
            )

        # Calculate TAO received: delegation.amount - transfer.amount - transfer.fee
        tao_received_rao = int(undelegate.amount) - fee_amount
        tao_received = tao_received_rao / RAO_PER_TAO

        # Network fee is the total amount deducted (transfer amount + transfer fee)
        network_fee_tao = fee_amount / RAO_PER_TAO

        # Get TAO price for valuation
        tao_price_usd = undelegate.usd / (undelegate.amount / RAO_PER_TAO)
        usd_proceeds = undelegate.usd
        network_fee_usd = network_fee_tao * tao_price_usd
        slippage_usd = undelegate.slippage * tao_price_usd

        # Value the ALPHA fee at the swap's spot price (fall back to the
        # executed price when the event has no spot price).
        alpha_fee = alpha_fee_rao / RAO_PER_TAO
        usd_per_alpha = (
            undelegate.alpha_price_in_usd
            if undelegate.alpha_price_in_usd
            else undelegate.usd / (undelegate.alpha / RAO_PER_TAO)
        )
        alpha_fee_usd = alpha_fee * usd_per_alpha

        # Gain/loss: the fee ALPHA is disposed at FMV just like the ALPHA sold,
        # so amount realized = TAO proceeds + fee FMV, against the basis of all
        # ALPHA consumed. The fee itself is journalized as Blockchain Fees.
        realized_gain_loss = usd_proceeds + alpha_fee_usd - total_basis

        # Determine gain type (short-term if held < 1 year)
        oldest_lot_timestamp = min(c.acquisition_timestamp for c in consumed_lots)
        holding_period_days = (undelegate.timestamp_unix - oldest_lot_timestamp) / (
            24 * 60 * 60
        )
        gain_type = (
            GainType.LONG_TERM if holding_period_days >= 365 else GainType.SHORT_TERM
        )

        # Create TAO lot — basis excludes the network fee since that TAO
        # was deducted before reaching the wallet. The fee is journalized
        # separately as a Blockchain Fees expense.
        tao_lot_id = self._next_tao_lot_id()
        tao_lot = TaoLot(
            lot_id=tao_lot_id,
            timestamp=undelegate.timestamp_unix,
            block_number=undelegate.block_number,
            rao=tao_received_rao,
            rao_remaining=tao_received_rao,
            usd_basis=usd_proceeds - network_fee_usd,
            usd_per_tao=tao_price_usd,
            source_sale_id=self._next_sale_id(),
            extrinsic_id=undelegate.extrinsic_id,
            status=LotStatus.OPEN,
            notes=f"TAO from alpha sale at block {undelegate.block_number}",
        )

        # Create sale record
        sale = AlphaSale(
            sale_id=tao_lot.source_sale_id,
            timestamp=undelegate.timestamp_unix,
            block_number=undelegate.block_number,
            alpha_disposed=alpha_rao_needed / RAO_PER_TAO,
            tao_received=tao_received,
            tao_price_usd=tao_price_usd,
            usd_proceeds=usd_proceeds,
            cost_basis=total_basis,
            realized_gain_loss=realized_gain_loss,
            gain_type=gain_type,
            consumed_lots=consumed_lots,
            created_tao_lot_id=tao_lot_id,
            tao_slippage=undelegate.slippage,
            slippage_usd=slippage_usd,
            network_fee_tao=network_fee_tao,
            network_fee_usd=network_fee_usd,
            alpha_fee=alpha_fee,
            alpha_fee_usd=alpha_fee_usd,
            extrinsic_id=undelegate.extrinsic_id,
            notes=f"Alpha sale at block {undelegate.block_number}",
        )

        return sale, tao_lot

    def _create_tao_transfer(
        self,
        transfer: TaoStatsTransfer,
        category: Optional[str] = None,
        usd_proceeds: Optional[float] = None,
        notes: Optional[str] = None,
    ) -> TaoTransfer:
        """Create a TaoTransfer disposal for TAO leaving the wallet.

        Args:
            transfer: The outbound transfer
            category: Account debited with the USD value. Defaults to the
                exchange clearing account (brokerage transfers); pass "" for a
                destination that must be categorized by hand.
            usd_proceeds: Override the value (defaults to amount x TAO price)
            notes: Override the notes

        Returns:
            TaoTransfer object
        """
        # Total outflow = transfer amount + fee (work in RAO to avoid floating point errors)
        total_outflow_rao = transfer.amount_rao + transfer.fee_rao

        # Consume TAO lots for total outflow (amount + fee)
        consumed_lots, total_basis = self._consume_tao_lots(
            total_outflow_rao, transfer.timestamp_unix
        )

        if not consumed_lots:
            raise ValueError(
                f"Insufficient TAO lots to cover transfer of {total_outflow_rao / RAO_PER_TAO:.4f} TAO "
                f"at block {transfer.block_number}. This indicates missing TAO lots or incorrect lot consumption."
            )

        # Get TAO price for valuation
        tao_price_usd = self.price_client.get_price_at_timestamp(
            "TAO", transfer.timestamp_unix
        )
        if not tao_price_usd:
            raise PriceNotAvailableError(
                f"Could not get TAO price for transfer at block {transfer.block_number} "
                f"(timestamp: {transfer.timestamp_unix})"
            )

        # Proceeds cover only the amount transferred, not the fee
        if usd_proceeds is None:
            usd_proceeds = transfer.amount_tao * tao_price_usd

        # Split cost basis proportionally between transfer and fee
        fee_cost_basis = (
            (total_basis * (transfer.fee_rao / total_outflow_rao))
            if total_outflow_rao > 0
            else 0.0
        )

        # The fee's basis is expensed separately (Blockchain Fees), so the
        # disposal's basis and gain cover only the TAO transferred. Including
        # it here too deducted every transfer fee twice.
        transferred_basis = total_basis - fee_cost_basis
        realized_gain_loss = usd_proceeds - transferred_basis

        # Determine gain type (short-term if held < 1 year)
        oldest_lot_timestamp = min(c.acquisition_timestamp for c in consumed_lots)
        holding_period_days = (transfer.timestamp_unix - oldest_lot_timestamp) / (
            24 * 60 * 60
        )
        gain_type = (
            GainType.LONG_TERM if holding_period_days >= 365 else GainType.SHORT_TERM
        )

        # Create transfer record
        tao_transfer = TaoTransfer(
            transfer_id=self._next_transfer_id(),
            timestamp=transfer.timestamp_unix,
            block_number=transfer.block_number,
            tao_amount=transfer.amount_tao,
            tao_price_usd=tao_price_usd,
            usd_proceeds=usd_proceeds,
            cost_basis=transferred_basis,
            realized_gain_loss=realized_gain_loss,
            gain_type=gain_type,
            consumed_tao_lots=consumed_lots,
            transaction_hash=transfer.transaction_hash or "",
            extrinsic_id=transfer.extrinsic_id or "",
            total_outflow_tao=transfer.amount_tao + transfer.fee_tao,
            fee_tao=transfer.fee_tao,
            fee_cost_basis_usd=fee_cost_basis,
            to_address=transfer.to_address or "",
            category=(
                self.wave_config.transfer_proceeds_account
                if category is None
                else category
            ),
            notes=notes
            or f"TAO transfer to brokerage at block {transfer.block_number}",
        )

        return tao_transfer

    # -------------------------------------------------------------------------
    # Staking Emissions Processing
    # -------------------------------------------------------------------------

    def _convert_delegations_to_alpha_lots(
        self, delegations: list[TaoStatsDelegation]
    ) -> list[AlphaLot]:
        """Turn inbound stake transfers into ALPHA lots.

        Transfers from a known income source (``CONTRACT_INCOME_SOURCES``,
        always including the smart contract) are tagged CONTRACT and labelled
        with the payer. Any other sender (e.g. a test stake from another
        wallet) is tagged TRANSFER_IN so it can be categorised by hand; either
        way the lot keeps the staking-emission delta in sync.
        """
        # A stake whose counterparty is one of our own tracked hotkeys is a move
        # between our positions (e.g. switching validators): the ALPHA is already
        # in a lot, so it is neither income nor a transfer in.
        transfer_delegations = [
            d
            for d in delegations
            if d.action == StakeAction.STAKE
            and d.coldkey == self.coldkey_ss58
            and d.hotkey in self._tracked_hotkeys()
            and d.transfer_address
            and d.transfer_address not in self._tracked_hotkeys()
        ]

        alpha_lots = []
        for d in transfer_delegations:
            sender = d.transfer_address or ""
            source_label = getattr(self, "income_sources", {}).get(sender)
            if source_label:
                source = SourceType.CONTRACT
                note = f"Income from {source_label} on block {d.block_number}"
            else:
                source = SourceType.TRANSFER_IN
                note = (
                    f"Inbound alpha transfer from {sender[:8]}... "
                    f"on block {d.block_number}"
                )
            alpha_lots.append(
                AlphaLot(
                    lot_id=self._next_alpha_lot_id(),
                    timestamp=d.timestamp_unix,
                    block_number=d.block_number,
                    source_type=source,
                    transfer_address=d.transfer_address,
                    extrinsic_id=d.extrinsic_id,
                    alpha_rao=d.alpha,
                    alpha_rao_remaining=d.alpha,
                    usd_fmv=d.usd,
                    usd_per_alpha=d.alpha_price_in_usd or (d.usd / d.alpha_float),
                    tao_equivalent=d.tao,
                    notes=note,
                )
            )

        return alpha_lots

    def _process_emissions(
        self,
        source_type: SourceType,
        label: str,
        start_time: Optional[int] = None,
        end_time: Optional[int] = None,
    ) -> list:
        """Fetch balance/delegation data, compute daily emission lots, and store them.

        Shared by staking and mining emission processing — the only
        differences are the ``source_type`` stamped on each lot and the
        ``label`` used in log messages.
        """
        start_time, end_time = self._resolve_time_window(
            f"{label} emissions",
            self.last_staking_income_timestamp,
            start_time,
            end_time,
        )

        if start_time is None:
            print(
                f"ℹ️  {label.capitalize()} emissions already fully processed for requested time range"
            )
            return []

        extended_start_time = start_time - SECONDS_PER_DAY
        hotkeys = self._tracked_hotkeys()

        alpha_lots: list[AlphaLot] = []
        for hotkey in hotkeys:
            stake_balances = self.wallet_client.get_stake_balance_history(
                netuid=self.subnet_id,
                hotkey=hotkey,
                coldkey=self.coldkey_ss58,
                start_time=extended_start_time,
                end_time=end_time,
            )
            delegations = self.wallet_client.get_delegations(
                netuid=self.subnet_id,
                hotkey=hotkey,
                coldkey=self.coldkey_ss58,
                start_time=start_time,
                end_time=end_time,
            )

            if not stake_balances and not delegations:
                print(f"ℹ️  No {label} activity on hotkey {hotkey[:8]}...")
                continue

            if stake_balances:
                min_ts = min(b.timestamp_unix for b in stake_balances)
                max_ts = max(b.timestamp_unix for b in stake_balances)
                print("  Pre-fetching TAO prices for actual event timestamps...")
                self.price_client.get_prices_in_range("TAO", min_ts, max_ts)

            hotkey_lots = self._calculate_daily_emissions(
                stake_balances, delegations, hotkey=hotkey
            )
            hotkey_source = self._emission_source(hotkey, source_type)
            for lot in hotkey_lots:
                lot.source_type = hotkey_source
                lot.notes = lot.notes.replace(
                    "Staking emissions", f"{hotkey_source.value} emissions"
                )
                if len(hotkeys) > 1:
                    lot.notes += f" (hotkey {hotkey[:8]}...)"
            alpha_lots.extend(hotkey_lots)

        # Emission lots are dated at the start of their day, so the window resumes
        # inside the last recorded day; drop days the ledger already has.
        already_recorded = self.last_staking_income_timestamp
        alpha_lots = sorted(
            (lot for lot in alpha_lots if lot.timestamp > already_recorded),
            key=lambda lot: lot.timestamp,
        )

        if alpha_lots:
            self.alpha_lots.extend(alpha_lots)

            max_ts = max(lot.timestamp for lot in alpha_lots)
            self.last_staking_income_timestamp = max_ts
            self.last_income_timestamp = max(
                self.last_income_timestamp, self.last_staking_income_timestamp
            )

            print(f"\n✓ Created {len(alpha_lots)} {label} emission lots")
        else:
            print(f"ℹ️  No {label} emissions found")

        return alpha_lots

    def process_staking_emissions(
        self, start_time: Optional[int] = None, end_time: Optional[int] = None
    ) -> list:
        """Process staking emissions over the specified time period."""
        return self._process_emissions(
            SourceType.STAKING, "staking", start_time, end_time
        )

    def _calculate_daily_emissions(
        self,
        stake_balances: list[TaoStatsStakeBalance],
        delegations: list[TaoStatsDelegation],
        hotkey: Optional[str] = None,
    ) -> list[AlphaLot]:
        """Calculate daily staking emissions from balance changes on one position.

        Formula:
            emissions = current_balance - prev_balance
                        - SUM(STAKE.alpha) + SUM(UNSTAKE.alpha) + SUM(UNSTAKE.fee)

        Each unstake also removes its ALPHA swap fee from the position; the sale
        disposes of it, so it is added back here rather than netted against the
        day's emissions. After that a day can't be negative: if it is, ALPHA
        left the position in a way the ledger doesn't model and the run stops.

        Days the position was empty have no TaoStats snapshot; they are filled
        in as zero balances (see ``_fill_empty_position_days``).

        Args:
            stake_balances: Stake balance snapshots for one coldkey/hotkey position
            delegations: Stake/unstake events for the same position
            hotkey: The position's hotkey (defaults to ``hotkey_ss58``)

        Returns:
            List of AlphaLot objects for days with positive emissions
        """
        # Keep the latest snapshot per day (end-of-day balance)
        balances_by_day: dict[str, TaoStatsStakeBalance] = {}
        for balance in stake_balances:
            existing = balances_by_day.get(balance.day)
            if existing is None or balance.timestamp_unix > existing.timestamp_unix:
                balances_by_day[balance.day] = balance

        # Group events by the snapshot period they fall in: an event after its
        # day's end-of-day snapshot (e.g. 23:59:50 vs a 23:59:48 snapshot) is
        # reflected in the next day's balance.
        delegations_by_day: defaultdict[str, list[TaoStatsDelegation]] = defaultdict(
            list
        )
        for delegation in delegations:
            day = delegation.day
            snapshot = balances_by_day.get(day)
            if (
                snapshot is not None
                and delegation.timestamp_unix > snapshot.timestamp_unix
            ):
                day = _day_offset(day, 1)
            delegations_by_day[day].append(delegation)

        hotkey = hotkey or str(getattr(self, "hotkey_ss58", ""))

        # Only completed days can be inferred empty; today's snapshot isn't due yet.
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        filled_days = _fill_empty_position_days(
            balances_by_day,
            {d: e for d, e in delegations_by_day.items() if d < today},
            hotkey=hotkey,
            coldkey=self.coldkey_ss58,
            netuid=self.subnet_id,
        )

        # Calculate emissions for each day
        alpha_lots = []
        sorted_days = sorted(balances_by_day.keys())

        for i in range(1, len(sorted_days)):
            prev_day = sorted_days[i - 1]
            current_day = sorted_days[i]

            prev_balance = balances_by_day[prev_day]
            current_balance = balances_by_day[current_day]
            day_events = delegations_by_day.get(current_day, [])

            # Balance change in RAO
            balance_change_alpha_rao = (
                current_balance.balance_as_alpha_rao - prev_balance.balance_as_alpha_rao
            )

            # Adjust for DELEGATE (outflows - reduce emissions) and UNDELEGATE (inflows - already in balance)
            alpha_inflow_rao = sum(
                e.alpha for e in day_events if e.action == StakeAction.STAKE
            )
            alpha_outflow_rao = sum(
                e.alpha for e in day_events if e.action == StakeAction.UNSTAKE
            )

            # ALPHA swap fees charged on the day's unstakes (disposed by the sales)
            alpha_fee_rao = sum(
                int(e.fee or 0) for e in day_events if e.action == StakeAction.UNSTAKE
            )

            # emissions = balance_change - stakes + unstakes + unstake fees
            emissions_alpha_rao = (
                balance_change_alpha_rao
                - alpha_inflow_rao
                + alpha_outflow_rao
                + alpha_fee_rao
            )

            if emissions_alpha_rao < 0:
                raise ValueError(
                    f"Unexplained ALPHA decrease of {-emissions_alpha_rao / RAO_PER_TAO:.9f} "
                    f"on {current_day} (hotkey {hotkey}): balance went "
                    f"{prev_balance.balance_as_alpha_rao / RAO_PER_TAO:.9f} -> "
                    f"{current_balance.balance_as_alpha_rao / RAO_PER_TAO:.9f} with "
                    f"{alpha_inflow_rao / RAO_PER_TAO:.9f} staked, "
                    f"{alpha_outflow_rao / RAO_PER_TAO:.9f} unstaked and "
                    f"{alpha_fee_rao / RAO_PER_TAO:.9f} in swap fees. The books would "
                    "no longer match the chain; investigate before continuing."
                )

            # After an inferred-empty day, emissions can only accrue on what was
            # staked since; bound them by the larger of closing balance and inflow.
            if (
                prev_day in filled_days
                and hotkey not in self._incentive_hotkeys()
                and emissions_alpha_rao
                > MAX_EMISSION_FRACTION_AFTER_EMPTY
                * max(current_balance.balance_as_alpha_rao, alpha_inflow_rao)
            ):
                raise ValueError(
                    f"Implausible emissions of {emissions_alpha_rao / RAO_PER_TAO:.4f} ALPHA "
                    f"on {current_day} after an inferred empty position on {prev_day} "
                    f"(hotkey {hotkey}). TaoStats is "
                    "likely missing a balance snapshot for that day."
                )

            # Only create lots for positive emissions
            if emissions_alpha_rao > 0:
                alpha_price_tao_rao = self._alpha_price_in_tao(
                    current_balance, day_events, prev_balance
                )
                if alpha_price_tao_rao is None:
                    continue

                # Get TAO price for FMV calculation
                tao_price = self.price_client.get_price_at_timestamp(
                    "TAO", current_balance.timestamp_unix
                )
                if not tao_price:
                    raise PriceNotAvailableError(
                        f"Could not get TAO price for {current_day} (timestamp: {current_balance.timestamp_unix})"
                    )

                # Convert emissions to ALPHA float for calculations
                emissions_tao = (
                    emissions_alpha_rao * alpha_price_tao_rao
                ) / 1e9  # Convert new Alpha RAO to TAO RAO
                emissions_alpha = emissions_alpha_rao / 1e9  # Convert to TAO
                usd_fmv = emissions_tao * tao_price
                usd_per_alpha = usd_fmv / emissions_alpha if emissions_tao > 0 else 0

                # Timestamp the lot at the START of its day (UTC midnight), not the
                # latest snapshot. The daily emission is grossed up by that day's
                # undelegations (see formula above), so it must be available to
                # same-day disposals; a 23:59 timestamp would exclude it from a
                # sale earlier in the day. Valuation (FMV/price) stays end-of-day.
                day_start_ts = current_balance.timestamp_unix - (
                    current_balance.timestamp_unix % 86400
                )
                lot = AlphaLot(
                    lot_id=self._next_alpha_lot_id(),
                    timestamp=day_start_ts,
                    block_number=current_balance.block_number,
                    source_type=SourceType.STAKING,
                    alpha_rao=emissions_alpha_rao,
                    alpha_rao_remaining=emissions_alpha_rao,
                    usd_fmv=usd_fmv,
                    usd_per_alpha=usd_per_alpha,
                    tao_equivalent=emissions_tao,
                    notes=f"Staking emissions for {current_day}",
                )
                alpha_lots.append(lot)

        return alpha_lots

    @staticmethod
    def _alpha_price_in_tao(
        balance: TaoStatsStakeBalance,
        day_events: list[TaoStatsDelegation],
        prev_balance: Optional[TaoStatsStakeBalance] = None,
    ) -> Optional[float]:
        """ALPHA price in TAO for valuing a day's emissions.

        Uses the end-of-day snapshot ratio. When the position ended the day
        empty there is no ratio, so fall back to the day's latest priced stake
        event (stake moves between hotkeys carry no price and are skipped),
        then to the previous snapshot's ratio. None if nothing is priced.
        """
        if balance.balance_as_alpha_rao > 0:
            return balance.balance_as_tao_rao / balance.balance_as_alpha_rao
        for event in sorted(day_events, key=lambda e: e.timestamp_unix, reverse=True):
            if event.alpha_price_in_tao and event.alpha_price_in_tao > 0:
                return float(event.alpha_price_in_tao)
            if event.amount > 0 and event.alpha > 0:
                return event.amount / event.alpha
        if prev_balance is not None and prev_balance.balance_as_alpha_rao > 0:
            return prev_balance.balance_as_tao_rao / prev_balance.balance_as_alpha_rao
        return None

    # -------------------------------------------------------------------------
    # Disposal Processing Framework
    # -------------------------------------------------------------------------

    def process_disposals(
        self, start_time: Optional[int] = None, end_time: Optional[int] = None
    ):
        """Process all disposal events (sales, expenses, transfers) in chronological order.

        This ensures correct lot consumption by processing events in the order they occurred,
        rather than by type. A sale on Dec 15 won't consume lots needed for an expense on Nov 20.

        Args:
            start_time: Start timestamp
            end_time: End timestamp
        """
        # Step 1: Calculate single time window for all disposals
        disposal_start, disposal_end = self._resolve_time_window(
            "disposals", self.last_disposal_timestamp, start_time, end_time
        )
        if disposal_start is None:
            print("ℹ️  No new disposal events to process")
            return

        # Step 2: Fetch all events for the time window
        all_delegations, all_transfers = self._fetch_disposal_events(
            disposal_start, disposal_end
        )

        # Step 3: Create disposal events from fetched data (subclass-specific)
        disposal_events = self._create_disposal_events(all_delegations, all_transfers)
        assert disposal_end is not None
        disposal_events.extend(
            self._unlinked_extrinsic_cost_events(
                disposal_start, disposal_end, all_delegations, all_transfers
            )
        )

        if not disposal_events:
            print("ℹ️  No new disposal events found")
            return

        # Step 4: Sort by timestamp and process
        disposal_events.sort(key=lambda x: x.timestamp)

        self._prefetch_disposal_prices(disposal_events)

        # Step 5: Process each event in chronological order
        self._execute_disposal_events(disposal_events)

    def _prefetch_disposal_prices(self, disposal_events: List[DisposalEvent]) -> None:
        """Bulk-fetch TAO prices covering all disposal events.

        Subclasses may override this to use per-event lookups when disposals
        are sparse and the time window is wide.
        """
        min_ts = min(e.timestamp for e in disposal_events)
        max_ts = max(e.timestamp for e in disposal_events)
        print(f"  Pre-fetching TAO prices for disposal events...")
        self.price_client.get_prices_in_range("TAO", min_ts, max_ts)

    def _fetch_disposal_events(
        self, start_time: int, end_time: int
    ) -> Tuple[List[TaoStatsDelegation], List[TaoStatsTransfer]]:
        """Fetch all delegations and transfers for the time range.

        Args:
            start_time: Start timestamp
            end_time: End timestamp

        Returns:
            Tuple of (all_delegations, all_transfers)
        """
        # Fetch all unstake events on every tracked hotkey (covers sales and expenses)
        all_delegations: List[TaoStatsDelegation] = []
        for hotkey in self._tracked_hotkeys():
            all_delegations.extend(
                self.wallet_client.get_delegations(
                    netuid=self.subnet_id,
                    hotkey=hotkey,
                    coldkey=self.coldkey_ss58,
                    start_time=start_time,
                    end_time=end_time,
                    action=StakeAction.UNSTAKE,
                )
            )
        all_delegations.sort(key=lambda d: d.timestamp_unix)

        # Fetch all transfers (covers both fee transfers and brokerage transfers)
        all_transfers = self.wallet_client.get_transfers(
            account_address=self.coldkey_ss58,
            start_time=start_time,
            end_time=end_time,
            sender=self.coldkey_ss58,
        )

        return all_delegations, all_transfers

    def _other_outbound_transfer_events(
        self,
        all_delegations: List[TaoStatsDelegation],
        all_transfers: List[TaoStatsTransfer],
    ) -> List[DisposalEvent]:
        """TAO sent anywhere other than the brokerage, as disposals to categorize.

        A transfer in the same extrinsic as an unstake is that sale's fee and is
        handled by the sale. Everything else (a payment, funding another
        wallet, a move to one of our own wallets) leaves the wallet and must be
        recorded, or the books drift above the chain.
        """
        sale_extrinsics = {d.extrinsic_id for d in all_delegations}
        events: List[DisposalEvent] = []
        for t in all_transfers:
            if (
                t.from_address != self.coldkey_ss58
                or t.to_address == self.brokerage_ss58
                or t.extrinsic_id in sale_extrinsics
            ):
                continue
            events.append(
                DisposalEvent(
                    timestamp=t.timestamp_unix,
                    disposal_type=DisposalType.TRANSFER,
                    event=t,
                    process=lambda t=t: self._create_tao_transfer(
                        t,
                        category="",
                        notes=(
                            f"TAO sent to {t.to_address[:8]}... at block "
                            f"{t.block_number}; set Category"
                        ),
                    ),
                    extrinsic_id=t.extrinsic_id,
                )
            )
        return events

    def _unlinked_extrinsic_cost_events(
        self,
        start_time: int,
        end_time: int,
        all_delegations: List[TaoStatsDelegation],
        all_transfers: List[TaoStatsTransfer],
    ) -> List[DisposalEvent]:
        """TAO spent by our own extrinsics that no sale or transfer accounts for.

        Every extrinsic the coldkey signs pays a fee from free TAO, and some
        also burn TAO (e.g. ``burned_register``). Sales and transfers carry
        theirs; the rest (encrypted-submission wrappers, registrations, failed
        transfers) would otherwise leave the books above the chain. Each is
        recorded as a Blockchain Fees cost at the basis of the TAO consumed.
        """
        known = {d.extrinsic_id for d in all_delegations}
        known |= {t.extrinsic_id for t in all_transfers}
        for record in [
            *self.sales,
            *getattr(self, "expenses", []),
            *self.transfers,
        ]:
            if record.extrinsic_id:
                known.add(record.extrinsic_id)

        events: List[DisposalEvent] = []
        for ext in self.wallet_client.get_signed_extrinsics(
            self.coldkey_ss58, start_time, end_time
        ):
            ext_id = str(ext.get("id") or "")
            if not ext_id or ext_id in known:
                continue
            withdrawn = self.wallet_client.get_extrinsic_withdrawn(
                ext_id, self.coldkey_ss58
            )
            if withdrawn <= 0:
                continue
            name = ext.get("name") or "extrinsic"
            status = "" if ext.get("success", True) else " (failed)"
            cost = TaoStatsTransfer(
                block_number=int(ext.get("block_number") or ext_id.split("-")[0]),
                timestamp=str(ext["timestamp"]),
                transaction_hash=str(ext.get("hash") or ""),
                extrinsic_id=ext_id,
                amount="0",
                fee=str(withdrawn),
                from_address=self.coldkey_ss58,
                to_address="",
            )
            events.append(
                DisposalEvent(
                    timestamp=cost.timestamp_unix,
                    disposal_type=DisposalType.TRANSFER,
                    event=cost,
                    process=lambda cost=cost, name=name, status=status: self._create_tao_transfer(
                        cost,
                        category=self.wave_config.blockchain_fee_account,
                        notes=(
                            f"On-chain cost of {name}{status} at block "
                            f"{cost.block_number}: {cost.fee_rao} RAO withdrawn "
                            "(fee, plus any burn)"
                        ),
                    ),
                    extrinsic_id=ext_id,
                )
            )
        if events:
            print(f"  {len(events)} extrinsics with otherwise unrecorded TAO costs")
        return events

    @abstractmethod
    def _create_disposal_events(
        self,
        all_delegations: List[TaoStatsDelegation],
        all_transfers: List[TaoStatsTransfer],
    ) -> List[DisposalEvent]:
        """Create disposal events from fetched data.

        Subclasses implement this to define which disposal types apply to them.

        Args:
            all_delegations: All UNDELEGATE events in the time range
            all_transfers: All transfers in the time range

        Returns:
            List of DisposalEvent objects with process callbacks
        """
        ...

    def _execute_disposal_events(self, disposal_events: List[DisposalEvent]):
        """Execute disposal events and update state.

        Checks for duplicate extrinsic IDs per disposal type before processing.
        Raises DuplicateExtrinsicError if a duplicate is found.

        Args:
            disposal_events: Sorted list of disposal events to process
        """
        known_sale_extrinsics = {s.extrinsic_id for s in self.sales if s.extrinsic_id}
        known_expense_extrinsics = {
            e.extrinsic_id for e in getattr(self, "expenses", []) if e.extrinsic_id
        }
        known_transfer_extrinsics = {
            t.extrinsic_id for t in self.transfers if t.extrinsic_id
        }

        for disposal in disposal_events:
            eid = disposal.extrinsic_id
            if eid:
                dup_set = {
                    DisposalType.SALE: known_sale_extrinsics,
                    DisposalType.EXPENSE: known_expense_extrinsics,
                    DisposalType.TRANSFER: known_transfer_extrinsics,
                }.get(disposal.disposal_type)

                if dup_set is not None and eid in dup_set:
                    date_str = datetime.fromtimestamp(
                        disposal.timestamp, tz=timezone.utc
                    ).strftime("%Y-%m-%d")
                    raise DuplicateExtrinsicError(
                        f"Duplicate {disposal.disposal_type.value} extrinsic '{eid}' "
                        f"on {date_str}. To reprocess, run with "
                        f"--regenerate --start-date {date_str}"
                    )

        sales_created = 0
        expenses_created = 0
        transfers_created = 0

        for disposal in disposal_events:
            result = disposal.process()

            if disposal.disposal_type == DisposalType.SALE:
                sale, tao_lot = result
                self.sales.append(sale)
                self.tao_lots.append(tao_lot)
                known_sale_extrinsics.add(sale.extrinsic_id)
                sales_created += 1

            elif disposal.disposal_type == DisposalType.EXPENSE:
                self.expenses.append(result)
                known_expense_extrinsics.add(result.extrinsic_id)
                expenses_created += 1

            elif disposal.disposal_type == DisposalType.TRANSFER:
                self.transfers.append(result)
                known_transfer_extrinsics.add(result.extrinsic_id)
                transfers_created += 1

            # Update unified disposal timestamp
            self.last_disposal_timestamp = max(
                self.last_disposal_timestamp, disposal.timestamp
            )

        # Print summary
        if sales_created:
            print(f"\n✓ Created {sales_created} alpha sales")
        if expenses_created:
            print(f"✓ Created {expenses_created} expenses")
        if transfers_created:
            print(f"✓ Created {transfers_created} TAO transfers")

    # -------------------------------------------------------------------------
    # On-chain Balance Verification
    # -------------------------------------------------------------------------

    # Books must match the chain to the RAO; 10 RAO absorbs float rounding of
    # values stored in sheets. (0.001 used to hide a 0.0003 TAO discrepancy.)
    BALANCE_TOLERANCE_TAO = 1e-8
    BALANCE_TOLERANCE_ALPHA = 1e-8

    def _months_with_lot_data(self, year: int) -> list[str]:
        """Return sorted list of YYYY-MM strings with any lot or disposal activity."""
        months_seen: set[str] = set()

        def _add_timestamps(items, ts_attr: str = "timestamp"):
            for item in items:
                ts = getattr(item, ts_attr, 0)
                if ts:
                    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
                    if dt.year == year:
                        months_seen.add(f"{year}-{dt.month:02d}")

        _add_timestamps(getattr(self, "alpha_lots", []))
        _add_timestamps(getattr(self, "tao_lots", []))
        _add_timestamps(getattr(self, "sales", []))
        _add_timestamps(getattr(self, "expenses", []))
        _add_timestamps(getattr(self, "transfers", []))

        return sorted(months_seen)

    def verify_balances_yearly(
        self, year: int, wallet_label: str = "Wallet", verbose: bool = False
    ) -> bool:
        """Verify lot balances against on-chain data for every month with data.

        Scans in-memory lots to find which months in ``year`` have activity,
        then calls :meth:`verify_balances` for each. Prints a summary banner.

        Returns True if every month passes.
        """
        months = self._months_with_lot_data(year)
        if not months:
            print(f"\n  No lot data found for {year}, nothing to verify.")
            return True

        print(f"\n{'='*60}")
        print(f"Balance verification for {year} ({wallet_label})")
        print(f"{'='*60}")

        all_ok = True
        for ym in months:
            if not self.verify_balances(ym, wallet_label=wallet_label, verbose=verbose):
                all_ok = False

        if all_ok:
            print(f"\n  ✓ All {len(months)} month(s) verified OK")
        else:
            print(f"\n  ⚠ Some months have discrepancies — review warnings above")

        return all_ok

    def verify_balances(
        self, year_month: str, wallet_label: str = "Wallet", verbose: bool = False
    ) -> bool:
        """Compare reconstructed book balances against on-chain data at end of month.

        Uses event-stream reconstruction to compute the historical balance:
          ALPHA = SUM(acquired) - SUM(sold) - SUM(expensed)
          TAO   = SUM(lots created) - SUM(transferred out)

        This correctly reflects what the balance was at any point in time,
        independent of later disposals that consume lot remaining values.

        Returns True if all balances match within tolerance.
        """
        from calendar import monthrange

        parts = year_month.split("-")
        year, month = int(parts[0]), int(parts[1])
        last_day = monthrange(year, month)[1]
        eom_start = int(
            datetime(year, month, last_day, 0, 0, 0, tzinfo=timezone.utc).timestamp()
        )
        eom_end = int(
            datetime(year, month, last_day, 23, 59, 59, tzinfo=timezone.utc).timestamp()
        )

        all_ok = True

        print(f"\n  Balance verification for {year_month} ({wallet_label}):")

        # --- ALPHA (staked) via event-stream reconstruction ---
        if self._tracked_hotkeys() and getattr(self, "subnet_id", None):
            try:
                # Sum end-of-month balances across all tracked positions; a
                # position with no snapshot that day was empty.
                onchain_alpha = 0.0
                for hotkey in self._tracked_hotkeys():
                    stake_balances = self.wallet_client.get_stake_balance_history(
                        netuid=self.subnet_id,
                        hotkey=hotkey,
                        coldkey=self.coldkey_ss58,
                        start_time=eom_start,
                        end_time=eom_end,
                    )
                    if stake_balances:
                        latest = max(stake_balances, key=lambda b: b.timestamp_unix)
                        onchain_alpha += latest.balance_as_alpha_float

                alpha_acquired = sum(
                    lot.alpha_rao / RAO_PER_TAO
                    for lot in getattr(self, "alpha_lots", [])
                    if lot.timestamp <= eom_end
                )
                alpha_sold = sum(
                    s.alpha_disposed
                    for s in getattr(self, "sales", [])
                    if s.timestamp <= eom_end
                )
                alpha_expensed = sum(
                    e.alpha_disposed
                    for e in getattr(self, "expenses", [])
                    if e.timestamp <= eom_end
                )
                book_alpha = alpha_acquired - alpha_sold - alpha_expensed

                diff = abs(book_alpha - onchain_alpha)
                if diff <= self.BALANCE_TOLERANCE_ALPHA:
                    print(
                        f"    ALPHA: book={book_alpha:<16.9f} on-chain={onchain_alpha:<16.9f} OK"
                    )
                else:
                    print(
                        f"    ALPHA: book={book_alpha:<16.9f} on-chain={onchain_alpha:<16.9f} "
                        f"WARNING: diff={diff:.9f}"
                    )
                    all_ok = False

                if verbose or diff > self.BALANCE_TOLERANCE_ALPHA:
                    n_lots = sum(
                        1
                        for l in getattr(self, "alpha_lots", [])
                        if l.timestamp <= eom_end
                    )
                    n_sales = sum(
                        1 for s in getattr(self, "sales", []) if s.timestamp <= eom_end
                    )
                    n_expenses = sum(
                        1
                        for e in getattr(self, "expenses", [])
                        if e.timestamp <= eom_end
                    )
                    print(
                        f"           acquired: {alpha_acquired:.4f} ({n_lots} lots through {year_month})"
                    )
                    print(
                        f"           disposed: {alpha_sold + alpha_expensed:.4f} "
                        f"({n_sales} sales, {n_expenses} expenses through {year_month})"
                    )

            except Exception as e:
                print(f"    ALPHA: could not verify — {e}")
                all_ok = False

        # --- TAO (free balance) via event-stream reconstruction ---
        try:
            account_histories = self.wallet_client.get_account_history(
                address=self.coldkey_ss58,
                start_time=eom_start,
                end_time=eom_end,
            )
            onchain_tao = 0.0
            if account_histories:
                latest = max(account_histories, key=lambda h: h.timestamp_unix)
                onchain_tao = latest.balance_free_tao

            tao_acquired = sum(
                lot.rao / RAO_PER_TAO
                for lot in getattr(self, "tao_lots", [])
                if lot.timestamp <= eom_end
            )
            tao_transferred = sum(
                t.total_outflow_tao
                for t in getattr(self, "transfers", [])
                if t.timestamp <= eom_end
            )
            # TAO transaction fees on stake transfers come out of free TAO too
            tao_fees = sum(
                e.network_fee_tao
                for e in getattr(self, "expenses", [])
                if e.timestamp <= eom_end
            )
            book_tao = tao_acquired - tao_transferred - tao_fees

            diff = abs(book_tao - onchain_tao)
            if diff <= self.BALANCE_TOLERANCE_TAO:
                print(
                    f"    TAO:   book={book_tao:<16.9f} on-chain={onchain_tao:<16.9f} OK"
                )
            else:
                print(
                    f"    TAO:   book={book_tao:<16.9f} on-chain={onchain_tao:<16.9f} "
                    f"WARNING: diff={diff:.9f} TAO"
                )
                all_ok = False

            if verbose or diff > self.BALANCE_TOLERANCE_TAO:
                n_tao_lots = sum(
                    1 for l in getattr(self, "tao_lots", []) if l.timestamp <= eom_end
                )
                n_transfers = sum(
                    1 for t in getattr(self, "transfers", []) if t.timestamp <= eom_end
                )
                print(
                    f"           acquired: {tao_acquired:.4f} ({n_tao_lots} lots through {year_month})"
                )
                print(
                    f"           transferred: {tao_transferred:.4f} "
                    f"({n_transfers} transfers through {year_month})"
                )

        except Exception as e:
            print(f"    TAO:   could not verify — {e}")
            all_ok = False

        return all_ok
