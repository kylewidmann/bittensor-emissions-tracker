#!/usr/bin/env python3
"""
Bittensor Payment Tracker

Tracks TAO payments received from a third party and transfers to brokerage:
- Inbound TAO transfers (payment income with FMV cost basis)
- Outbound TAO transfers to brokerage with capital gains tracking
- Monthly Wave journal entry generation
"""

import argparse
from datetime import datetime, timezone

from emissions_tracker.clients.taostats import TaoStatsAPIClient
from emissions_tracker.config import TrackerSettings
from emissions_tracker.trackers.payment_tracker import PaymentTracker


def parse_date(date_str: str) -> int:
    """Parse a YYYY-MM-DD date string to Unix timestamp (start of day UTC)."""
    dt = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def run():
    parser = argparse.ArgumentParser(
        description="Bittensor Payment Tracker",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run daily check (continue from last processed timestamp)
  track-payment --mode auto

  # Process a specific date range
  track-payment --mode auto --start-date 2025-01-01 --end-date 2025-01-31

  # Process only payment income for a specific period
  track-payment --mode income --start-date 2025-01-01

  # Process only transfers to brokerage
  track-payment --mode transfers

  # Generate monthly journal entries
  track-payment --mode journal --month 2025-11

  # Generate journal entries for entire year
  track-payment --mode journal --year 2025

  # Verify balances against on-chain data for a month
  track-payment --mode verify --month 2025-11

  # Verify balances for entire year
  track-payment --mode verify --year 2025

  # Regenerate all data (clear and reprocess from date)
  track-payment --mode auto --start-date 2024-01-01 --regenerate
        """,
    )

    parser.add_argument(
        "--mode",
        choices=["auto", "income", "transfers", "journal", "verify"],
        default="auto",
        help="""Mode of operation:
            auto - Process all transaction types (default)
            income - Process only inbound TAO payments
            transfers - Process only TAO → brokerage transfers
            journal - Generate monthly Wave journal entries
            verify - Verify lot balances against on-chain data
        """,
    )

    parser.add_argument(
        "--start-date",
        type=str,
        default=None,
        help=(
            "Start date in YYYY-MM-DD format. When omitted, continues from the "
            "last processed timestamp. Required for first-time runs."
        ),
    )

    parser.add_argument(
        "--end-date",
        type=str,
        default=None,
        help="End date in YYYY-MM-DD format. Defaults to now if not specified.",
    )

    parser.add_argument(
        "--month",
        type=str,
        default=None,
        help="Month for journal entries in YYYY-MM format (default: last month)",
    )

    parser.add_argument(
        "--year",
        type=int,
        default=None,
        help="Year for journal entries (generates all 12 months)",
    )

    parser.add_argument(
        "--regenerate",
        action="store_true",
        help="Clear existing data before processing (forces full regeneration)",
    )

    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Show detailed lot breakdown in verify mode (auto-enabled on mismatch)",
    )

    args = parser.parse_args()

    start_time = parse_date(args.start_date) if args.start_date else None
    end_time = parse_date(args.end_date) if args.end_date else None

    config = TrackerSettings()

    if not config.payment_coldkey_ss58:
        print(
            "Error: PAYMENT_COLDKEY_SS58 environment variable is required for payment tracker"
        )
        print("Please set it in your .env file")
        return 1

    if not config.payment_tracker_sheet_id:
        print(
            "Error: PAYMENT_TRACKER_SHEET_ID environment variable is required for payment tracker"
        )
        print("Please set it in your .env file")
        return 1

    print("Initializing TaoStats API client...")
    taostats_client = TaoStatsAPIClient()

    print("Initializing Payment tracker...")
    tracker = PaymentTracker(
        price_client=taostats_client,
        wallet_client=taostats_client,
    )

    # Handle regeneration if requested
    if args.regenerate:
        if not start_time:
            print("Error: --start-date is required when using --regenerate")
            return 1
        tracker.regenerate_from(start_time, end_time=end_time)
        # Lots from before start_time (e.g. a filed year's carryover) already
        # hold the opening position; only seed opening lots when none survive.
        if not tracker.alpha_lots and not tracker.tao_lots:
            tracker.create_opening_lots(start_time)

    if args.mode == "auto":
        tracker.run(start_time=start_time, end_time=end_time)

    elif args.mode == "income":
        window_desc = _describe_window(args.start_date, args.end_date)
        print(f"\nProcessing payment income for {window_desc}...")
        tracker.process_payment_income(start_time=start_time, end_time=end_time)

    elif args.mode == "transfers":
        window_desc = _describe_window(args.start_date, args.end_date)
        print(f"\nProcessing transfers for {window_desc}...")
        tracker.process_disposals(start_time=start_time, end_time=end_time)

    elif args.mode == "journal":
        if args.year:
            print(f"\nGenerating journal entries for all of {args.year}...")
            tracker.generate_yearly_journal_entries(args.year)
        else:
            month = args.month
            if not month:
                today = datetime.now()
                if today.month == 1:
                    month = f"{today.year - 1}-12"
                else:
                    month = f"{today.year}-{today.month - 1:02d}"
            print(f"\nGenerating journal entries for {month}...")
            tracker.generate_monthly_journal_entries(month)

    elif args.mode == "verify":
        if args.year:
            tracker.verify_balances_yearly(
                args.year, wallet_label="Payment", verbose=args.verbose
            )
        elif args.month:
            tracker.verify_balances(
                args.month, wallet_label="Payment", verbose=args.verbose
            )
        else:
            print("Error: --year or --month is required for verify mode")
            return 1

    print("\n✓ Done!")


def _describe_window(start_date: str | None, end_date: str | None) -> str:
    if start_date and end_date:
        return f"{start_date} to {end_date}"
    elif start_date:
        return f"{start_date} to now"
    else:
        return "the period since your last run"


if __name__ == "__main__":
    run()
