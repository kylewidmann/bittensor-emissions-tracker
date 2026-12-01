# Bittensor Emissions Tracker

Tax accounting tracker for Bittensor emissions with support for both **Smart Contract** and **Mining** workflows.

## Overview

This tracker provides separate ledgers for tracking:

1. **Smart Contract Emissions** - Track validator staking rewards and contract income
2. **Mining Emissions** - Track mining rewards from your hotkey

Both trackers use the same underlying logic but maintain separate Google Sheets for clean accounting sub-ledgers.

## Features

- ✅ Track ALPHA income with automatic FMV calculation
- ✅ FIFO/HIFO lot consumption for cost basis tracking
- ✅ ALPHA → TAO conversion tracking (undelegate events)
- ✅ TAO → Brokerage transfer tracking with capital gains
- ✅ Monthly Wave journal entry generation
- ✅ Separate sub-ledgers for smart contract vs mining

## Setup

### 1. Install Dependencies

```bash
poetry install
```

This installs the package and registers the `track-contract` and `track-mining` CLI commands. You can also run entrypoints with `python -m emissions_tracker.entrypoints.contract` or `python -m emissions_tracker.entrypoints.mining`.

### 2. Configure Environment Variables

Copy the example `.env` file and configure your settings:

```bash
cp local/.env.example local/.env
```

Edit `local/.env` with your addresses:

```bash
# Required for both trackers
export BROKER_SS58="your-kraken-deposit-address"
export WALLET_SS58="your-coldkey-address"
export TRACKER_GOOGLE_CREDENTIALS="/path/to/credentials.json"
export TAOSTATS_API_KEY='your-taostats-api-key'

# Smart Contract Tracker
export VALIDATOR_SS58="your-validator-hotkey"
export SMART_CONTRACT_SS58="smart-contract-address"
export TRACKER_SHEET_ID="your-google-sheet-id"

# Optional: other hotkeys the payout coldkey stakes on (comma-separated).
# VALIDATOR_SS58 is always included; all hotkeys share one pool of ALPHA lots.
export CONTRACT_HOTKEYS_SS58="old-validator-hotkey,payout-hotkey"
# Optional: other payers whose stake transfers count as contract income,
# as a JSON object of address -> label (the label goes in the lot notes).
# SMART_CONTRACT_SS58 is always included.
export CONTRACT_INCOME_SOURCES='{"payer-address": "OpCo multisig"}'

# Mining Tracker (optional - only if tracking mining)
export MINER_HOTKEY_SS58="your-miner-hotkey"
export MINING_TRACKER_SHEET_ID="your-mining-google-sheet-id"
# Optional: validators the miner coldkey also delegates to (comma-separated).
# Their emissions are booked as Staking income in the mining ledger.
export MINING_HOTKEYS_SS58="validator-hotkey-1,validator-hotkey-2"
```

### 3. Set Up Google Sheets

Create separate Google Sheets for each tracker:
- One for Smart Contract emissions
- One for Mining emissions (if applicable)

Grant your service account edit access to both sheets.

## Usage

### Smart Contract Tracker

Track validator staking rewards and smart contract income:

```bash
# Run daily check (all transaction types)
track-contract --mode auto

# Process only income
track-contract --mode income --lookback 30

# Process only sales (ALPHA → TAO conversions)
track-contract --mode sales --lookback 14

# Process only transfers (TAO → Kraken)
track-contract --mode transfers --lookback 7

# Generate monthly journal entries
track-contract --mode journal --month 2025-11
```

### Mining Tracker

Track mining emissions from your hotkey:

```bash
# Run daily check (all transaction types)
track-mining --mode auto

# Process only mining emissions
track-mining --mode income --lookback 30

# Process only undelegations (ALPHA → TAO)
track-mining --mode sales --lookback 14

# Process only transfers (TAO → Kraken)
track-mining --mode transfers --lookback 7

# Generate monthly journal entries
track-mining --mode journal --month 2025-11
```

## Architecture

### Common Flow

Both trackers follow the same flow:

```
ALPHA Income → Track Cost Basis → Undelegate (ALPHA → TAO) → Transfer to Brokerage → Journal Entries
```

### Key Differences

| Feature | Smart Contract Tracker | Mining Tracker |
|---------|----------------------|----------------|
| **Hotkey** | Validator hotkey | Miner hotkey |
| **Income Sources** | Contract + Staking | Mining emissions |
| **Google Sheet** | `TRACKER_SHEET_ID` | `MINING_TRACKER_SHEET_ID` |
| **Wave Account** | Staking Income - Alpha | Mining Income - Alpha |
| **CLI (after `poetry install`)** | `track-contract` | `track-mining` |
| **`python -m` equivalent** | `python -m emissions_tracker.entrypoints.contract` | `python -m emissions_tracker.entrypoints.mining` |

### Shared Components

Both trackers share:
- ✅ Price fetching logic
- ✅ Lot consumption (FIFO/HIFO)
- ✅ ALPHA → TAO conversion tracking
- ✅ TAO transfer tracking
- ✅ Capital gains calculation
- ✅ Journal entry generation

## Google Sheets Structure

Each tracker maintains 5 sheets:

1. **Income** - ALPHA income lots with cost basis
2. **Sales** - ALPHA → TAO conversions (undelegate events)
3. **TAO Lots** - TAO lots created from ALPHA sales
4. **Transfers** - TAO → Brokerage transfers
5. **Journal Entries** - Monthly Wave journal entries

## Lot Consumption Strategy

The tracker supports two lot consumption strategies (set via `LOT_STRATEGY` env var):

- **HIFO** (default) - Highest cost basis first (minimizes capital gains)
- **FIFO** - First in, first out

## Tax Years & Frozen Periods

Use **one continuous workbook** rather than a separate spreadsheet per year. Lots
carry their own remaining balance and acquisition timestamp, so the tracker
consumes them forward by date across year boundaries automatically. There is no
need to copy sheets or clear tabs at year-end — just keep running.

When you file a tax year, protect it with `FROZEN_THROUGH`:

```bash
# In local/.env — last filed/frozen day, inclusive (ISO date)
FROZEN_THROUGH=2025-12-31
```

With this set, any `--regenerate` or row deletion that would touch data on or
before that date is **refused**, and a filed lot's remaining/status is never
reset. This makes a filed year immutable while the current year stays editable.
Note that carryover lots from a frozen year may still be *consumed* by current-year
disposals (their remaining decreases) — that is expected and does not alter what
was filed (the filed disposals and journal entries themselves are protected).

Recommended year-end routine:

1. Generate and review the year's journal entries, then file.
2. `File → Make a copy` of the workbook as a read-only archive (e.g. `2025 — FILED`).
3. Set `FROZEN_THROUGH` to the last day of the filed year.
4. Keep using the same workbook for the new year.

To recompute the open year, regenerate from the first unfrozen day, e.g.
`track-contract --mode auto --start-date 2026-01-01 --regenerate`. Rows on or
after that date are deleted and rebuilt from the chain; every surviving lot
(including filed carryover lots) has its remaining balance rebuilt from the
surviving disposals' consumed-lot records, and hand-entered categories on
recreated rows are carried over. Filed rows are never deleted or edited. The
Journal Entries tab is not part of regenerate: remove the open year's rows and
regenerate them with `--mode journal --year`.

## Records That Need a Category

The tracker books everything it can derive from the chain. A few things need an
account chosen by hand (fill in the **Category** column) before journals can be
generated; journal generation stops and lists them until you do:

- **Expenses**: ALPHA sent to another coldkey (e.g. hosting payments).
- **Transfer In** income rows: ALPHA staked to you by an unknown coldkey
  (income account, equity, ...). Known payers in `CONTRACT_INCOME_SOURCES` are
  booked as contract income automatically.
- **TAO Transfers** to anywhere other than the brokerage: payments, funding
  another wallet, moves to one of your own wallets. Brokerage transfers and
  on-chain fee costs are categorized automatically.

Every TAO the wallet spends is recorded: sale and transfer fees, fees on
extrinsics that move no funds (encrypted-submission wrappers, failed
transactions) and burns such as `burned_register`, all as Blockchain Fees.

## Wave Accounting Integration

The tracker generates monthly journal entries for Wave accounting with separate income accounts:

- Smart Contract: `Contractor Income - Alpha` + `Staking Income - Alpha`
- Mining: `Mining Income - Alpha`

All other accounts (asset, gains/losses, fees) are shared.

## Development

### Running Tests

```bash
make test-local   # recommended: Poetry + coverage on host
# or
make test         # Docker Compose
```

### Code Structure

```
emissions_tracker/
├── entrypoints/
│   ├── contract.py   # Smart contract tracker CLI
│   └── mining.py     # Mining tracker CLI
├── trackers/
│   ├── contract_tracker.py
│   ├── mining_tracker.py
│   └── bittensor_tracker.py
├── clients/
│   ├── price.py
│   ├── wallet.py
│   └── taostats.py
├── journal.py
├── config.py
├── models.py
├── utils.py
└── exceptions.py
```

## Troubleshooting

### "MINER_HOTKEY_SS58 environment variable is required"

Make sure you've set the mining configuration in your `.env` file:

```bash
export MINER_HOTKEY_SS58="your-miner-hotkey"
export MINING_TRACKER_SHEET_ID="your-mining-sheet-id"
```

### "Could not get TAO price"

The tracker requires TaoStats API access for pricing data. Ensure:
1. `TAOSTATS_API_KEY` is set correctly
2. Your API key is valid and active

### Google Sheets Permission Denied

Ensure your service account has edit access to both Google Sheets (smart contract and mining).

## License

See LICENSE file for details.
