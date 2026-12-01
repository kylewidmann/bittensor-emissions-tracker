"""
Mock client fixtures for testing.

Provides mock implementations of API clients that use real test data
and filter it based on method arguments.
"""

import json
from typing import List, Optional

import pytest

from emissions_tracker.clients.price import PriceClient
from emissions_tracker.clients.wallet import WalletClientInterface
from emissions_tracker.exceptions import PriceNotAvailableError
from emissions_tracker.models import (
    StakeAction,
    TaoStatsAccountHistory,
    TaoStatsDelegation,
    TaoStatsStakeBalance,
    TaoStatsTransfer,
)
from tests.fixtures.mock_data import TEST_DATA_DIR


class MockTaoStatsClient(WalletClientInterface, PriceClient):
    """
    Mock TaoStats client that returns filtered data from test fixtures.

    Loads real test data and filters based on method arguments,
    returning properly typed model objects.
    """

    def __init__(self, data_dir=None):
        """Initialize mock client and load test data.

        Args:
            data_dir: Path to data directory. Defaults to TEST_DATA_DIR (tests/data/all/).
                     Can be set to tests/data/mining/ for mining tracker tests.
        """
        self.data_dir = data_dir or TEST_DATA_DIR
        # Extrinsic id -> transaction fee in RAO; unknown extrinsics cost 0.
        self.extrinsic_fees: dict = {}
        self._load_test_data()

    def _load_test_data(self):
        """Load all test data files from the configured data directory."""
        # Load delegations/stake events
        with open(self.data_dir / "stake_events.json") as f:
            self._raw_delegations = json.load(f)["data"]

        # Load transfers
        with open(self.data_dir / "transfers.json") as f:
            self._raw_transfers = json.load(f)["data"]

        # Load stake balance history
        with open(self.data_dir / "stake_balance.json") as f:
            self._raw_stake_balance = json.load(f)["data"]

        # Load account history
        account_history_path = self.data_dir / "account_history.json"
        if account_history_path.exists():
            with open(account_history_path) as f:
                self._raw_account_history = json.load(f)["data"]
        else:
            self._raw_account_history = []

        # Load price data (always from main directory, shared across all tests)
        with open(TEST_DATA_DIR / "historical_tao_prices.json") as f:
            price_dict = json.load(f)
            # Convert dict to list for easier searching
            self._raw_prices = list(price_dict.values())

    @property
    def name(self) -> str:
        return "Mock TaoStats API"

    def get_delegations(
        self,
        netuid: int,
        hotkey: str,
        coldkey: str,
        start_time: int,
        end_time: int,
        is_transfer: Optional[bool] = None,
        action: Optional[StakeAction] = None,
    ) -> List[TaoStatsDelegation]:
        """Filter stake events the way /v1/subnets/stake-events does.

        netuid, hotkey and coldkey are required filters, matching the real API.
        """
        events = [TaoStatsDelegation.from_json(e) for e in self._raw_delegations]
        filtered = [
            e
            for e in events
            if start_time <= e.timestamp_unix <= end_time
            and e.netuid == netuid
            and e.hotkey == hotkey
            and e.coldkey == coldkey
            and (action is None or e.action == action)
            and (is_transfer is None or e.is_transfer == is_transfer)
        ]
        return sorted(filtered, key=lambda e: e.timestamp_unix)

    def get_transfers(
        self,
        account_address: str,
        start_time: int,
        end_time: int,
        sender: Optional[str] = None,
        receiver: Optional[str] = None,
    ) -> List[TaoStatsTransfer]:
        """Filter transfers the way /v1/transfers does."""
        transfers = [TaoStatsTransfer.from_json(t) for t in self._raw_transfers]
        filtered = [
            t
            for t in transfers
            if start_time <= t.timestamp_unix <= end_time
            and account_address in (t.from_address, t.to_address)
            and (not sender or t.from_address == sender)
            and (not receiver or t.to_address == receiver)
        ]
        return sorted(filtered, key=lambda t: t.timestamp_unix)

    def get_stake_balance_history(
        self, netuid: int, hotkey: str, coldkey: str, start_time: int, end_time: int
    ) -> List[TaoStatsStakeBalance]:
        """Filter ALPHA position snapshots the way /v1/alpha/history does."""
        balances = [TaoStatsStakeBalance.from_json(b) for b in self._raw_stake_balance]
        return [
            b
            for b in balances
            if start_time <= b.timestamp_unix <= end_time
            and b.netuid == netuid
            and b.hotkey == hotkey
            and b.coldkey == coldkey
        ]

    def get_signed_extrinsics(self, address: str, start_time: int, end_time: int):
        """No fee-only extrinsics in the fixture data unless a test adds some."""
        return list(getattr(self, "signed_extrinsics", []))

    def get_extrinsic_withdrawn(self, extrinsic_id: str, who: str) -> int:
        return int(getattr(self, "extrinsic_withdrawn", {}).get(extrinsic_id, 0))

    def get_extrinsic_fee(self, extrinsic_id: str) -> int:
        """Transaction fee in RAO for an extrinsic (configured per test)."""
        return int(self.extrinsic_fees.get(extrinsic_id, 0))

    def get_account_history(
        self, address: str, start_time: int, end_time: int
    ) -> List[TaoStatsAccountHistory]:
        """Filter account snapshots the way /v1/accounts/{address}/history does."""
        histories = [
            TaoStatsAccountHistory.from_json(h) for h in self._raw_account_history
        ]
        filtered = [
            h
            for h in histories
            if start_time <= h.timestamp_unix <= end_time and h.address == address
        ]
        return sorted(filtered, key=lambda h: h.timestamp_unix)

    def get_price_at_timestamp(self, symbol: str, timestamp: int) -> float:
        """Get price at specific timestamp (finds closest)."""
        if symbol != "TAO":
            raise PriceNotAvailableError(f"Only TAO prices available, got {symbol}")

        if not self._raw_prices:
            raise PriceNotAvailableError("No price data available")

        # Find closest price by timestamp
        closest = min(self._raw_prices, key=lambda p: abs(p["timestamp"] - timestamp))

        return float(closest["price"])

    def get_prices_in_range(
        self, symbol: str, start_time: int, end_time: int
    ) -> List[dict]:
        """Get all prices within time range."""
        if symbol != "TAO":
            raise PriceNotAvailableError(f"Only TAO prices available, got {symbol}")

        filtered = []
        for price_data in self._raw_prices:
            price_ts = price_data["timestamp"]

            if start_time <= price_ts <= end_time:
                filtered.append(
                    {"timestamp": price_ts, "price": float(price_data["price"])}
                )

        return sorted(filtered, key=lambda x: x["timestamp"])

    def get_current_price(self, symbol: str) -> float:
        """Get most recent price."""
        if symbol != "TAO":
            raise PriceNotAvailableError(f"Only TAO prices available, got {symbol}")

        if not self._raw_prices:
            raise PriceNotAvailableError("No price data available")

        # Get most recent price
        latest = max(self._raw_prices, key=lambda p: p["timestamp"])

        return float(latest["price"])


@pytest.fixture
def mock_taostats_client():
    """
    Pytest fixture that provides a mock TaoStats client with contract test data.

    The client automatically filters data based on method arguments,
    so tests don't need to manually setup return values.
    Uses data from tests/data/all/ directory.

    Usage:
        def test_something(mock_taostats_client):
            # Client returns filtered data from test fixtures
            delegations = mock_taostats_client.get_delegations(
                netuid=64,
                hotkey="5F...",
                coldkey="5G...",
                start_time=1234567890,
                end_time=1234567999
            )
            # Returns only matching delegations from test data
    """
    return MockTaoStatsClient()


@pytest.fixture
def mock_mining_taostats_client():
    """
    Pytest fixture that provides a mock TaoStats client for mining tracker tests.

    Uses data from tests/data/mining/ directory which contains only mining-specific
    data (stake balance history). Delegations and transfers are empty for mining tests.
    """

    mining_data_dir = TEST_DATA_DIR.parent / "mining"
    return MockTaoStatsClient(data_dir=mining_data_dir)


@pytest.fixture
def mock_payment_taostats_client():
    """
    Pytest fixture that provides a mock TaoStats client for payment tracker tests.

    Uses data from tests/data/payment/ directory which contains inbound payment
    transfers and outbound brokerage transfers.
    """
    payment_data_dir = TEST_DATA_DIR.parent / "payment"
    return MockTaoStatsClient(data_dir=payment_data_dir)
