import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import backoff
import requests

from emissions_tracker.clients.price import PriceClient
from emissions_tracker.clients.wallet import WalletClientInterface
from emissions_tracker.config import TaoStatsSettings
from emissions_tracker.exceptions import PriceNotAvailableError
from emissions_tracker.models import (
    StakeAction,
    TaoStatsAccountHistory,
    TaoStatsDelegation,
    TaoStatsStakeBalance,
    TaoStatsTransfer,
)

# Page size cap enforced by the v1 API.
MAX_PAGE_SIZE = 200

# Ascending order by timestamp.
_ORDER_ASC = {"order_by": "timestamp", "order_dir": "asc"}


class TaoStatsAPIClient(WalletClientInterface, PriceClient):
    """Client for Taostats API - provides wallet data and price information."""

    def __init__(self):
        self.config = TaoStatsSettings()
        if not self.config.api_key:
            raise ValueError(
                "TAOSTATS_API_KEY is required. Sign up at https://dash.taostats.io/"
            )
        self.api_key = self.config.api_key
        self.base_url = self.config.base_url
        self.headers = {
            "Authorization": self.api_key,
            "Content-Type": "application/json",
        }
        self._last_call_time = None
        self._price_bucket_cache = {}  # keyed by 15m bucket
        self._price_window_cache = {}  # keyed by (start, end)
        self._rate_limit_seconds = (
            self.config.rate_limit_seconds
        )  # Configurable rate limit

    @property
    def name(self) -> str:
        return "TaoStats API"

    @backoff.on_exception(
        backoff.expo,
        requests.exceptions.HTTPError,
        max_tries=3,
        giveup=lambda e: e.response is None or e.response.status_code != 429,
        factor=6,
    )
    def _fetch_with_pagination(
        self, url: str, params: dict, per_page: int = MAX_PAGE_SIZE, context: str = ""
    ) -> List[Dict[str, Any]]:
        """Helper to fetch all pages from an endpoint with throttling and lightweight progress."""
        per_page = min(per_page, MAX_PAGE_SIZE)
        all_data = []
        page = 1
        while True:
            if (
                self._last_call_time
                and time.time() - self._last_call_time < self._rate_limit_seconds
            ):
                sleep_time = self._rate_limit_seconds - (
                    time.time() - self._last_call_time
                )
                time.sleep(sleep_time)  # Enforce configured rate limit
            params["page"] = page
            params["limit"] = per_page
            if page == 1 or page % 5 == 0:
                label = context or url
                print(f"  Fetching {label}, page {page} (limit={per_page})")
            response = requests.get(url, headers=self.headers, params=params)
            response.raise_for_status()
            data = response.json()

            items = data["data"]
            all_data.extend(items)

            self._last_call_time = time.time()
            if data["pagination"]["next_page"] is None:
                break

            page += 1
        return all_data

    def get_transfers(
        self,
        account_address: str,
        start_time: int,
        end_time: int,
        sender: Optional[str] = None,
        receiver: Optional[str] = None,
    ) -> List[TaoStatsTransfer]:
        """Fetch TAO transfers involving ``account_address`` (GET /v1/transfers)."""
        params: Dict[str, Any] = {
            "address": account_address,
            "timestamp_start": start_time,
            "timestamp_end": end_time,
            **_ORDER_ASC,
        }
        if sender:
            params["from"] = sender
        if receiver:
            params["to"] = receiver

        data = self._fetch_with_pagination(
            f"{self.base_url}/transfers", params, context="transfers"
        )
        return [TaoStatsTransfer.from_json(t) for t in data]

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
        """Fetch stake/unstake events for one coldkey/hotkey position.

        GET /v1/subnets/stake-events.

        Args:
            is_transfer: True for stake transfers between wallets only, False
                to exclude them, None for all events.
            action: Restrict to one ``StakeAction``; None for both.
        """
        params: Dict[str, Any] = {
            "action": action.value if action else "all",
            "netuid": netuid,
            "hotkey": hotkey,
            "coldkey": coldkey,
            "timestamp_start": start_time,
            "timestamp_end": end_time,
            **_ORDER_ASC,
        }
        if is_transfer is not None:
            params["is_transfer"] = "true" if is_transfer else "false"

        data = self._fetch_with_pagination(
            f"{self.base_url}/subnets/stake-events", params, context="delegations"
        )
        return [TaoStatsDelegation.from_json(d) for d in data]

    def get_extrinsic_fee(self, extrinsic_id: str) -> int:
        """Transaction fee in RAO paid by an extrinsic's signer (GET /v1/extrinsics)."""
        data = self._fetch_with_pagination(
            f"{self.base_url}/extrinsics", {"id": extrinsic_id}, context="extrinsic"
        )
        if not data:
            raise ValueError(f"Extrinsic {extrinsic_id} not found on TaoStats")
        return int(data[0].get("fee") or 0)

    def get_signed_extrinsics(
        self, address: str, start_time: int, end_time: int
    ) -> List[Dict[str, Any]]:
        """Extrinsics signed by ``address`` (GET /v1/extrinsics?signer_address=).

        Each item has ``id``, ``name``, ``block_number``, ``timestamp``, ``fee``
        and ``success``.
        """
        params = {
            "signer_address": address,
            "timestamp_start": start_time,
            "timestamp_end": end_time,
            **_ORDER_ASC,
        }
        return self._fetch_with_pagination(
            f"{self.base_url}/extrinsics", params, context="signed_extrinsics"
        )

    def get_extrinsic_withdrawn(self, extrinsic_id: str, who: str) -> int:
        """Total TAO (RAO) withdrawn from ``who`` by an extrinsic: its fee plus
        anything burned (e.g. a registration), from its Balances.Withdraw events."""
        events = self._fetch_with_pagination(
            f"{self.base_url}/events", {"extrinsic_id": extrinsic_id}, context="events"
        )
        return sum(
            int((e.get("args") or {}).get("amount") or 0)
            for e in events
            if e.get("name") == "Withdraw" and (e.get("args") or {}).get("who") == who
        )

    def get_stake_balance_history(
        self, netuid: int, hotkey: str, coldkey: str, start_time: int, end_time: int
    ) -> List[TaoStatsStakeBalance]:
        """Fetch daily ALPHA position snapshots (GET /v1/alpha/history)."""
        params = {
            "netuid": netuid,
            "hotkey": hotkey,
            "coldkey": coldkey,
            "timestamp_start": start_time,
            "timestamp_end": end_time,
            **_ORDER_ASC,
        }
        data = self._fetch_with_pagination(
            f"{self.base_url}/alpha/history", params, context="stake_balance_history"
        )
        return [TaoStatsStakeBalance.from_json(h) for h in data]

    def get_account_history(
        self, address: str, start_time: int, end_time: int
    ) -> List[TaoStatsAccountHistory]:
        """Fetch daily account balance snapshots (GET /v1/accounts/{address}/history)."""
        params = {
            "timestamp_start": start_time,
            "timestamp_end": end_time,
            **_ORDER_ASC,
        }
        data = self._fetch_with_pagination(
            f"{self.base_url}/accounts/{address}/history",
            params,
            context="account_history",
        )
        return [TaoStatsAccountHistory.from_json(h) for h in data]

    @backoff.on_exception(
        backoff.expo,
        requests.exceptions.HTTPError,
        max_tries=3,
        giveup=lambda e: e.response is None or e.response.status_code != 429,
        factor=6,
    )
    def get_price_at_timestamp(self, symbol: str, timestamp: int) -> float:
        """Get the price of TAO at a specific timestamp."""
        try:
            if symbol != "TAO":
                raise PriceNotAvailableError(
                    f"Taostats API only supports TAO, got {symbol}"
                )

            # Check 15-minute bucket cache first
            bucket = int(timestamp // 900)
            if bucket in self._price_bucket_cache:
                return self._price_bucket_cache[bucket]

            # Check if we have this timestamp in any cached price range
            for (range_start, range_end), prices in self._price_window_cache.items():
                # An empty range (e.g. a zero-width window) can't answer; fall
                # through to a direct lookup instead.
                if prices and range_start <= timestamp <= range_end:
                    # Find closest price in the cached range
                    closest = min(prices, key=lambda p: abs(p["timestamp"] - timestamp))
                    price = closest["price"]
                    self._price_bucket_cache[bucket] = price
                    return price

            # Fall back to individual API call if not in cache
            buffer = 1800  # 30 minutes in seconds
            url = f"{self.base_url}/price/history"
            params = {
                "asset": symbol,
                "timestamp_start": timestamp - buffer,
                "timestamp_end": timestamp + buffer,
                **_ORDER_ASC,
            }

            data = self._fetch_with_pagination(
                url, params, context="price_at_timestamp"
            )

            if data and len(data) > 0:
                # Find the closest price by timestamp
                closest_price = min(
                    data,
                    key=lambda x: abs(
                        int(
                            datetime.fromisoformat(
                                x["created_at"].replace("Z", "+00:00")
                            ).timestamp()
                        )
                        - timestamp
                    ),
                )
                price = float(closest_price["price"])
                price_time = datetime.fromisoformat(
                    closest_price["created_at"].replace("Z", "+00:00")
                ).strftime("%Y-%m-%d %H:%M:%S")
                print(
                    f"✓ Got {symbol} price from Taostats: ${price:.2f} at {price_time}"
                )
                self._price_bucket_cache[bucket] = price
                return price

            raise PriceNotAvailableError(
                f"No price data available for {symbol} within ±30 minutes of {datetime.fromtimestamp(timestamp, tz=timezone.utc)}"
            )

        except requests.RequestException as e:
            raise PriceNotAvailableError(f"Taostats API error: {e}")
        except (KeyError, TypeError, ValueError) as e:
            raise PriceNotAvailableError(f"Unexpected response format: {e}")

    @backoff.on_exception(
        backoff.expo,
        requests.exceptions.HTTPError,
        max_tries=3,
        giveup=lambda e: e.response is None or e.response.status_code != 429,
        factor=6,
    )
    def get_prices_in_range(self, symbol: str, start_time: int, end_time: int):
        """Fetch all prices within a range; used to avoid per-timestamp calls."""
        if symbol != "TAO":
            raise PriceNotAvailableError(
                f"Taostats API only supports TAO, got {symbol}"
            )

        cache_key = (start_time, end_time)
        if cache_key in self._price_window_cache:
            return self._price_window_cache[cache_key]

        url = f"{self.base_url}/price/history"
        params = {
            "asset": symbol,
            "timestamp_start": start_time,
            "timestamp_end": end_time,
            **_ORDER_ASC,
        }

        # Fetch the full window in a single paginated flow; let _fetch_with_pagination
        # handle paging rather than chunking locally. This avoids overlapping
        # windows which can produce duplicate or repeated page-1 calls.
        data = self._fetch_with_pagination(url, params, context="price_range")

        prices = []
        for item in data:
            ts = int(
                datetime.fromisoformat(
                    item["created_at"].replace("Z", "+00:00")
                ).timestamp()
            )
            prices.append({"timestamp": ts, "price": float(item["price"])})

        # Deduplicate by timestamp in case the API returns overlapping entries
        unique = {}
        for p in prices:
            unique[p["timestamp"]] = p["price"]

        prices = sorted(
            [{"timestamp": ts, "price": unique[ts]} for ts in unique],
            key=lambda x: x["timestamp"],
        )
        self._price_window_cache[cache_key] = prices
        return prices

    def get_current_price(self, symbol: str) -> float:
        """Get the current price of TAO."""
        try:
            if symbol != "TAO":
                raise PriceNotAvailableError(
                    f"Taostats API only supports TAO, got {symbol}"
                )

            url = f"{self.base_url}/price"
            params = {"asset": symbol}

            # /price is a single-row endpoint and rejects page/limit params.
            response = requests.get(
                url, headers=self.headers, params=params, timeout=30
            )
            response.raise_for_status()
            data = response.json()["data"]

            if data and len(data) > 0:
                price = float(data[0]["price"])
                price_time = datetime.fromisoformat(
                    data[0]["created_at"].replace("Z", "+00:00")
                ).strftime("%Y-%m-%d %H:%M:%S")
                print(
                    f"✓ Got current {symbol} price from Taostats: ${price:.2f} at {price_time}"
                )
                return price

            raise PriceNotAvailableError(f"No current price available for {symbol}")

        except requests.RequestException as e:
            raise PriceNotAvailableError(f"Taostats API error: {e}")
        except (KeyError, TypeError, ValueError) as e:
            raise PriceNotAvailableError(f"Unexpected response format: {e}")
