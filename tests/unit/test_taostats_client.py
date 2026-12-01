"""Unit tests for TaoStatsAPIClient.

These tests verify that the client makes correct API calls with proper parameters
for each endpoint without actually making HTTP requests.
"""

from unittest.mock import Mock, patch

import pytest

from emissions_tracker.clients.taostats import TaoStatsAPIClient
from emissions_tracker.exceptions import PriceNotAvailableError
from emissions_tracker.models import StakeAction


@pytest.fixture
def mock_config():
    """Mock TaoStatsSettings configuration."""
    with patch("emissions_tracker.clients.taostats.TaoStatsSettings") as mock:
        config = Mock()
        config.api_key = "test-api-key"
        config.base_url = "https://api.taostats.io/v1"
        config.rate_limit_seconds = 0.1
        mock.return_value = config
        yield config


@pytest.fixture
def client(mock_config):
    """Create a TaoStatsAPIClient instance with mocked config."""
    return TaoStatsAPIClient()


@pytest.fixture
def mock_requests_get():
    """Mock requests.get to avoid actual HTTP calls."""
    with patch("emissions_tracker.clients.taostats.requests.get") as mock_get:
        yield mock_get


# Tests for get_transfers method and /transfers endpoint


@pytest.mark.parametrize(
    "address,start_time,end_time,sender,receiver,expected_params",
    [
        # Test with only required parameters
        (
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
            None,
            None,
            {
                "address": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "page": 1,
                "limit": 200,
            },
        ),
        # Test with sender parameter
        (
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
            "5EYCAe5ijiYfyeZ2JJCGq56LmPyNRAKzpG4QkoQkkQNB5e6Z",
            None,
            {
                "address": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "from": "5EYCAe5ijiYfyeZ2JJCGq56LmPyNRAKzpG4QkoQkkQNB5e6Z",
                "page": 1,
                "limit": 200,
            },
        ),
        # Test with receiver parameter
        (
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
            None,
            "5EYCAe5ijiYfyeZ2JJCGq56LmPyNRAKzpG4QkoQkkQNB5e6Z",
            {
                "address": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "to": "5EYCAe5ijiYfyeZ2JJCGq56LmPyNRAKzpG4QkoQkkQNB5e6Z",
                "page": 1,
                "limit": 200,
            },
        ),
        # Test with both sender and receiver
        (
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
            "5EYCAe5ijiYfyeZ2JJCGq56LmPyNRAKzpG4QkoQkkQNB5e6Z",
            "5FHneW46xGXgs5mUiveU4sbTyGBzmstUspZC92UhjJM694ty",
            {
                "address": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "from": "5EYCAe5ijiYfyeZ2JJCGq56LmPyNRAKzpG4QkoQkkQNB5e6Z",
                "to": "5FHneW46xGXgs5mUiveU4sbTyGBzmstUspZC92UhjJM694ty",
                "page": 1,
                "limit": 200,
            },
        ),
    ],
)
def test_get_transfers_params(
    client,
    mock_requests_get,
    address,
    start_time,
    end_time,
    sender,
    receiver,
    expected_params,
):
    """Test that get_transfers makes API calls with correct parameters."""
    # Mock response
    mock_response = Mock()
    mock_response.json.return_value = {
        "data": [
            {
                "timestamp": "2023-11-15T00:00:00Z",
                "from": {
                    "ss58": "5EYCAe5ijiYfyeZ2JJCGq56LmPyNRAKzpG4QkoQkkQNB5e6Z",
                    "hex": "0x1234567890abcdef",
                },
                "to": {
                    "ss58": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                    "hex": "0xabcdef1234567890",
                },
                "amount": "1000000000",
                "fee": "1000000",
                "block_number": 1234567,
                "transaction_hash": "0xabc123",
                "extrinsic_id": "1234567-2",
            }
        ],
        "pagination": {"next_page": None},
    }
    mock_requests_get.return_value = mock_response

    # Call the method
    result = client.get_transfers(address, start_time, end_time, sender, receiver)

    # Verify the request was made correctly
    expected_url = "https://api.taostats.io/v1/transfers"
    mock_requests_get.assert_called_once_with(
        expected_url,
        headers={"Authorization": "test-api-key", "Content-Type": "application/json"},
        params=expected_params,
    )

    # Verify the result returns model objects
    assert len(result) == 1
    assert result[0].amount_tao == 1.0  # 1000000000 RAO = 1 TAO
    assert result[0].fee_tao == 0.001  # 1000000 RAO = 0.001 TAO


# Tests for get_delegations method and /subnets/stake-events endpoint


@pytest.mark.parametrize(
    "netuid,delegate,nominator,start_time,end_time,is_transfer,expected_params",
    [
        # Test with only required parameters (is_transfer=None)
        (
            64,
            "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
            None,
            {
                "action": "all",
                "netuid": 64,
                "hotkey": "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
                "coldkey": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "page": 1,
                "limit": 200,
            },
        ),
        # Test with is_transfer=True
        (
            64,
            "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
            True,
            {
                "action": "all",
                "netuid": 64,
                "hotkey": "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
                "coldkey": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "is_transfer": "true",
                "page": 1,
                "limit": 200,
            },
        ),
        # Test with is_transfer=False
        (
            64,
            "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
            False,
            {
                "action": "all",
                "netuid": 64,
                "hotkey": "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
                "coldkey": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "is_transfer": "false",
                "page": 1,
                "limit": 200,
            },
        ),
    ],
)
def test_get_delegations_params(
    client,
    mock_requests_get,
    netuid,
    delegate,
    nominator,
    start_time,
    end_time,
    is_transfer,
    expected_params,
):
    """Test that get_delegations makes API calls with correct parameters."""
    # Mock response
    mock_response = Mock()
    mock_response.json.return_value = {
        "data": [
            {
                "timestamp": "2023-11-15T00:00:00Z",
                "action": "stake",
                "coldkey": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "hotkey": "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
                "netuid": 64,
                "alpha": "500000000",
                "amount": "1000000000",
                "usd": "350.0",
                "alpha_price_in_usd": "0.70",
                "alpha_price_in_tao": "0.5",
                "slippage": "0.01",
                "block_number": 1234567,
                "extrinsic_id": "1234567-2",
                "is_transfer": False,
                "transfer_address": None,
                "fee": "1000000",
            }
        ],
        "pagination": {"next_page": None},
    }
    mock_requests_get.return_value = mock_response

    # Call the method
    result = client.get_delegations(
        netuid, delegate, nominator, start_time, end_time, is_transfer
    )

    # Verify the request was made correctly
    expected_url = "https://api.taostats.io/v1/subnets/stake-events"
    mock_requests_get.assert_called_once_with(
        expected_url,
        headers={"Authorization": "test-api-key", "Content-Type": "application/json"},
        params=expected_params,
    )

    # Verify the result returns model objects
    assert len(result) == 1
    assert result[0].alpha_float == 0.5  # 500000000 RAO = 0.5 ALPHA
    assert result[0].tao == 1.0  # 1000000000 RAO = 1 TAO
    # v1 vocabulary is mapped back to the tracker's legacy names
    assert result[0].action == StakeAction.STAKE
    assert result[0].coldkey == "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2"
    assert result[0].hotkey == "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ"


# Tests for get_stake_balance_history method and /alpha/history endpoint


@pytest.mark.parametrize(
    "netuid,hotkey,coldkey,start_time,end_time,expected_params",
    [
        # Test with required parameters
        (
            64,
            "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
            {
                "netuid": 64,
                "hotkey": "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
                "coldkey": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "page": 1,
                "limit": 200,
            },
        ),
    ],
)
def test_get_stake_balance_history_params(
    client,
    mock_requests_get,
    netuid,
    hotkey,
    coldkey,
    start_time,
    end_time,
    expected_params,
):
    """Test that get_stake_balance_history makes API calls with correct parameters."""
    # Mock response
    mock_response = Mock()
    mock_response.json.return_value = {
        "data": [
            {
                "timestamp": "2023-11-15T00:00:00Z",
                "block_number": 1234567,
                "hotkey_name": "test-hotkey",
                "hotkey": {
                    "ss58": "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
                    "hex": "0xhotkey123",
                },
                "coldkey": {
                    "ss58": "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
                    "hex": "0xcoldkey456",
                },
                "netuid": 64,
                "balance": "500000000",
                "balance_as_tao": "1000000000",
            }
        ],
        "pagination": {"next_page": None},
    }
    mock_requests_get.return_value = mock_response

    # Call the method
    result = client.get_stake_balance_history(
        netuid, hotkey, coldkey, start_time, end_time
    )

    # Verify the request was made correctly
    expected_url = "https://api.taostats.io/v1/alpha/history"
    mock_requests_get.assert_called_once_with(
        expected_url,
        headers={"Authorization": "test-api-key", "Content-Type": "application/json"},
        params=expected_params,
    )

    # Verify the result returns model objects
    assert len(result) == 1
    assert result[0].balance_as_alpha_rao == 500000000
    assert result[0].balance_as_tao_rao == 1000000000


# Tests for get_price_at_timestamp and get_prices_in_range methods


@pytest.mark.parametrize(
    "symbol,timestamp,expected_params",
    [
        (
            "TAO",
            1700000000,
            {
                "asset": "TAO",
                "timestamp_start": 1700000000 - 1800,  # 30 min buffer
                "timestamp_end": 1700000000 + 1800,
                "order_by": "timestamp",
                "order_dir": "asc",
                "page": 1,
                "limit": 200,
            },
        ),
    ],
)
def test_get_price_at_timestamp_params(
    client, mock_requests_get, symbol, timestamp, expected_params
):
    """Test that get_price_at_timestamp makes API calls with correct parameters."""
    # Mock response
    mock_response = Mock()
    mock_response.json.return_value = {
        "data": [{"created_at": "2023-11-15T00:00:00Z", "price": "350.50"}],
        "pagination": {"next_page": None},
    }
    mock_requests_get.return_value = mock_response

    # Call the method
    result = client.get_price_at_timestamp(symbol, timestamp)

    # Verify the request was made correctly
    expected_url = "https://api.taostats.io/v1/price/history"
    mock_requests_get.assert_called_once_with(
        expected_url,
        headers={"Authorization": "test-api-key", "Content-Type": "application/json"},
        params=expected_params,
    )

    # Verify the result
    assert result == 350.50


def test_get_price_at_timestamp_invalid_symbol(client):
    """Test that get_price_at_timestamp raises error for non-TAO symbols."""
    with pytest.raises(PriceNotAvailableError, match="only supports TAO"):
        client.get_price_at_timestamp("BTC", 1700000000)


@pytest.mark.parametrize(
    "symbol,start_time,end_time,expected_params",
    [
        (
            "TAO",
            1700000000,
            1700100000,
            {
                "asset": "TAO",
                "timestamp_start": 1700000000,
                "timestamp_end": 1700100000,
                "order_by": "timestamp",
                "order_dir": "asc",
                "page": 1,
                "limit": 200,
            },
        ),
    ],
)
def test_get_prices_in_range_params(
    client, mock_requests_get, symbol, start_time, end_time, expected_params
):
    """Test that get_prices_in_range makes API calls with correct parameters."""
    # Mock response
    mock_response = Mock()
    mock_response.json.return_value = {
        "data": [
            {"created_at": "2023-11-15T00:00:00Z", "price": "350.50"},
            {"created_at": "2023-11-15T01:00:00Z", "price": "351.00"},
        ],
        "pagination": {"next_page": None},
    }
    mock_requests_get.return_value = mock_response

    # Call the method
    result = client.get_prices_in_range(symbol, start_time, end_time)

    # Verify the request was made correctly
    expected_url = "https://api.taostats.io/v1/price/history"
    mock_requests_get.assert_called_once_with(
        expected_url,
        headers={"Authorization": "test-api-key", "Content-Type": "application/json"},
        params=expected_params,
    )

    # Verify the result format
    assert len(result) == 2
    assert result[0]["price"] == 350.50
    assert result[1]["price"] == 351.00


def test_get_prices_in_range_invalid_symbol(client):
    """Test that get_prices_in_range raises error for non-TAO symbols."""
    with pytest.raises(PriceNotAvailableError, match="only supports TAO"):
        client.get_prices_in_range("BTC", 1700000000, 1700100000)


# Tests for get_current_price method and /price endpoint


@pytest.mark.parametrize(
    "symbol,expected_params",
    [
        ("TAO", {"asset": "TAO"}),
    ],
)
def test_get_current_price_params(client, mock_requests_get, symbol, expected_params):
    """Test that get_current_price makes API calls with correct parameters."""
    # Mock response
    mock_response = Mock()
    mock_response.json.return_value = {
        "data": [{"created_at": "2023-11-15T00:00:00Z", "price": "350.50"}],
        "pagination": {"next_page": None},
    }
    mock_requests_get.return_value = mock_response

    # Call the method
    result = client.get_current_price(symbol)

    # Verify the request was made correctly
    expected_url = "https://api.taostats.io/v1/price"
    mock_requests_get.assert_called_once_with(
        expected_url,
        headers={"Authorization": "test-api-key", "Content-Type": "application/json"},
        params=expected_params,
        timeout=30,
    )

    # Verify the result
    assert result == 350.50


def test_get_current_price_invalid_symbol(client):
    """Test that get_current_price raises error for non-TAO symbols."""
    with pytest.raises(PriceNotAvailableError, match="only supports TAO"):
        client.get_current_price("BTC")


# Tests for error handling in client methods


def test_get_transfers_raises_on_error(client, mock_requests_get):
    """API errors must propagate; an empty result would silently skip data."""
    mock_requests_get.side_effect = Exception("API Error")

    with pytest.raises(Exception, match="API Error"):
        client.get_transfers(
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2", 1700000000, 1700100000
        )


def test_get_delegations_raises_on_error(client, mock_requests_get):
    """API errors must propagate; an empty result would silently skip data."""
    mock_requests_get.side_effect = Exception("API Error")

    with pytest.raises(Exception, match="API Error"):
        client.get_delegations(
            64,
            "5Dt7HZ7Zpw4DppPxFM7Ke3Cm7sDAWhsZXmM5ZAmE7dSVJbcQ",
            "5DcjH2Y8eXskQ9cGgoProcS7S6m9FRg7bdMqvZs4VT2gNsR2",
            1700000000,
            1700100000,
        )


def test_get_stake_balance_history_raises_on_error(client, mock_requests_get):
    """API errors must propagate; an empty result would silently skip data."""
    mock_requests_get.side_effect = Exception("API Error")

    with pytest.raises(Exception, match="API Error"):
        client.get_stake_balance_history(64, "hotkey", "coldkey", 1, 2)


@pytest.mark.parametrize(
    "action,api_action",
    [(StakeAction.UNSTAKE, "unstake"), (StakeAction.STAKE, "stake")],
)
def test_get_delegations_sends_action_filter(
    client, mock_requests_get, action, api_action
):
    """The StakeAction filter is sent as its API value."""
    mock_response = Mock()
    mock_response.json.return_value = {"data": [], "pagination": {"next_page": None}}
    mock_requests_get.return_value = mock_response

    client.get_delegations(64, "hk", "ck", 1, 2, action=action)

    assert mock_requests_get.call_args.kwargs["params"]["action"] == api_action


def test_get_account_history_uses_address_path(client, mock_requests_get):
    """v1 puts the address in the path and returns SS58 strings."""
    mock_response = Mock()
    mock_response.json.return_value = {
        "data": [
            {
                "address": "5Addr",
                "network": "finney",
                "block_number": 1,
                "timestamp": "2026-11-01T23:59:48.000Z",
                "rank": 1,
                "balance_free": "5",
                "balance_reserved": "0",
                "balance_staked": "0",
                "balance_staked_alpha_as_tao": "0",
                "balance_staked_root": "0",
                "balance_total": "5",
                "root_claim_type": None,
                "created_on_date": "2025-08-29",
                "created_on_network": "finney",
            }
        ],
        "pagination": {"next_page": None},
    }
    mock_requests_get.return_value = mock_response

    result = client.get_account_history("5Addr", 1, 2)

    assert mock_requests_get.call_args.args[0] == (
        "https://api.taostats.io/v1/accounts/5Addr/history"
    )
    assert "address" not in mock_requests_get.call_args.kwargs["params"]
    assert result[0].address == "5Addr"
    assert result[0].balance_free_rao == 5
    assert result[0].root_claim_type == ""


def test_get_price_raises_on_error(client, mock_requests_get):
    """Test that price methods raise PriceNotAvailableError on API error."""
    import requests

    # Use a RequestException which will be caught and re-raised as PriceNotAvailableError
    mock_requests_get.side_effect = requests.RequestException("API Error")

    with pytest.raises(PriceNotAvailableError, match="Taostats API error"):
        client.get_price_at_timestamp("TAO", 1700000000)


def test_get_price_at_timestamp_skips_empty_cached_range(client, mock_requests_get):
    """A cached range with no prices must not break lookups inside it."""
    client._price_window_cache[(1700000000, 1700000000)] = []
    mock_response = Mock()
    mock_response.json.return_value = {
        "data": [{"created_at": "2023-11-14T22:13:20Z", "price": "350.50"}],
        "pagination": {"next_page": None},
    }
    mock_requests_get.return_value = mock_response

    assert client.get_price_at_timestamp("TAO", 1700000000) == 350.50
