from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings

from emissions_tracker.models import CostBasisMethod


class TrackerSettings(BaseSettings):
    """Core tracker configuration for wallet addresses and Google Sheets."""

    # Wallet addresses
    brokerage_ss58: str = Field(
        ..., alias="BROKER_SS58", description="Kraken deposit address"
    )
    validator_ss58: str = Field(
        ..., alias="VALIDATOR_SS58", description="Validator hotkey"
    )
    payout_coldkey_ss58: str = Field(
        ...,
        alias="PAYOUT_COLDKEY_SS58",
        description="Coldkey wallet that receives smart contract payouts",
    )
    smart_contract_ss58: str = Field(
        ...,
        alias="SMART_CONTRACT_SS58",
        description="Smart contract address for filtering contract income",
    )

    # Additional contract-ledger configuration (optional)
    contract_hotkeys_raw: Optional[str] = Field(
        None,
        alias="CONTRACT_HOTKEYS_SS58",
        description=(
            "Comma-separated hotkeys the payout coldkey stakes on for the contract "
            "ledger. Defaults to VALIDATOR_SS58 only."
        ),
    )
    contract_income_sources_raw: Dict[str, str] = Field(
        default_factory=dict,
        alias="CONTRACT_INCOME_SOURCES",
        description=(
            'JSON object of known payer coldkeys to labels, e.g. {"5Abc...": '
            '"OpCo multisig"}. Stake transfers from these addresses are booked '
            "as contract income. SMART_CONTRACT_SS58 is always included."
        ),
    )

    # Mining tracker addresses (optional)
    miner_hotkey_ss58: str = Field(
        None,
        alias="MINER_HOTKEY_SS58",
        description="Miner hotkey for mining emissions tracking",
    )
    miner_coldkey_ss58: str = Field(
        None,
        alias="MINER_COLDKEY_SS58",
        description="Miner coldkey for mining emissions tracking (if different from payout_coldkey_ss58)",
    )

    mining_hotkeys_raw: Optional[str] = Field(
        None,
        alias="MINING_HOTKEYS_SS58",
        description=(
            "Comma-separated additional hotkeys the miner coldkey stakes on (e.g. "
            "validators it delegates to). MINER_HOTKEY_SS58 is always included."
        ),
    )

    # Payment tracker addresses (optional)
    payment_coldkey_ss58: str = Field(
        None,
        alias="PAYMENT_COLDKEY_SS58",
        description="Coldkey wallet used solely for receiving third-party payments",
    )

    # Google Sheets
    tracker_sheet_id: str = Field(
        ...,
        alias="TRACKER_SHEET_ID",
        description="Google Sheet ID for smart contract tracking",
    )
    mining_tracker_sheet_id: str = Field(
        None,
        alias="MINING_TRACKER_SHEET_ID",
        description="Google Sheet ID for mining emissions tracking",
    )
    payment_tracker_sheet_id: str = Field(
        None,
        alias="PAYMENT_TRACKER_SHEET_ID",
        description="Google Sheet ID for payment tracking",
    )
    tracker_google_credentials: str = Field(
        ...,
        alias="TRACKER_GOOGLE_CREDENTIALS",
        description="Path to Google service account credentials",
    )

    # Subnet configuration
    subnet_id: int = Field(64, alias="SUBNET_ID", description="Bittensor subnet ID")
    # Lot consumption strategy: HIFO (default) or FIFO. HIFO = Highest cost-basis first.
    lot_strategy: CostBasisMethod = Field(
        CostBasisMethod.HIFO,
        alias="LOT_STRATEGY",
        description="Lot consumption strategy: CostBasisMethod.HIFO or CostBasisMethod.FIFO",
    )

    # Frozen (filed) period protection
    frozen_through: Optional[str] = Field(
        None,
        alias="FROZEN_THROUGH",
        description=(
            "ISO date (YYYY-MM-DD) of the last filed/frozen day, inclusive. Any "
            "regenerate or row deletion that would touch data on or before this "
            "date is refused, so a filed tax year can never be altered. Unset to "
            "disable (e.g. before the first year is filed)."
        ),
    )

    @field_validator("lot_strategy", mode="before")
    @classmethod
    def parse_lot_strategy(cls, v):
        """Parse lot_strategy from string to enum if needed."""
        if isinstance(v, str):
            return CostBasisMethod[v.upper()]
        return v

    @field_validator("frozen_through", mode="before")
    @classmethod
    def validate_frozen_through(cls, v):
        """Ensure frozen_through, if set, parses as an ISO date."""
        if v is None or v == "":
            return None
        # Raises ValueError on malformed input, surfacing a clear config error.
        date.fromisoformat(v)
        return v

    @property
    def contract_hotkeys(self) -> List[str]:
        """Hotkeys tracked by the contract ledger, validator first, de-duplicated."""
        extra = [
            h.strip() for h in (self.contract_hotkeys_raw or "").split(",") if h.strip()
        ]
        return list(dict.fromkeys([self.validator_ss58, *extra]))

    @property
    def mining_hotkeys(self) -> List[str]:
        """Hotkeys tracked by the mining ledger, miner hotkey first."""
        extra = [
            h.strip() for h in (self.mining_hotkeys_raw or "").split(",") if h.strip()
        ]
        return list(dict.fromkeys([self.miner_hotkey_ss58, *extra]))

    @property
    def contract_income_sources(self) -> Dict[str, str]:
        """Known payer address -> label; always includes the smart contract."""
        return {
            self.smart_contract_ss58: "Smart contract",
            **self.contract_income_sources_raw,
        }

    @property
    def frozen_until_timestamp(self) -> Optional[int]:
        """Unix timestamp of the first instant that is NOT frozen.

        This is 00:00:00 UTC on the day after ``frozen_through``. Any record with
        a timestamp strictly less than this value belongs to a filed period and
        must not be deleted or regenerated. Returns ``None`` when no freeze is set.
        """
        if not self.frozen_through:
            return None
        next_day = date.fromisoformat(self.frozen_through) + timedelta(days=1)
        return int(
            datetime(
                next_day.year, next_day.month, next_day.day, tzinfo=timezone.utc
            ).timestamp()
        )

    # API rate limiting
    taostats_rate_limit_seconds: float = Field(
        1.0,
        alias="TAOSTATS_RATE_LIMIT_SECONDS",
        description="Minimum seconds between TaoStats API requests (default: 1.0 for 60 req/min)",
    )


class WaveAccountSettings(BaseSettings):
    """Configurable Wave account names for journal entries."""

    # Income accounts
    contract_income_account: str = Field(
        "Smart Contract Income - Alpha",
        alias="WAVE_CONTRACT_INCOME_ACCOUNT",
        description="Wave account for smart contract income",
    )
    staking_income_account: str = Field(
        "Staking Income - Alpha",
        alias="WAVE_STAKING_INCOME_ACCOUNT",
        description="Wave account for staking/emissions income",
    )
    mining_income_account: str = Field(
        "Mining Income - Alpha",
        alias="WAVE_MINING_INCOME_ACCOUNT",
        description="Wave account for mining emissions income",
    )
    payment_income_account: str = Field(
        "Consulting Income - TAO",
        alias="WAVE_PAYMENT_INCOME_ACCOUNT",
        description="Wave account for TAO payments received from third parties",
    )

    # Asset accounts
    contract_alpha_asset_account: str = Field(
        "Alpha Holdings - Contract",
        alias="WAVE_CONTRACT_ALPHA_ACCOUNT",
        description="Wave account for ALPHA holdings in the contract/emissions wallet",
    )
    mining_alpha_asset_account: str = Field(
        "Alpha Holdings - Mining",
        alias="WAVE_MINING_ALPHA_ACCOUNT",
        description="Wave account for ALPHA holdings in the mining wallet",
    )
    contract_tao_asset_account: str = Field(
        "TAO Holdings - Contract",
        alias="WAVE_CONTRACT_TAO_ACCOUNT",
        description="Wave account for TAO holdings in the contract/emissions wallet",
    )
    mining_tao_asset_account: str = Field(
        "TAO Holdings - Mining",
        alias="WAVE_MINING_TAO_ACCOUNT",
        description="Wave account for TAO holdings in the mining wallet",
    )
    payment_tao_asset_account: str = Field(
        "TAO Holdings - Payment",
        alias="WAVE_PAYMENT_TAO_ACCOUNT",
        description="Wave account for TAO holdings in the payment wallet",
    )
    kraken_tao_asset_account: str = Field(
        "TAO Holdings - Kraken",
        alias="WAVE_KRAKEN_TAO_ACCOUNT",
        description="Wave account for TAO holdings on the Kraken exchange",
    )
    transfer_proceeds_account: str = Field(
        "Exchange Clearing - Kraken",
        alias="WAVE_TRANSFER_PROCEEDS_ACCOUNT",
        description="Wave account for USD proceeds when TAO is transferred off-chain",
    )
    blockchain_fee_account: str = Field(
        "Blockchain Fees",
        alias="WAVE_BLOCKCHAIN_FEE_ACCOUNT",
        description="Wave account for on-chain transaction fees (paid in ALPHA or TAO)",
    )
    business_checking_account: str = Field(
        "Business Checking",
        alias="WAVE_BUSINESS_CHECKING_ACCOUNT",
        description="Wave account for business bank account (used for TAO purchases)",
    )

    # Gain/Loss accounts
    short_term_gain_account: str = Field(
        "Short-term Capital Gains",
        alias="WAVE_SHORT_TERM_GAIN_ACCOUNT",
        description="Wave account for short-term gains",
    )
    short_term_loss_account: str = Field(
        "Short-term Capital Gains",
        alias="WAVE_SHORT_TERM_LOSS_ACCOUNT",
        description="Wave account for short-term losses",
    )
    long_term_gain_account: str = Field(
        "Long-term Capital Gains",
        alias="WAVE_LONG_TERM_GAIN_ACCOUNT",
        description="Wave account for long-term gains",
    )
    long_term_loss_account: str = Field(
        "Long-term Capital Gains",
        alias="WAVE_LONG_TERM_LOSS_ACCOUNT",
        description="Wave account for long-term losses",
    )


class TaoStatsSettings(BaseSettings):
    """TaoStats API configuration."""

    api_key: str = Field(None, alias="TAOSTATS_API_KEY", description="TaoStats API key")
    base_url: str = Field(
        "https://api.taostats.io/v1",
        alias="TAOSTATS_BASE_URL",
        description="TaoStats API base URL",
    )
    rate_limit_seconds: float = Field(
        1.0,
        alias="TAOSTATS_RATE_LIMIT_SECONDS",
        description="Minimum seconds between API requests (default: 1.0 for 60 req/min)",
    )


class CoinMarketCapSettings(BaseSettings):
    """CoinMarketCap API configuration (optional fallback)."""

    cmc_api_key: Optional[str] = Field(
        None, alias="COINMARKETCAP_API_KEY", description="CoinMarketCap API key"
    )
