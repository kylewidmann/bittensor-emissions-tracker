from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional

from emissions_tracker.models import (
    StakeAction,
    TaoStatsDelegation,
    TaoStatsStakeBalance,
    TaoStatsTransfer,
)


class WalletClientInterface(ABC):
    """Abstract interface for wallet/blockchain data clients."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Return the name of the client for logging purposes."""

    @abstractmethod
    def get_transfers(
        self,
        account_address: str,
        start_time: int,
        end_time: int,
        sender: Optional[str] = None,
        receiver: Optional[str] = None,
    ) -> List[TaoStatsTransfer]:
        """
        Fetch TAO transfers for an account.

        Args:
            account_address: SS58 address to query
            start_time: Unix timestamp start
            end_time: Unix timestamp end
            sender: Optional sender filter
            receiver: Optional receiver filter

        Returns:
            List of TaoStatsTransfer objects
        """

    @abstractmethod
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
        """
        Fetch stake/unstake events for one coldkey/hotkey position.

        Args:
            netuid: Subnet ID
            hotkey: Hotkey SS58 the stake is on
            coldkey: Coldkey SS58 whose stake changed
            start_time: Unix timestamp start
            end_time: Unix timestamp end
            is_transfer: True for stake transfers between wallets only, False
                to exclude them, None for all events.
            action: Restrict to one ``StakeAction``; None for both.

        Returns:
            TaoStatsDelegation models, ascending by timestamp.
        """

    @abstractmethod
    def get_extrinsic_fee(self, extrinsic_id: str) -> int:
        """Transaction fee in RAO paid by the extrinsic's signer.

        Needed where the fee is not carried on a transfer record, e.g. a
        ``transfer_stake`` whose fee comes out of the signer's free TAO.
        """

    @abstractmethod
    def get_signed_extrinsics(
        self, address: str, start_time: int, end_time: int
    ) -> List[Dict[str, Any]]:
        """Extrinsics signed by ``address`` (dicts with id, name, block_number,
        timestamp, fee, success)."""

    @abstractmethod
    def get_extrinsic_withdrawn(self, extrinsic_id: str, who: str) -> int:
        """TAO (RAO) an extrinsic withdrew from ``who``: fee plus any burn."""

    @abstractmethod
    def get_stake_balance_history(
        self, netuid: int, hotkey: str, coldkey: str, start_time: int, end_time: int
    ) -> List[TaoStatsStakeBalance]:
        """
        Fetch historical stake balance snapshots.

        Args:
            netuid: Subnet ID
            hotkey: Validator hotkey SS58
            coldkey: Coldkey SS58
            start_time: Unix timestamp start
            end_time: Unix timestamp end

        Returns:
            List of balance dicts with keys:
                - timestamp: int
                - block_number: int
                - alpha_balance: int (in RAO, divide by 1e9)
                - tao_equivalent: int (in RAO)
        """
