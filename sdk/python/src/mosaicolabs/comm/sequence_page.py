"""
Paged listing of sequences.
"""

from dataclasses import dataclass
from typing import List, Optional


@dataclass(frozen=True)
class SequencePage:
    """
    A page of sequences.

    Attributes:
        names (List[str]): The sequence names in this page, in the requested order.
        next_cursor (Optional[bytes]): Pass it as `cursor` to get the next page.
            `None` when there are no more pages. The cursor is meant to be stored
            and sent back unchanged. It carries the listing's order.
    """

    names: List[str]
    next_cursor: Optional[bytes]
