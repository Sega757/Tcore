"""Test-only interface fixture for the upstream tcore.domain.quantize.Fill.

The real project owns its production Fill type. This validation fixture mirrors
its constructor-level numeric constraints closely enough to test the new risk
module without pretending that the upstream repository is bundled here.
"""
from dataclasses import dataclass
from decimal import Decimal
import re

_ASSET_RE = re.compile(r"^[A-Z0-9]{2,12}$")


@dataclass(frozen=True, slots=True)
class Fill:
    qty: Decimal
    price: Decimal
    commission: Decimal
    commission_asset: str

    def __post_init__(self) -> None:
        for name in ("qty", "price", "commission"):
            value = getattr(self, name)
            if not isinstance(value, Decimal) or not value.is_finite():
                raise TypeError(f"{name} must be a finite Decimal")
        if self.qty <= 0 or self.price <= 0 or self.commission < 0:
            raise ValueError("invalid fill numeric range")
        if not isinstance(self.commission_asset, str) or not _ASSET_RE.fullmatch(self.commission_asset):
            raise ValueError("commission_asset must be an uppercase asset code")
