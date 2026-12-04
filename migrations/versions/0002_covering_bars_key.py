"""Let the primary key of bars_1m answer the candles query on its own."""

from alembic import op

revision = "0002"
down_revision = "0001"

_KEY = "PRIMARY KEY (exchange, symbol, ts)"
# rows of one symbol are scattered over the heap, one page per minute; with these
# in the key the query never goes there. see docs/performance.md
_INCLUDED = """
    open, high, low, close, volume, buy_volume, sell_volume, trade_count,
    liq_long_usd, liq_short_usd, mark_close, index_close, basis, funding_rate,
    open_interest
"""


def _replace_key(definition: str) -> None:
    op.execute(
        f"ALTER TABLE bars_1m DROP CONSTRAINT bars_1m_pkey, "
        f"ADD CONSTRAINT bars_1m_pkey {definition}"
    )


def upgrade() -> None:
    _replace_key(f"{_KEY} INCLUDE ({_INCLUDED})")


def downgrade() -> None:
    _replace_key(_KEY)
