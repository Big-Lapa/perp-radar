"""Minute bars and the per symbol state."""

from alembic import op

revision = "0001"
down_revision = None


def upgrade() -> None:
    # daily partitions are created by the aggregator as data arrives
    op.execute(
        """
        CREATE TABLE bars_1m (
            exchange        text        NOT NULL,
            symbol          text        NOT NULL,
            ts              timestamptz NOT NULL,
            open            numeric,
            high            numeric,
            low             numeric,
            close           numeric,
            volume          numeric     NOT NULL,
            buy_volume      numeric     NOT NULL,
            sell_volume     numeric     NOT NULL,
            trade_count     bigint      NOT NULL,
            liq_long_usd    numeric     NOT NULL,
            liq_short_usd   numeric     NOT NULL,
            mark_close      numeric,
            index_close     numeric,
            basis           numeric,
            funding_rate    numeric,
            open_interest   numeric,
            first_trade_at  timestamptz,
            last_trade_at   timestamptz,
            ticker_at       timestamptz,
            trades_offset   bigint,
            tickers_offset  bigint,
            liq_offset      bigint,
            PRIMARY KEY (exchange, symbol, ts)
        ) PARTITION BY RANGE (ts)
        """
    )
    op.execute(
        """
        CREATE TABLE symbol_state (
            exchange          text NOT NULL,
            symbol            text NOT NULL,
            price             numeric,
            mark_price        numeric,
            index_price       numeric,
            basis             numeric,
            funding_rate      numeric,
            open_interest     numeric,
            updated_at        timestamptz,
            basis_z           double precision,
            oi_change_1h      double precision,
            liq_long_1h_usd   numeric,
            liq_short_1h_usd  numeric,
            stats_at          timestamptz,
            PRIMARY KEY (exchange, symbol)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE symbol_state")
    op.execute("DROP TABLE bars_1m")
