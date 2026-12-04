"""Fired alerts and the outbox debezium reads them from."""

from alembic import op

revision = "0003"
down_revision = "0002"


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE alerts (
            id          uuid        PRIMARY KEY,
            rule        text        NOT NULL,
            exchange    text        NOT NULL,
            symbol      text        NOT NULL,
            ts          timestamptz NOT NULL,
            readings    jsonb       NOT NULL,
            created_at  timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    # the cooldown asks when each rule of a symbol fired last
    op.execute("CREATE INDEX alerts_last_fired ON alerts (exchange, symbol, rule, ts)")
    # rows are deleted in the transaction that writes them; debezium only needs the log
    op.execute(
        """
        CREATE TABLE outbox (
            id             uuid  PRIMARY KEY,
            aggregatetype  text  NOT NULL,
            aggregateid    text  NOT NULL,
            type           text  NOT NULL,
            payload        jsonb NOT NULL
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE outbox")
    op.execute("DROP TABLE alerts")
