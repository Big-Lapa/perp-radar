from prometheus_client import CollectorRegistry, Counter, Gauge


class Metrics:
    def __init__(self, registry: CollectorRegistry, exchange: str) -> None:
        self._exchange = exchange

        def counter(name: str, text: str) -> Counter:
            return Counter(name, text, ["exchange"], registry=registry)

        self._messages = Counter(
            "ingestor_messages", "Events published", ["exchange", "type"], registry=registry
        )
        # bound right away, so they are exported as zero before anything happens
        self.dead_letters = counter("ingestor_dead_letters", "Unreadable messages").labels(exchange)
        self.reconnects = counter("ingestor_reconnects", "Lost connections").labels(exchange)
        self.trade_gaps = counter("ingestor_trade_gaps", "Holes in trade ids").labels(exchange)
        self.missed_trades = counter("ingestor_missed_trades", "Trades in the holes").labels(
            exchange
        )
        self.outage_seconds = counter(
            "ingestor_outage_seconds", "Time without data around lost connections"
        ).labels(exchange)
        self._silent = Gauge(
            "ingestor_silent_stream",
            "1 while a stream of a symbol is quiet",
            ["exchange", "symbol", "stream"],
            registry=registry,
        )
        self._drift = Gauge(
            "ingestor_rest_drift_ratio",
            "Relative difference between the stream and REST",
            ["exchange", "symbol", "field"],
            registry=registry,
        )
        self._stale = Gauge(
            "ingestor_open_interest_stale",
            "1 while open interest cannot be refreshed",
            ["exchange", "symbol"],
            registry=registry,
        )

    def message(self, kind: str) -> None:
        self._messages.labels(self._exchange, kind).inc()

    def silent(self, symbol: str, stream: str, value: bool) -> None:
        self._silent.labels(self._exchange, symbol, stream).set(value)

    def drift(self, symbol: str, field: str, ratio: float) -> None:
        self._drift.labels(self._exchange, symbol, field).set(ratio)

    def stale_open_interest(self, symbol: str, value: bool) -> None:
        self._stale.labels(self._exchange, symbol).set(value)
