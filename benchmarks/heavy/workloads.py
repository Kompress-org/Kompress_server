"""Identical unpaced load settings applied independently to each benchmark API case."""


def definitions(Suite):
    return {
        "heavy": Suite("Independent API measurements with identical concurrency and duration", (
            "customer-hot", "customer-read", "line-read", "customer-count",
            "sql-indexed", "sql-range", "sql-scan", "customer-insert", "line-insert",
            "calculated-insert", "order-line-hot", "order-line-distributed", "ledger-hot", "ledger-distributed",
            "profile-tree", "profile-details", "column-types", "rename-history", "table-first-row",
            "hydrate-script", "table-structure", "validation", "scripts", "authorization",
            "journal-append", "accounting-status", "accounting-queue",
            "fulltext-search", "fulltext-count", "analytics-catalog", "analytics-select", "analytics-group"),
            feature="tantivy,datafusion"),
        "stress": Suite("One low-load baseline followed by a short unpaced mixed stress run", (
            "customer-read", "sql-indexed", "line-insert", "customer-insert"), "stress"),
    }
