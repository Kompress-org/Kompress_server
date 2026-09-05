"""Controlled mixed traffic and individual diagnostic workloads."""


def definitions(Suite):
    return {
        "smoke": Suite("API/authentication/fixture correctness; no performance claim", (
            "customer-read", "sql-indexed", "customer-insert", "line-insert", "ledger-distributed"), "smoke"),
        "metadata": Suite("Authenticated schema, validation, scripts and permission lookups", (
            "profile-tree", "table-structure", "validation", "scripts", "authorization")),
        "reads": Suite("Hot-row versus varied-ID reads, linked-row hydration and counts", (
            "customer-hot", "customer-read", "line-read", "customer-count")),
        "sql-search": Suite("Indexed exact matches, bounded ranges and unindexed misses", (
            "sql-indexed", "sql-range", "sql-scan")),
        "writes": Suite("Plain inserts, linked inserts and Steel money calculation", (
            "customer-insert", "line-insert", "calculated-insert")),
        "contention": Suite("Quantity-ledger projection into one product versus many products", (
            "ledger-hot", "ledger-distributed")),
        "accounting": Suite("Balanced two-line journal appends and accounting status", (
            "journal-append", "accounting-status")),
        "mixed": Suite("40% reads, 30% SQL search, 20% linked inserts, 10% customer inserts", (
            "customer-read", "sql-indexed", "line-insert", "customer-insert"), "mixed"),
        "scale": Suite("The same read/search cases at three starting dataset sizes", (
            "customer-read", "line-read", "customer-count", "sql-indexed", "sql-scan"), "scale"),
        "soak": Suite("A fixed mixed load in consecutive windows, without resetting data", (
            "customer-read", "sql-indexed", "line-insert", "customer-insert"), "soak"),
        "fulltext": Suite("Tantivy search/count after explicit reindex and readiness", (
            "fulltext-search", "fulltext-count"), feature="tantivy"),
        "analytics": Suite("DataFusion catalog, streamed projection and grouped aggregate", (
            "analytics-catalog", "analytics-select", "analytics-group"), feature="datafusion"),
    }
