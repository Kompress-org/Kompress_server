"""Unpaced workloads that keep workers busy without an arrival-rate cap."""


def definitions(Suite):
    return {
        "heavy": Suite("Unpaced concurrent reads, searches and writes; achieved mix depends on operation speed", (
            "customer-read", "sql-indexed", "line-insert", "customer-insert"), "heavy"),
    "stress": Suite("One low-load baseline followed by a short unpaced mixed stress run", (
        "customer-read", "sql-indexed", "line-insert", "customer-insert"), "stress"),
    }
