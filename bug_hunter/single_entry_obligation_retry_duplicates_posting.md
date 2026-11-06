# Retrying obligation creation posts the invoice twice

Severity: **8/10**.

`SaveObligation` is treated as a metadata save although it can also create a financial posting. Unlike `Post`, it has no request key or retry protection. Without an optional source-record link, resending the same request creates another obligation and posting.

Look at `common/proto/single_entry_accounting.proto::SaveObligationRequest`, `src/modules/single_entry_accounting/grpc.rs::save_obligation`, and `obligations.rs::save`. The latter inserts a new obligation and calls `journal::record`, bypassing the request-key handling in `journal::post`. The source-record uniqueness constraint does not protect requests without a source.

Reproduce: call `SaveObligation` with no existing ID or source link and an ordinary posting adding 100 EUR to the new receivable. Simulate a lost response by sending the identical request again. Two obligations/postings are created, making total receivables 200 EUR instead of 100 EUR.

Expected: one request identity must cover obligation creation and its posting atomically; retries return the original result. Batch requests already have retry protection, but this direct RPC remains exposed. Source-traced; runtime reproduction pending.
