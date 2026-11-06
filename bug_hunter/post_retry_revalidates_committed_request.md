# A committed POST retry is validated as a new insert

Severity: **7/10**. Replaying a successful request can fail after the table rules or linked versions change, despite the saved idempotency result being available.

Where: `src/tables_data/operations/post_table_data.rs:690–704` resolves links and validates current rules before looking up the stored result at line 727.

Reproduce: POST a row while an optional field is omitted, retaining its idempotency key. Mark that field required, then replay the identical POST with the same key. It fails required-field validation instead of returning the original inserted ID. Likewise, an explicitly accepted link version becomes stale after archiving its target.

Source-traced; runtime reproduction pending.
