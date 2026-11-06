# An exact-version read can return newer data

Severity: **8/10**. The row's version and its contents are read separately, allowing newer contents to be labelled as immutable older evidence.

Where: `src/tables_data/operations/get_table_data.rs:739–760` reads the current version through the pool. Lines 817–841 then read the contents separately; the live-row branch checks no version. Line 926 labels the result with the earlier version.

Reproduce with a breakpoint between those queries: request version 1 of a row valued 10. Archive it and change the live version 2 to 20, then resume the read. It returns 20 labelled version 1 instead of the archived 10.

Source-traced concurrency interleaving; runtime reproduction pending.
