# Two shortest legs do not solve an anchored route

The algorithm incorrectly solves a globally constrained route as two independent shortest-path problems. A valid, unambiguous aggregate route can be rejected after adding another FK.

Where: `../common/src/relationship.rs:87–102`; called by `src/table_script/dependencies.rs:659` and blueprint validation in `src/table_definition/operations/copy_profile/portable.rs:873`.

Counterexample, with these FK connections (traversable in either direction):

```text
source -- left -- middle -- anchor -- junction -- target
source -- junction
```

Ask for `source → target via anchor`. There is exactly one route without repeated tables: `source → left → middle → anchor → junction → target`.

The implementation instead joins `source → junction → anchor` with `anchor → junction → target`, then rejects the repeated `junction`. It never searches the valid complete route. Removing the shortcut makes the same request succeed.

Impact: false rejection during script creation, profile copying, and blueprint validation. Stored calculation corruption is not established. No severity assigned.

Verified by source tracing at `5e366cd0` and independent exhaustive enumeration of the graph's simple paths. The Rust resolver and integration tests were not executed. Regression needed: this exact graph must return the unique valid anchored route, both before and after adding the shortcut.
