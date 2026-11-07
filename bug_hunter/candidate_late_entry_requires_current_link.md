# Candidate: new references must describe the present

Status: **model candidate, unrated**. The contract permits accepting a target's current version, but not explicitly selecting an archived version for a new direct reference.

Workflow to examine: a purchase happened when the supplier's address was A. The supplier is archived and changed to address B. Enter the older purchase afterward, with a stored linked address. It needs the archived address A and its provenance; a fresh direct link selects B. Supplying version 1 on PUT is rejected because version 2 is current. The copied address cannot be entered manually.

Questionable assumption: entering a record now means its linked facts must describe the present. This is a model restriction even if POST's handling of the version field is made consistent with PUT.

Evidence: `../common/proto/common.proto:60–64`, `../common/proto/tables_data.proto:270–274`, `src/tables_data/operations/link_projections.rs:145–155,183–300`, and `tests/tables_data/row_versioning_test.rs:1166–1277` (read, not run). Existing references can retain old versions, and projected links can inherit them; neither supplies arbitrary historical selection for a new direct link.

Source-traced at `3c5f7928`. Historical-entry suitability and runtime reproduction remain unverified; not counted as a confirmed conceptual error.
