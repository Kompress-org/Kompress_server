# E-invoicing: connecting to an access point

Status 2026-10-13. Covers points 1 (access point) and 2 (provider adapter) of the
earlier gap list. Everything here is uncommitted.

## Verdict

- **Slovak providers: plug and play.** Slovakia has an open standard for exactly
  this link, SAPI-SK 1.0 (Standardised Access Point Interface – Slovakia). The
  einvoicing module now speaks it. Any provider that implements it is connected
  by picking it (or typing its URL) and entering `client_id`, `client_secret`
  and the company's Peppol ID. Sending, receiving and acknowledging work with no
  provider-specific code.
- **"Any endpoint in the world": not possible generically.** Peppol standardizes
  only the access point ↔ access point link (AS4) and the address book (SMP).
  The software ↔ access point link is each provider's own API outside Slovakia.
  They differ in auth, envelope, upload model and status model (see below), so a
  "generic connector" would be a configuration language as complex as code and
  still wrong for the next provider. Those providers need a small adapter each.
- **Running our own access point (AS4/SMP) is out of scope.** It requires
  OpenPeppol membership, a PKI certificate from OpenPeppol, passing the Peppol
  testbed, and in Slovakia certification by Finančná správa as a "digitálny
  poštár". It is a legal/organizational step, not code.

## What changed

Server (`server/src/modules/einvoicing/`):

| File | Change |
|---|---|
| `protocol.rs` (new) | `Protocol` enum: `http_post` (old behaviour) and `sapi_sk`. Each protocol declares its credentials and whether it receives. |
| `sapi.rs` (new) | SAPI-SK client: OAuth2 client-credentials sign-in, token cache shared across requests (renewed 60 s before expiry and once on 401), `POST /document/send` with `Idempotency-Key`, `X-Peppol-Participant-Id`, SHA-256 `checksum`; routing metadata read from the UBL itself (`cbc:ID`, `cbc:CustomizationID`, `cbc:ProfileID`, `cbc:UBLVersionID`, supplier/customer `cbc:EndpointID@schemeID`); paged inbox listing, fetch, acknowledge; SAPI error model (`category`, `code`, `retryable`) and OAuth errors parsed. |
| `providers.rs` (new) | Known SAPI-SK access points with base URLs (list below). |
| `storage.rs`, `service.rs`, `grpc.rs` | Channels select a protocol, credentials and participant ID. Deliveries keep the provider's document ID. The inbox exposes receipts with `ListReceivedDocuments` and the original XML and review details with `GetReceivedDocument`. |
| `incoming.rs`, `incoming_invoice.rs` | Prepare the invoice for review, record the decision and create a journal on the accountant's request. |
| `blueprint.rs` | Channels carry protocol, participant and inbound mapping. Older blueprints without `protocol` import as `http_post` (unchanged behaviour). |
| `presets/sk_efaktura_peppol_bis3.json` | The SK eFaktúra preset channel now uses SAPI-SK. |
| `migrations/modules/einvoicing/20261017213456_create_einvoicing.sql` | Columns above; `e_inbox` table, unique per (channel, provider document id) so two concurrent receives cannot keep a document twice; `settled_at` and `archive_requested` record how far a received document got. |

Receiving stores the XML, SHA-256 and provider metadata first. The server
then prepares the invoice for review and optionally archives the original.
It acknowledges the provider only after settlement. An interrupted receive
resumes from the saved copy. Business mappings are reserved for standalone
imports. See [incoming invoice review](incoming_invoice_review.md) for the
permissions, duplicate rules and separate accounting step.

## Official validation

Install the [local validator and pinned rule files](../peppol/README.md)
on the server. It validates UBL 2.1, EN 16931 and Peppol BIS Billing for
every SAPI-SK invoice and credit note. An HTTP channel also runs these
checks when either the customization or process ID declares Peppol Billing
or the UBL invoice has type 384.
Independent XML formats keep their own checks. The provider can still
apply additional requirements.

The [Peppol releases](https://docs.peppol.eu/poacc/billing/3.0/2026-Q4/release-notes/)
switch from 3.0.22 to 3.1.0 at midnight in Bratislava on 22 February 2027.
The validation date determines the release, regardless of invoice date.
The Slovak SK-R-001 through SK-R-007 rules are warnings in 3.1.0.
Each report shows up to 100 findings, with errors first. Errors block
issue and delivery. A validator outage also prevents either operation.

The draft review covers the release and its findings. A change requires
a fresh review. The finalized revision keeps the checked XML and original
report together. On delivery Kompress checks those exact bytes again using
the current rules. A new finding can prevent delivery while leaving the
issued XML and original report unchanged.

## Sending a Slovak non-financial correction

Create a separate invoice row with its own number and issue date. Set
`Type code` to `384`, enter the 380 invoice's `Original invoice number`
(BT-25) and optionally its `Original issue date` (BT-26). The SK preset
maps these to the invoice document reference under `cac:BillingReference`.
Add the same fields to custom mappings. Keep the original row intact.
Exclude 384 rows from any custom automatic posting rules on these tables.
A non-financial correction does not create another amount owed.

Kompress compares the correction against exactly one issued 380 XML or
accepted standalone 380 send in this profile. Both parties must be Slovak
and their electronic addresses must match. Use the same source table and
include all original source tables in the current authorized selection.
Missing or ambiguous originals, changed amounts and unsupported changes
block the correction. Review each before and after value, especially any
bank details, before issuing or sending.

Issuing a document freezes the comparison and original XML digest with
the new revision. For a standalone send, pass the checked
`review_sha256` in `correction_review_sha256`. Changes to the XML,
destination, validation report or comparison require another review.

## Recovering an outgoing submission

The server saves the XML and attempt before transmission, then records the
provider response before archiving. Acceptance means the provider took the
submission for processing. If the requested archive is still missing, use
**Archive saved XML** in Deliveries. It reuses the saved bytes and never
sends the invoice. Retrying an existing archive returns the same entry.

An uncertain result blocks a different issued revision. An exact retry is
available for a failed SAPI submission while that issue is still current,
its route and request bytes match, and the original 24 hour key lifetime has
more than the 10 minute submission timeout remaining. Each retry has its own
history row. Standalone sends and plain HTTP have no such replay guarantee.

For unresolved submissions, verify the result with the original provider.
Refresh Deliveries and record their decision and supporting reference. Supply
the provider document ID for a SAPI acceptance. A pending attempt becomes
eligible for verification after 15 minutes. Time alone never releases it.
Reconciliation requires read access to every original source and update
access to the source root. The server records the editor, timestamp, prior
status and evidence. Only a verified refusal releases the reservation for
a new send. An accepted issued invoice remains protected across revisions.

## How to connect (user steps)

1. Apply the "SK eFaktúra" preset (or create a channel).
2. Edit the channel, pick the access point, enter `client_id`, `client_secret`
   (from the provider's portal) and your Peppol ID `0245:<DIČ>`.
3. "Test connection" signs in and reads the inbox.
4. Send invoices as before; "Receive now" pulls incoming ones.

For a trial without a contract pick **SAPI-SK test service**; it fills the public
demo credentials.

## Providers

| Provider | Base URL | Verified |
|---|---|---|
| SAPI-SK test service | `https://www.sapi-sk.sk/sapi` | Full: sign-in, send (202 + `providerDocumentId`), idempotent resend, inbox listing, fetch, acknowledge |
| eFaktura.sk | `https://api.efaktura.sk/sapi` | Sign-in endpoint answers SAPI-SK error `SAPI-AUTH-001` to wrong credentials |
| ePošťák | `https://epostak.sk/sapi/v1` | Same as above |
| Fakturix | `https://api.fakturix.sk/api/v1/sapi` | Token endpoint exists; answers OAuth-style `invalid_client` (handled) |
| APEX (Asseco) | sandbox `https://api.sandbox.apex.qasida.sk` | Not added: SAPI path/auth not confirmed |

Real providers need a contract and credentials, which we do not have, so only
the test service was used end to end.

## Provider-specific findings

- The SAPI-SK test service lists inbox documents by their **invoice number**
  (`documentId`) but fetches them only by its internal id (`doc_…`) from its
  seeding helper. eFaktura's documentation states the listed `documentId` is the
  id to fetch and acknowledge with, which is what the client uses (it also
  prefers a `providerDocumentId` field if a provider adds one). Against the test
  service this means listed samples come back as "stays waiting" failures; the
  fetch/acknowledge path was verified with the seeded ids.
- The test service and eFaktura return `refresh_token`; the client simply signs
  in again with client credentials when the 15-minute token ends, which every
  provider supports.
- ePošťák documents scope `documents:send documents:read`, the standard says
  `document:send document:receive`. Scope is optional, so none is sent.
- eFaktura deduplicates by content hash even with a new `Idempotency-Key`; a
  "resend" of identical XML returns the original `providerDocumentId`.
- SAPI-SK 202 means technical receipt only. SAPI-SK 1.0 has no status endpoint
  for Peppol delivery (MLS/invoice response); providers expose that in their own
  portals or webhooks. That status is therefore not tracked.

## Why other providers cannot be generic

From their published OpenAPI specs:

| | Storecove | e-invoice.be | SAPI-SK |
|---|---|---|---|
| Auth | static Bearer API key | static Bearer API key | OAuth2 client credentials |
| Send | `POST /document_submissions`, UBL **base64** inside JSON with `legalEntityId`, routing `eIdentifiers` | two steps: multipart upload `POST /api/documents/ubl`, then `POST /api/documents/{id}/send?…` | one JSON envelope with metadata |
| Status | evidence per submission | document `state` DRAFT/TRANSIT/FAILED/SENT | none in 1.0 |
| Receive | pull webhook queue, then `GET /received_documents/{guid}/original`, `DELETE` the webhook | paged inbox, UBL via signed URL | paged list, get, acknowledge |

The existing `http_post` protocol already covers any service that accepts the
raw XML in one POST with static headers (API key, Bearer). Anything else needs a
protocol adapter like `sapi.rs` (about 400 lines). Adding one is a new `Protocol`
variant plus its client; nothing else in the module changes.

## Still not covered

The certified provider handles reporting to Finančná správa. Tracking
reporting and delivery outcomes and verifying archive retention remain
separate work.

## Tests

Run 2026-10-13 against the test database from `.env_test`.

- `cargo test -p server --lib --features full -- modules::einvoicing modules::xml`:
  **19 passed**, 1 ignored (the live test below). New:
  `a_sapi_sk_channel_sends_and_receives` runs against a local stub that behaves
  like a SAPI-SK access point. It covers:
  - wrong secret → `SAPI-AUTH-001`;
  - a refused token is renewed once, then one token serves every call;
  - the send envelope, headers and checksum;
  - 400 → rejected, 429 → failed (retry later);
  - a sender that is not the channel's participant is refused before sending;
  - receiving over two pages: an invoice, a credit note read by the credit
    note mapping, a document addressed to another company kept but not
    imported, archiving, a document the access point cannot hand over;
  - a repeated listing only acknowledges again and keeps nothing twice;
  - invalid channel settings are refused.

  `older_blueprint_channels_post_as_is` covers older blueprints.
- Live, `the_sapi_sk_test_service_answers` (`--ignored`), against
  `https://www.sapi-sk.sk/sapi` using only the provider entry:
  ```
  test: token 900 s, inbox readable true
  send: 202 doc_l5m641tktfhgp7va {"providerDocumentId":"doc_l5m641tktfhgp7va","status":"ACCEPTED",...}
  receive: 0 kept, failures [("INV-2026-1004", "HTTP 404: SAPI-PROC-002 Document INV-2026-1004 not found or not accessible"), ...]
  fetch doc_czi0o5d36te4: "INV-2026-1000" from "0245:5551234567"
  acknowledged doc_czi0o5d36te4
  test result: ok. 1 passed
  ```
  The receive failures are the test service quirk described above. The listed
  documents stay waiting and nothing is acknowledged wrongly.
- Not run: the desktop client (its AGENTS.md forbids builds and checks there) and
  the user's running server (it was not restarted; it picks the changes up with
  the migration on its next start).

## Sources

- SAPI-SK: https://www.sapi-sk.sk (spec https://www.sapi-sk.sk/openapi.json)
- eFaktura.sk: https://developers.efaktura.sk/docs/sapi-overview, https://developers.efaktura.sk/sk/docs/sapi-send-receive, https://developers.efaktura.sk/sk/docs/sapi-auth
- ePošťák: https://epostak.sk/api/docs
- Fakturix: https://fakturix.sk/en, https://app.fakturix.sk/api-docs.html
- APEX: https://asseco-peppol.com/developer/en/
- Storecove: https://www.storecove.com/docs/ (https://api.storecove.com/api/v2/openapi.json)
- e-invoice.be: https://api.e-invoice.be/api/openapi.json
- Slovak mandate (from 1 Jan 2027, Act 385/2025): https://edicomgroup.com/blog/slovakia-continues-to-advance-its-einvoicing-project, https://www.vatupdate.com/2026/02/02/briefing-document-podcast-e-invoicing-in-slovakia/, https://ec.europa.eu/digital-building-blocks/sites/spaces/DIGITAL/pages/467108899/eInvoicing+in+Slovakia
