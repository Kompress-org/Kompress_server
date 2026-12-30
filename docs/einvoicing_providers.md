# Connecting a digital postman

In **E-invoicing → Digital Postman**, choose the access point that serves the
company. Every year uses the same current postman in **global**. Give each
connection a name you will recognize in **Received** and the delivery history.
Use the name filter in either list to see invoices from a particular postman.

**Switch postman** checks the new account and collects waiting invoices from
the old one before switching. If collection fails, retry or choose **Switch
anyway**. Invoices still waiting at the provider will need **Use again** and
then **Refresh** under **Received**. A failed connection leaves the current account in place.

Open **Previous postmen** to see earlier invoices or to use an account again.
Old deliveries still get status updates, proof of delivery and archive entries.
If several accounts were active, choose one with **Use again** before receiving
invoices. Kompress never picks an account based on its name.

| Channel | Credentials | Receive | Delivery tracking |
|---|---|---|---|
| [iPoštár](https://ipostar.app/vyvojari) | Company REST API key | Changes since the saved cursor, including pending and rejected documents | Transfer status, MLS, evidence JSON and available AS4 receipt XML |
| [SAPI-SK](https://www.sapi-sk.sk) | OAuth `client_id` and `client_secret` | Waiting documents with explicit acknowledgement | Submission status and provider document ID |

## Issue an outgoing invoice manually

**Outgoing invoices** works with the invoice tables and layouts in the profile.
You can use the Slovak preset without connecting a postman. The same steps
apply to invoices entered by hand, imported records and invoices from orders.

1. Select the draft. Check **Issue date** and edit it on the invoice if needed.
   A connected order can set the initial date. Subsequent changes to the order
   preserve your choice. Choose a PDF template if several are available.
   Preview or download the PDF and XML. Preview creates no Documents draft,
   takes no issue lock and contacts no postman.
2. Choose **Mark as issued** and review the confirmation. An unavailable file has a
   reason. Confirm explicitly to issue with only XML, only PDF or the invoice
   data alone. Errors from [local validation](peppol_validation.md) require
   a separate confirmation. A changed invoice, source, layout or report
   requires another review.
3. Issuance freezes the data and archives it together with the original files
   that were available. The issued record, its source closure and the archive
   entries commit together. A connection with `seal_source` seals the order.
   Only a configured `on_issue` posting changes its status or posting date.
   A failed closure leaves the order open and creates no issue.
4. Send the invoice outside Kompress. After doing so, choose **Mark as sent**.
   Kompress records who marked it and when. Repeating the action preserves
   the first declaration. The provider delivery history is unchanged.

### Other documents on the same invoice

A profile can use an attached template to issue a delivery note or another
document from the same invoice rows, before or after invoice issue. Each
document keeps its own output. These actions leave the invoice status, order,
archived originals and provider history unchanged.

Earlier PDF-only invoices remain in their own history through the original
document reference. A template choice on an old provider submission does
not identify an issued PDF. Look up independent copies in Documents.

### Download an issued invoice

An existing original always downloads byte for byte from Legal Archive.
If the PDF was missing, attach a suitable text template later and select
it on the issued invoice. A newly available XML mapping can also render
a missing XML file. These copies use only the saved invoice data. If a
layout needs a field that the snapshot lacks, choose another layout.
Producing a later copy leaves the original files and issue history intact.

An earlier delivery that is pending or uncertain still protects the record
against duplicate issuance. Check the original provider's result before
reconciling it. Kompress continues to receive invoices and track previous
deliveries. A later provider acceptance never issues a PDF automatically.

See [Invoice details](einvoicing_details.md) for additional billing fields and
[Document types and channels](einvoicing_billing_types.md) for debit notes,
factoring, Self-Billing and corrections.

## Set up iPoštár

1. Open **E-invoicing → Digital Postman** with permission to manage shared
   tables. Select **iPoštár** and keep or edit its suggested name.
   **Connect** sets up the invoice tables and document layouts automatically.
2. In the iPoštár customer zone under **Prepojenie s ERP**, generate a
   company REST key (`ipk_…`). Paste it into **API key** and choose **Connect**.
   An Agent API key (`agk_…`) uses a different protocol.
3. Kompress checks the proposed key with iPoštár and checks inbox access
   with the returned Peppol ID before saving the connection. A failed
   check leaves the previous settings untouched. If no ID is available,
   enter the full ID from the account overview. If iPoštár cannot confirm
   it, ask the provider to register it. A restricted key may lack inbox
   access. The test sends no invoice and does not establish that the
   account can send.
4. Verify the company, Peppol ID and **Sandbox** or **Production** badge.
   Received invoices [arrive by themselves](receiving_invoices.md).
   Outgoing invoices stay manual in either environment.

Use **Rename** to update the name throughout both lists. The iPoštár
address is fixed at `https://ipostar.app/api/v1`.

### Preview an invoice for two chairs

Use a test profile with the Slovak preset and synthetic data.
You can also [enable local checks](peppol_validation.md#set-up-and-test-in-kompress).
Use **Record → New row** and **Save** in this order. The link picker uses
saved record IDs for **Seller**, **Buyer**, **Invoice** and **VAT row**. Keep the IČO
and invoice number in their own fields.

| Table | Enter these values | UBL result |
|---|---|---|
| 1. `einvoice_adresar` | Create two rows with **Nazov**, **Ulica**, **Mesto**, **PSC**, **Stat**. Set **Currency code** to EUR on both rows for this example. A is `Kompress Sandbox A`, `Testovacia 1`, `Bratislava`, `81101`, `SK`. B is `Kompress Sandbox B`, `Testovacia 2`, `Žilina`, `01001`, `SK`. | Supplier and customer names and addresses |
| Both party rows | Use the ten digits of a sample DIČ in both **DIC** and **Electronic address**. Set **Electronic address scheme** to `0245`, **ICO** (test IČO) to `12345679`, **Registration ID scheme** to `0158` and **IC DPH** to `SK<DIČ>`. | `EndpointID` uses **Electronic address** and its `schemeID`. Legal and VAT identifiers map to separate `CompanyID` elements. |
| 2. `einvoices` | Link **Seller** to A and **Buyer** to B. Keep the seller’s default currency for this example. Use a fresh **Number** such as `KOMPRESS-CHAIRS-1`, today for **Issue date**, **Delivery date** and **Due date**, **Type code** `380`, **Buyer reference** `SANDBOX`. | Invoice `ID`, parties and dates |
| `einvoice_accounts` | Link **Invoice** to the saved invoice. Enter **Payment means** `10`. | `PaymentMeansCode` |
| 3. `einvoice_vat` | Link **Invoice** to the saved invoice. **VAT category** `S`, **VAT rate** `23`, **Taxable amount** 20.00 EUR, **Tax amount** 4.60 EUR. | One `TaxSubtotal` |
| 4. `einvoice_lines` | Link **Invoice** to the same invoice and **VAT row** to the row from step 3. **Line ID** `1`, **Item** `Stolička`, **Quantity** `2`, **Unit** `H87`, **Unit price** 10.00 EUR, **Price base quantity** 1, **Line amount** 20.00 EUR. | One `InvoiceLine` with VAT category `S` and rate `23` from the linked row |

Each line takes its VAT category and rate from its **VAT row**.
On `einvoices`, enter 20.00 EUR for both **Line total** and **Tax exclusive total**,
4.60 EUR for **Tax total** and 24.60 EUR for both **Tax inclusive total** and **Payable amount**.
The preset stores these values as supplied.

Create one VAT row per combination of rate, category and reason on each
invoice. For exemptions and reverse charge, enter **Exemption reason code**
(BT-121), **Exemption reason** (BT-120), or both. Leave both blank for
normal rates, including the chairs.

Set **Currency code** on the seller in `einvoice_adresar` to prefill new
invoices. Choose or change it on `einvoices` before adding VAT rows and
lines. Each invoice uses one currency throughout. Its line amounts, VAT and totals
round to that currency’s precision, including whole yen for JPY.
Credit notes start in the original invoice's currency. Import keeps
the document currency and amounts. Link each imported line to its
VAT row before issuing that invoice.

Open **Outgoing invoices** and preview the XML. Verify the two matching
endpoints and the **24.60 EUR** payable. Preview leaves the draft editable.
It does not put a copy in the postman's inbox.

To generate this XML locally without an API key, use a SQLx test database
and set `IPOSTAR_SANDBOX_XML_PATH` to a file that does not yet exist.
The test simulates delivery and checks that PostgreSQL stores one inbox
entry with the exact XML and a link to the invoice even after a duplicate arrival.

```sh
IPOSTAR_SANDBOX_XML_PATH=chairs.xml cargo test -p server --lib modules::einvoicing::tests::database::ipostar::blueprint_chairs_xml -- --exact
```

### Developer tools for testing the sandbox

The optional integration suite sends sample documents to a real sandbox.
These test-only operations are unavailable in the desktop and production server.

[Register a sandbox account](https://ipostar.app/zona/register?sandbox=1).
Copy the Peppol ID from the account overview and generate a REST API key
under **Prepojenie s ERP**.

Use the project’s Nix shell or install Cargo, SQLx CLI and PostgreSQL.
The sandbox suite works without `KOMPRESS_PEPPOL_VALIDATORS`. To include
[local Billing checks](peppol_validation.md), export the absolute path to the
validator in that variable. If no local report blocks the invalid sample,
the suite checks its rejection at the provider’s validation endpoint without
submitting the sample for delivery.

In the server directory, run `make test_ipostar`. Enter the ID and key when
prompted (the key is hidden), or supply them through
`IPOSTAR_SANDBOX_PARTICIPANT` and `IPOSTAR_SANDBOX_API_KEY`.

The test uses temporary PostgreSQL data and verifies the sandbox before
sending. It validates EUR, CZK and JPY invoices and checks VAT, rounding
and optional fields. After delivering an invoice for two chairs, it selects
the original invoice and credits one chair. It also issues a separate
invoice and corrects its buyer address. Invoices (380), credit notes (381)
and corrections (384) use `einvoices` and the same postman
in `global`. The test reads incoming documents from `received_invoices`.

The test also checks simulated delivery outcomes, duplicates and incoming
supplier invoices. It compares the returned XML and table values with the
originals. Each run uses new numbers and leaves the synthetic documents in
the sandbox account.

### Change or rotate credentials

Choose **Change key**, paste the replacement and save it. Kompress checks
the key before replacing it. A refusal leaves the existing account intact.
The server returns credential names with empty values. It sends the
key only in the `X-API-Key` header. Exported blueprints omit secrets and
a copied profile starts with its iPoštár channels disabled and without keys.

Before exchanging documents, Kompress checks the account's participant
and pins its environment when connecting. Rotation for the same company and
environment keeps the delivery history. A different key may see other
received documents, so Kompress goes through the inbox again from the start.
Known invoices stay as they are. For another
participant, provider or environment, use **Switch postman**. The sandbox
account and all its invoices keep the **Sandbox** label.

### Activate a sandbox account

iPoštár can activate a sandbox account for production. Kompress notices it
the next time it contacts the account. **Digital Postman** then offers
**Connect production account** with a name you can change.
It connects the same account with the saved key as a new postman, so sandbox
and real invoices never share a connection. The sandbox connection stays in
the history. Its invoices that iPoštár confirmed as sandbox ones and that were
still on their way are let go, because they issued nothing, and their orders
are free again. An invoice whose answer was lost, or that came just when the
account was activated, may be a real one. It stays uncertain until a person
looks at iPoštár and records the result. Kompress compares the document. A real
invoice moves to the production connection. One that was only a try ends
as tested, and its order is free again.

## Set up SAPI-SK

Select a listed SAPI-SK access point or **Other SAPI-SK provider**. Check
the provider's HTTPS base URL and enter the OAuth client credentials and
your Peppol ID. Select **Connect**. Kompress requests a
fresh token and, with a participant ID, checks the inbox. Leave transport
headers such as `Authorization`, `Content-Type`, `Idempotency-Key` and
`X-Peppol-Participant-Id` to Kompress.

For MRP, create a [SAPI client](https://ap.mrp.sk/manual/users/nastavenia/sapi-klienti.html)
for each company and use the [integration guide](https://test.ap.mrp.sk/manual/integrators/)
and [OpenAPI contract](https://test.ap.mrp.sk/api-docs) to configure access.
The SAPI-SK test service fills public demo credentials. Use only sample data.

## Outgoing API

- `ListPreparedInvoices` with an empty channel lists unissued records.
  `PreviewOutgoingInvoice` returns the XML, PDF rendering inputs, local
  findings and a review hash. The desktop renders the PDF locally.
- `IssueOutgoingInvoice` checks the hash again and takes the exact reviewed
  PDF bytes. The authenticated request may include a PDF up to 32 MiB.
  `confirm_missing_file` and `accept_validation_errors` are independent.
- `ListIssuedInvoices` and `GetIssuedInvoice` use the invoice and source
  table permissions. A separate Legal Archive grant is unnecessary.
  `MarkInvoiceSent` additionally requires update access to the invoice table.
- The server refuses legacy check, send and PDF issue calls, remote customer
  lookups and sandbox invoice uploads. It does not submit outgoing XML to a
  provider for validation.

## Read the delivery status

These statuses apply to existing provider submissions. Manual issues and
manual send declarations have a separate history.

When iPoštár returns a matching document ID, environment and transfer in a
successful response, Kompress keeps the invoice locked as **Submitted**.
Even an immediate final status waits for verification against the exact XML.
The interval between checks is a quarter of the time since submission,
with a minimum of ten seconds. For waiting invoices the interval is capped
at one hour, including after a failed check. Each round checks waiting invoices across
all profiles first, then up to ten settled transfers, least recently checked
first. Checks continue until settlement. For seven days from submission
the server also checks for missing MLS responses, evidence and receipts.
The [iPoštár change feed](https://ipostar.app/vyvojari) keeps tracking later
changes without an age limit. About once a minute the server reads
`GET /invoices` for each current or previous account with local deliveries,
starting with `updatedSince` and continuing with the account's saved cursor.
Each pass takes up to ten pages of 100 changes through the shared request
limiter. The cursor and pending checks commit together. Only matching local
deliveries are checked, and the original XML must match before an MLS refusal
is applied. A failed transfer has no AS4 receipt. Tracking never resends XML.
SAPI-SK has no status endpoint. Its acceptance still seals and archives the invoice.

| Signal | Interpretation |
|---|---|
| `QUEUED` or `SENDING` | Processing or transfer is in progress. |
| `SENT` | The receiving access point acknowledged the AS4 transfer. Production invoices are sealed and archived. |
| `FAILED` | The production invoice was issued and remains sealed. Give the buyer the same XML from the legal archive another way, for example by email. |
| `ISSUED` | The provider stored the document without sending it. You can unlock it. |
| MLS | A separate message-level response may be positive, negative or absent. A negative MLS shows a warning and keeps the seal. |
| Sandbox | Both SENT and FAILED end as Tested. You can unlock the record or send it through a production channel. Neither result seals or archives the invoice. |

Neither AS4 nor MLS establishes business approval, payment or tax reporting.
**Tax reporting remains unconfirmed.** Check the provider's records separately.

Before attaching iPoštár evidence, Kompress compares the downloaded XML
with the saved submission and checks the account, document ID, environment
and routing. Missing or invalid evidence or receipts do not delay settlement
or MLS updates. Kompress keeps the last verified files. The latest stored JSON and available receipt XML can be saved
from the detail panel. Status history shows up to 50 entries. Kompress
checks stored evidence digests on retrieval. It does not validate the
provider's XML signature or certify retention. E-invoicing requires the legal
archive module. Kompress automatically archives the original XML when a production
transfer settles, on SAPI-SK acceptance and on receipt, even when import fails. Retention runs through
31 December ten years after the latest issue, tax point or delivery year
in the XML. Without a readable date, Kompress uses the current year.

## Issuing a credit note (dobropis)

Use a credit note when goods come back or the price of an issued invoice
goes down. Create another `einvoices` row, normally type 381. Link the
original in `einvoice_references` with **Purpose** `change`. For a document
issued elsewhere, enter the original number and optional date directly.
Give the credit note its own `einvoice_vat` and `einvoice_lines` rows.
If you start from a copy, replace the original amounts with the credited
line amounts, VAT bases, VAT amounts and document totals. Editing the
returned quantity alone leaves the original amounts in place.

Enter the returned quantity as a positive number. One returned chair at
20.00 EUR gives 20.00 EUR before VAT, 4.60 EUR in VAT and 24.60 EUR in total.
Create one VAT row for each original VAT row that is affected. The rate is
the one from the original invoice, as section 25(7) of the VAT Act requires.

For a later discount, type the difference as the **Unit price**.
Review and issue the credit note manually. The
original invoice number is mandatory. Send the credit note within
**15 days after the end of the calendar month** in which the reason arose.
For goods returned on 3 February that is 15 March. Track the deadline and
check the quantity against the original sale yourself.

## Correcting a Slovak invoice

For a nonfinancial correction, use a full [type 384 document](einvoicing_details.md#correct-nonfinancial-details)
with a new number and issue date. Review and issue the correction manually.

## Reconcile a previous submission

A lost answer may mean the provider received the invoice. The server
keeps the original XML and reservation and does not retry the submission.
For an uncertain attempt, check the original provider's records before
using **Record provider confirmation**. Supply the provider document ID for
an acceptance and record the supporting reference. For iPoštár, Kompress
also compares the original XML and routing before applying the verified
transfer result. A duplicate number alone cannot confirm a match.

Submitted invoices stay locked until verification. Reconciliation requires
read access to every original source and update access to the source root.
The server records the editor, timestamp, prior status and evidence.
An accepted record remains protected across channels.

## Implementation and provider limits

The server's standalone [`digital-postman` crate](../crates/digital-postman/)
contains the two network adapters, bounded responses, validation reports
and typed submission outcomes.
[The server](../src/modules/einvoicing/postman/) maintains the channel
identity, review integration, inbox checkpoints and delivery tracking.
`ListProviders` reports supported capabilities and credential names.
`PutChannel` takes `PROTOCOL_IPOSTAR` with `credentials["api_key"]` or
`PROTOCOL_SAPI_SK` with `client_id` and `client_secret`. Send a `ChannelSelection`
with the change, target ID, up to 64 expected active account IDs and waiting policy.
Start with `WAITING_POLICY_FETCH`. Only choose `WAITING_POLICY_SWITCH_ANYWAY`
after the person confirms an `inbox_pending` result. If the result is
`participant_required`, ask for the Peppol ID. A `rejected` result explains
why the selection stayed unchanged. A `saved` result includes the masked
channel and, except for a rename, the connection test.

`ListChannels` pairs each channel with its account ID and environment.
Anyone who can list the postmen can request previous account totals with
`include_history`. The current account reports whether the caller can read
the credit of a submission or set the credit warning. Both operations check
these permissions again when used.
An empty channel filter lists history across all postmen. Start
`ListDeliveries` with `before_id` zero, then pass each nonzero
`next_before_id` as `before_id`. `GetDeliveryXml` checks source permissions
and returns the original submission, including a sandbox submission.
`GetReceivedDocument` reads the saved XML and transfer evidence.
`GetReceivedEnvelope` and `GetInvoicePdf` of a received document answer from the
saved copy, without the postman. Only when there is none yet, or it is damaged,
they fetch it from `/inbox/{id}/sbd` or `/inbox/{id}/pdf` with the postman the
document came through, even after switching, and keep it.
`TestChannel` returns the participant, environment and inbox access.
`GetDeliveryEvidence`
reads stored data without contacting the provider.

The [iPoštár API guide](https://ipostar.app/vyvojari) does not give a
complete response schema for `GET /account`. The connector reads
`peppol_id` and can derive the Slovak ID from a ten-digit
`dic`. It reads `sandbox` or requests the environment from `GET /validator`.
Missing or mismatched identity and unknown environments block exchange.

## SAPI-SK providers

| Access point | Base URL |
|---|---|
| MRP Digitálny poštár | `https://ap.mrp.sk/sapi` |
| SAPI-SK test service | `https://www.sapi-sk.sk/sapi` |
| eFaktura.sk | `https://api.efaktura.sk/sapi` |
| ePošťák | `https://epostak.sk/sapi/v1` |
| Fakturix | `https://api.fakturix.sk/api/v1/sapi` |

- The SAPI-SK test service lists inbox documents by their **invoice number**
  (`documentId`) but fetches them only by its internal id (`doc_…`) from its
  seeding helper. eFaktura's documentation states the listed `documentId` is the
  id to fetch and acknowledge with, which is what the client uses (it also
  prefers a `providerDocumentId` field if a provider adds one). The test service may leave
  listed samples waiting when those IDs differ.
- The client renews OAuth credentials before token expiry and once on HTTP 401.
- ePošťák documents scope `documents:send documents:read`, the standard says
  `document:send document:receive`. Scope is optional, so none is sent.
- eFaktura deduplicates by content hash even with a new `Idempotency-Key`.
  Resending identical XML returns the original `providerDocumentId`.
- SAPI-SK 202 means technical receipt only. SAPI-SK 1.0 has no status endpoint
  for Peppol delivery. Consult the SAPI provider’s portal for later events.

## Other access point protocols

| | Storecove | e-invoice.be | SAPI-SK |
|---|---|---|---|
| Auth | static Bearer API key | static Bearer API key | OAuth2 client credentials |
| Send | `POST /document_submissions`, UBL **base64** inside JSON with `legalEntityId`, routing `eIdentifiers` | two steps: multipart upload `POST /api/documents/ubl`, then `POST /api/documents/{id}/send?…` | one JSON envelope with metadata |
| Status | evidence per submission | document `state` DRAFT/TRANSIT/FAILED/SENT | none in 1.0 |
| Receive | pull webhook queue, then `GET /received_documents/{guid}/original`, `DELETE` the webhook | paged inbox, UBL via signed URL | paged list, get, acknowledge |

Additional providers with their own protocols
need a typed adapter and matching configuration and capability declarations.

## Connector tests

Run the local iPoštár fixture and loopback tests from the workspace root.

```sh
cargo test -p digital-postman --lib ipostar::tests::
```

The optional sandbox account probe sends only GET requests to the fixed
iPoštár endpoint. It checks the expected participant and sandbox environment.
Supply `IPOSTAR_SANDBOX_API_KEY` and `IPOSTAR_SANDBOX_PARTICIPANT` through
a private process environment. Keep keys out of command history and logs.

```sh
cargo test -p digital-postman --lib ipostar::tests::sandbox_account_smoke -- --ignored --exact
```

This probe does not test validation, submission, receipt retrieval or
production access.

## Sources

- [iPoštár REST API](https://ipostar.app/vyvojari)
- SAPI-SK: https://www.sapi-sk.sk (spec https://www.sapi-sk.sk/openapi.json)
- eFaktura.sk: https://developers.efaktura.sk/docs/sapi-overview, https://developers.efaktura.sk/sk/docs/sapi-send-receive, https://developers.efaktura.sk/sk/docs/sapi-auth
- ePošťák: https://epostak.sk/api/docs
- Fakturix: https://fakturix.sk/en, https://app.fakturix.sk/api-docs.html
- APEX: https://asseco-peppol.com/developer/en/
- Storecove: https://www.storecove.com/docs/ (https://api.storecove.com/api/v2/openapi.json)
- e-invoice.be: https://api.e-invoice.be/api/openapi.json
- Slovak mandate (from 1 Jan 2027, Act 385/2025): https://edicomgroup.com/blog/slovakia-continues-to-advance-its-einvoicing-project, https://www.vatupdate.com/2026/02/02/briefing-document-podcast-e-invoicing-in-slovakia/, https://ec.europa.eu/digital-building-blocks/sites/spaces/DIGITAL/pages/467108899/eInvoicing+in+Slovakia
