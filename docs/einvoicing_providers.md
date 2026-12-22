# Connecting a digital postman

In **E-invoicing → Digital Postman**, choose the access point that serves the
company in the current profile. Each channel uses one provider. Kompress
never switches providers after an error.

| Channel | Credentials | Receive | Delivery tracking |
|---|---|---|---|
| [iPoštár](https://ipostar.app/vyvojari) | Company REST API key | Changes since the saved cursor, including pending and rejected documents | Transfer status, MLS, evidence JSON and available AS4 receipt XML |
| [SAPI-SK](https://www.sapi-sk.sk) | OAuth `client_id` and `client_secret` | Waiting documents with explicit acknowledgement | Submission status and provider document ID |
| HTTP POST | Custom headers | Send only | HTTP result |

Both digital postmen must validate the exact XML before submission. Use
HTTP POST only for independent XML contracts. Peppol Billing documents and
UBL type 384 corrections require a digital postman.

## Set up iPoštár

1. Open the company's profile with permission to manage table structure.
   Apply the SK eFaktúra preset if you need the tables, format and XML
   mapping. Edit its unused **eFaktúra** channel or choose **Add channel**.
2. Select **iPoštár** under **Access point**. For the preset use
   **Peppol BIS Billing 3.0 (SK eFaktúra)** and **Peppol invoice**.
   The endpoint is fixed at `https://ipostar.app/api/v1`. Custom endpoints
   and headers are disabled for this connector.
3. Generate an account REST key (`ipk_…`) in the iPoštár customer zone
   under **Prepojenie s ERP**. Enter it in the API key field. An Agent API
   key (`agk_…`) uses a different protocol and cannot be used here.
4. Leave **Enable this channel** unchecked and choose **Save and test
   connection**. If the Peppol ID is blank, the test only looks up the
   account and environment. Verify the returned company, participant and
   sandbox or production status against the account overview.
5. Choose **Use Peppol ID** or enter the company's participant ID,
   usually `0245:<DIČ>`, and test again. This test also checks inbox access.
   A restricted key can have a readable account and no inbox access.
   A successful test sends no invoice and does not establish that the
   account can send.
6. Enable the channel and save it when ready. Use **Receive now** to
   start the [inbox sync](incoming_invoice_review.md). Select **Send**
   only when ready to submit the full invoice.

Start with a sandbox account and synthetic invoices. The
[iPoštár sandbox](https://ipostar.app/vyvojari) simulates transfer to your
own participant or `0245:9999999999`. Test a transfer failure with
`0245:9999999998` or a negative MLS with `0245:9999999997`. Sandbox
receipts are unsigned samples. Keep production and sandbox on separate
channels.

### Send an invoice for two chairs to your own sandbox inbox

Under **E-invoicing → Ready-made setups**, select **Apply** for
[`sk-efaktura-peppol-bis3`](../src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json)
once. Configure **eFaktúra** as above and confirm **Sandbox (simulated)**.
Use **Record → New row** and **Save** in this order. The link picker uses
saved record IDs for **Seller**, **Buyer** and **Invoice**. Keep the IČO
and invoice number in their own fields.

| Table | Enter these values | UBL result |
|---|---|---|
| 1. `einvoice_parties` | Create two rows with **Name**, **Street**, **City**, **Postal code**, **Country**. A is `Kompress Sandbox A`, `Testovacia 1`, `Bratislava`, `81101`, `SK`. B is `Kompress Sandbox B`, `Testovacia 2`, `Žilina`, `01001`, `SK`. | Supplier and customer names and addresses |
| Both party rows | From your sandbox `0245:<DIČ>`, enter the ten digits in both **Tax ID** and **Electronic address**. Set **Electronic address scheme** to `0245`, **Registration ID** (test IČO) to `12345679` and **VAT ID** to `SK<DIČ>`. | `EndpointID` uses **Electronic address** and its `schemeID`. Legal and VAT identifiers map to separate `CompanyID` elements. The seller's **Tax ID** is a second `PartyTaxScheme` with scheme `TAX`. |
| 2. `einvoices` | Link **Seller** to A and **Buyer** to B. Use a fresh **Number** such as `KOMPRESS-CHAIRS-1`, today for **Issue date**, **Delivery date** and **Due date**, **Type code** `380`, **Currency code** `EUR`, **Buyer reference** `SANDBOX`, **Payment means** `10`. | Invoice `ID`, parties, dates and `PaymentMeansCode` |
| Same invoice row | **Line total** and **Tax exclusive total** `20.00`, **Tax total** `4.60`, **Tax inclusive total** and **Payable amount** `24.60`. | `TaxTotal` and `LegalMonetaryTotal` |
| 3. `einvoice_lines` | Link **Invoice** to the saved invoice. **Line ID** `1`, **Item** `Stolička`, **Quantity** `2`, **Unit** `H87`, **Unit price** `10.00`, **Line amount** `20.00`, **VAT category** `S`, **VAT rate** `23`. | One `InvoiceLine` |
| 4. `einvoice_vat` | Link **Invoice** to the same invoice. **Taxable amount** `20.00`, **VAT category** `S`, **VAT rate** `23`, **Tax amount** `4.60`. | One `TaxSubtotal` |

In **E-invoicing → Check and send**, select **eFaktúra** and enter the
`einvoices` row's **Record ID**. **Check** builds and displays the XML
locally. Verify the two matching endpoints and the **24.60 EUR** payable.
**Send** transmits the XML to iPoštár for validation and submission.
After simulated delivery, choose **Received documents → Receive now**
and open the invoice's **Original XML**. **Refresh** reloads the stored
list only. Receiving neither approves the invoice nor posts a journal.

To generate this XML locally without an API key, use a SQLx test database
and set `IPOSTAR_SANDBOX_XML_PATH` to a file that does not yet exist.
The test simulates delivery and checks that PostgreSQL stores one pending,
unposted inbox entry with the exact XML even after a duplicate arrival.

```sh
IPOSTAR_SANDBOX_XML_PATH=chairs.xml cargo test -p server --lib modules::einvoicing::tests::database::ipostar::blueprint_chairs_xml -- --exact
```

The optional [server test](../src/modules/einvoicing/tests/database/ipostar.rs)
**sends one invoice**. With SQLx test database access, privately set
`IPOSTAR_SANDBOX_API_KEY`, `IPOSTAR_SANDBOX_PARTICIPANT` and a fresh
`IPOSTAR_SANDBOX_REFERENCE` (up to 40 ASCII letters, digits or hyphens).
Use an empty sandbox inbox or set `IPOSTAR_SANDBOX_PREVIOUS_REFERENCE`
to a previous copy of this example. From the workspace root run

```sh
cargo test -p server --lib modules::einvoicing::tests::database::ipostar::sandbox_blueprint_round_trip -- --ignored --exact --nocapture
```

### Change or rotate credentials

Disable the channel, replace its API key, then test the saved settings
before enabling it again. A blank key retains the stored key for the same
route. The server returns credential names with empty values. It sends the
key only in the `X-API-Key` header. Exported blueprints omit secrets and
a copied profile starts with its iPoštár channels disabled and without keys.

Before exchanging documents, Kompress checks the account's participant
and pins its environment on first use. Rotation for the same company and
environment keeps the inbox cursor and delivery history. Give the
replacement key the same visibility over incoming documents. A key with
limited access can hide documents from synchronization. For another
participant, provider or environment, create a new channel and preserve the
old channel for history. Disabling a channel stops remote operations except
an explicit connection test. Stored XML, review data and saved evidence
remain available to authorized users.

## Set up SAPI-SK

Select a listed SAPI-SK access point or **Other SAPI-SK provider**. Check
the provider's HTTPS base URL and enter the OAuth client credentials and
your Peppol ID. Select **Save and test connection**. Kompress requests a
fresh token and, with a participant ID, checks the inbox. Confirm support
for validation without dispatch before enabling delivery. Leave transport
headers such as `Authorization`, `Content-Type`, `Idempotency-Key` and
`X-Peppol-Participant-Id` to Kompress.

For MRP, create a [SAPI client](https://ap.mrp.sk/manual/users/nastavenia/sapi-klienti.html)
for each company and use the [integration guide](https://test.ap.mrp.sk/manual/integrators/)
and [OpenAPI contract](https://test.ap.mrp.sk/api-docs) to configure access.
The SAPI-SK test service fills public demo credentials. Use only sample data.

## Built-in checks for outgoing eFaktúra documents

The server checks the XML before issuing a document with invoice XML and
again before sending. Errors prevent both actions. Warnings leave them
available when the channel and provider are ready. Issuing never sends.

- A Slovak seller charging standard VAT (category `S`) needs its own
  **VAT ID** (IČ DPH, `SK` followed by ten digits). A DIČ alone does not
  satisfy this check. A Slovak buyer without an IČO or IČ DPH gets a warning.
- Categories `E`, `AE`, `O`, `K` and `G` need **Exemption reason code** or
  **Exemption reason** in `einvoice_vat`. Leave both empty for `S` and `Z`.
  See [VAT cases in the preset](#vat-cases-in-the-preset).
- If **Delivery date** differs from **Issue date**, enter the delivery
  date in **Tax point date** for the Slovak seller. This maps to
  `cbc:TaxPointDate` (BT-7) on both an [invoice](https://docs.peppol.eu/poacc/billing/3.0/syntax/ubl-invoice/cbc-TaxPointDate/)
  and a [credit note](https://docs.peppol.eu/poacc/billing/3.0/syntax/ubl-creditnote/cbc-TaxPointDate/).
  An invoice period can still specify start and end dates.
  Its `cbc:DescriptionCode` (BT-8) cannot replace the required date or
  [accompany it](https://docs.peppol.eu/poacc/billing/3.0/rules/ubl-tc434/BR-CO-03/).
- Slovak credit notes (381) and corrections (384) need the original invoice
  number in `cac:BillingReference/cac:InvoiceDocumentReference/cbc:ID`.
  The preset writes invoices and corrections. A credit note needs a
  `CreditNote` mapping and format. Renaming the invoice elements is not
  enough. In a credit note `cbc:TaxPointDate` comes directly after
  `cbc:IssueDate` and before `cbc:CreditNoteTypeCode`, while an invoice has
  it after `cbc:InvoiceTypeCode` and `cbc:Note`. A credit note has no
  `cbc:DueDate`. Map the due date to
  `cac:PaymentMeans/cbc:PaymentDueDate`, after `cbc:PaymentMeansCode`.
- A positive balance without a due date or payment terms produces a
  warning on invoices and corrections. [Peppol removed BR-CO-25](https://docs.peppol.eu/poacc/billing/3.0/release-notes/).
- An unsent Slovak document also gets a warning if its issue date differs
  from today in Bratislava. The [Financial Administration](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Zverejnovanie_dok/Aktualne/DPH/2026/2026.11.10_009_DPH_IM_FaQ__eFakt.pdf#page=30)
  treats handoff to the delivery service as the issue date. Kompress keeps
  the dates entered and skips time-based warnings on dispatched documents.

See [Slovak VAT Act §§ 74 and 85o](https://static.slov-lex.sk/static/SK/ZZ/2004/222/20270101.print.html).

### VAT cases in the preset

| Case | Seller row | Lines and `einvoice_vat` |
|---|---|---|
| Standard VAT, one or more rates | **VAT ID** `SK<DIČ>` | **VAT category** `S` with its **VAT rate**. One `einvoice_vat` row for each rate. |
| Seller who is not a VAT payer | **VAT ID** empty, **Tax ID** with the DIČ | **VAT category** `O`, **VAT rate** empty (not `0`), **Tax amount** `0.00`. **Exemption reason code** `VATEX-EU-O` or a reason such as `Dodávateľ nie je platiteľom DPH`. |
| Domestic reverse charge | **VAT ID** `SK<DIČ>` | **VAT category** `AE`, **VAT rate** `0`, **Tax amount** `0.00`. **Exemption reason** must contain `prenesenie daňovej povinnosti`. **Exemption reason code** `VATEX-EU-AE` is optional. The buyer needs a **VAT ID** or **Registration ID**. |

An empty **VAT ID** or **Tax ID** leaves out its whole `PartyTaxScheme`.
The seller's DIČ is the tax registration identifier (BT-32). Peppol has no
such field for the buyer, so the buyer's **Tax ID** is not written.

Known limits:

- [BR-O-02](https://docs.peppol.eu/poacc/billing/3.0/rules/ubl-tc434/BR-O-02/)
  forbids the VAT ID of either party on an invoice in category `O`. The
  mapping cannot leave it out by category. For a buyer who has an IČ DPH,
  link a buyer row with an empty **VAT ID**. The check reports an error
  otherwise.
- The preset writes invoices in EUR only. Another currency needs
  `cbc:TaxCurrencyCode` and a second VAT total in EUR, which the preset
  does not map. The check blocks such an invoice from a Slovak seller.

### Export the test documents for the official validator

The writer tests build invoices from the bundled preset and a credit note
from a test mapping. Point `KOMPRESS_INVOICE_CASES` at an existing directory
with an absolute path to keep the XML.

```sh
KOMPRESS_INVOICE_CASES=/absolute/path cargo test -p server --lib modules::einvoicing::incoming_invoice::outgoing::tests::sk_invoice_
```

This writes `invoice-standard-rates.xml`, `invoice-not-subject-to-vat.xml`,
`invoice-reverse-charge.xml` and `credit-note.xml`.

## Provider validation before sending

Review and issuance use built-in and [optional local checks](peppol_validation.md).
`CheckDocument` indicates when a provider check is required. Only **Send**
transmits the full XML to the provider, even if the validation result blocks
submission. Validation uses the same credentials as submission, consumes no
delivery key and creates no pending delivery. Neither adapter follows redirects.

- **iPoštár** receives the exact UTF-8 XML at `POST /validate`. The report
  must explicitly confirm validity, with zero errors and no fatal findings.
  The provider may repeat warnings in two lists. Kompress displays those
  warnings once. Submission uses `POST /invoices?attachPdf=false` to prevent
  the provider from adding a PDF to the saved XML.
- **SAPI-SK** receives the XML at `POST /document/validate` under the same
  participant as `POST /document/send`. A successful report requires
  `valid: true`. Entries in `errors` and errors in `warnings` block
  submission, including [MRP's SK CIUS findings](https://test.ap.mrp.sk/manual/integrators/send.html).
  The send envelope contains the original XML, SHA-256 and routing taken
  from the UBL document.

Both adapters require HTTP 200 and a readable validation report within
30 seconds and 1 MiB. Contradictory decisions and malformed findings block
submission. The server releases its transaction during validation, then
rechecks the XML, channel, credentials, source records and eligibility
under lock before reserving the send. Every retry passes validation again.

The result shows up to 100 provider findings, errors first.
`provider_findings_omitted` counts additional findings. Truncation only
affects display. Every finding contributes to the decision.

## Read the delivery status

**Accepted by provider** means the access point took the document for
processing. Open **Deliveries → Transfer and evidence** on an accepted
iPoštár delivery and choose **Refresh provider status now** to read its
current status. While the panel is open and waiting for changes it can
check once per minute, up to five times. Refreshing never resends XML.

| Signal | Interpretation |
|---|---|
| `QUEUED` or `SENDING` | Processing or transfer is in progress. |
| `SENT` | The receiving access point acknowledged the AS4 transfer. |
| `FAILED` | The transfer failed. Check the recorded reason with the provider. |
| `ISSUED` | The provider recorded a document without transferring it. |
| MLS | A separate message-level response may be positive, negative or absent. A negative MLS can follow a successful AS4 transfer. |
| Sandbox | The provider simulated the result. No production delivery occurred. |

Neither AS4 nor MLS establishes business approval, payment or tax reporting.
**Tax reporting remains unconfirmed.** Check the provider's records separately.

Before attaching iPoštár evidence, Kompress compares the downloaded XML
with the saved submission and checks the account, document ID, environment
and routing. The latest stored JSON and available receipt XML can be saved
from the detail panel. Status history shows up to 50 entries. Kompress
checks stored evidence digests on retrieval. It does not validate the
provider's XML signature or certify retention. **Keep in legal archive**
is a separate choice for the invoice XML.

## Sending a Slovak non-financial correction

Create a separate invoice row with its own number and issue date. Set
`Type code` to `384`, enter the 380 invoice's `Original invoice number`
(BT-25) and optionally its `Original issue date` (BT-26). The SK preset
maps these to the invoice document reference under `cac:BillingReference`.
Add the same fields to custom mappings. Keep the original row intact.
If the original has no tax point date, enter its delivery date as the tax
point date whenever the correction has a different issue date. Kompress
accepts only that date, because the correction cannot change the underlying
supply date. If the original instead has the tax point code `35` (actual
delivery, BT-8), the date replaces the code, since a document
[cannot carry both](https://docs.peppol.eu/poacc/billing/3.0/rules/ubl-tc434/BR-CO-03/).
Codes `3` (issue date) and `432` (payment date) name another tax point and
cannot be replaced. Such an original can only have a correction issued on
its delivery date.

The optional `Payment provider ID` field (BT-86) accepts a BIC or clearing
code. Leave it empty to omit the bank branch from the XML. The correction
review flags changes to this field separately from the IBAN.

The server uses the configured UBL mapping to keep type 384 rows and their
mapped repeating lines out of automatic journal posting. A row already
posted to a journal cannot be converted into a correction. The server
also blocks conflicting outbound mappings and attempts to post an issued
or submitted correction as an ordinary invoice. You can edit a draft
correction and change its type while it is empty. Once it contains lines
with automatic posting rules, changing it to an ordinary invoice would
leave those lines unposted. Kompress blocks that change. Create a separate
invoice instead.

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
destination, format or comparison require another review. The optional local
report cannot authorize a correction or invalidate a completed review. After
provider validation the server checks the original and the changes again
before reserving the delivery.

## Recovering an outgoing submission

The server saves the XML and attempt before transmission, then records the
provider response before archiving. Acceptance means the provider took the
submission for processing. If the requested archive is still missing, use
**Archive saved XML** in Deliveries. It reuses the saved bytes and never
sends the invoice. Retrying an existing archive returns the same entry.

An uncertain result blocks a different issued revision. A failed
submission can reuse the original key only for the same route, record,
revision where applicable, and identical request bytes. The retry window
is 30 days for iPoštár, including standalone sends, and 24 hours for
issued SAPI-SK invoices. The full 10 minute submission timeout must fit
inside the original window. A retry has its own history row and never
extends that window. Standalone SAPI-SK sends and plain HTTP have no such
replay guarantee.

For an unconfirmed attempt, check the original provider's records before
using **Record provider confirmation**. A duplicate invoice reference
alone cannot confirm that the original XML matches. Supply the provider
document ID for an acceptance and record the supporting reference. For
iPoštár, Kompress also retrieves and matches the original XML and routing
before recording acceptance. A pending attempt becomes eligible for
verification after 15 minutes. Time alone never releases it.

Reconciliation requires read access to every original source and update
access to the source root. The server records the editor, timestamp, prior
status and evidence. Only a verified refusal releases the reservation for
a new send. An accepted issued invoice remains protected across revisions.

## Implementation and provider limits

The server's standalone [`digital-postman` crate](../crates/digital-postman/)
contains the two network adapters, bounded responses, validation reports
and typed submission outcomes.
[The server](../src/modules/einvoicing/postman/) maintains the channel
identity, review integration, inbox checkpoints and delivery tracking.
`ListProviders` reports supported capabilities and credential names.
`PutChannel` takes `PROTOCOL_IPOSTAR` with `credentials["api_key"]` or
`PROTOCOL_SAPI_SK` with `client_id` and `client_secret`. Pass
`disabled = true` explicitly when saving a channel for discovery.
`TestChannel` returns the participant, environment and inbox access.
`SyncDelivery` refreshes one accepted submission. `GetDeliveryEvidence`
reads stored data without contacting the provider.

The [iPoštár API guide](https://ipostar.app/vyvojari) does not give a
complete response schema for `GET /account`. The connector reads
`peppol_id` or `peppolId` and can derive the Slovak ID from a ten-digit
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

The existing `http_post` protocol covers independent XML formats delivered in
one POST with static headers. Additional providers with their own protocols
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
