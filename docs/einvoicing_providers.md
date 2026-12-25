# Connecting a digital postman

In **E-invoicing → Digital Postman**, choose the access point that serves the
company in the current profile. Each channel uses one provider. Kompress
never switches providers after an error.

| Channel | Credentials | Receive | Delivery tracking |
|---|---|---|---|
| [iPoštár](https://ipostar.app/vyvojari) | Company REST API key | Changes since the saved cursor, including pending and rejected documents | Transfer status, MLS, evidence JSON and available AS4 receipt XML |
| [SAPI-SK](https://www.sapi-sk.sk) | OAuth `client_id` and `client_secret` | Waiting documents with explicit acknowledgement | Submission status and provider document ID |

Both digital postmen must validate the exact XML before submission.

## Check, unlock and send

Restore retired records before checking or sending them. For outgoing
Peppol Billing and Self-Billing, [set up a local validator](peppol_validation.md)
before using **Check**. The validator runs on the server without contacting
the digital postman. If it reports errors or no report is available, the
draft stays editable. Resolve the problem and run **Check** again.
Warnings are allowed. Once the checks pass, **Check** locks the record,
including its lines, VAT and firm details.

To change a checked record, use **Unlock**, review the old and new values
and confirm. Check it again before sending. **Send** is a separate action
and sends only the XML from your last check. If the record has changed,
nothing is sent and you have to check it again.

While the provider's answer is pending or uncertain, the record cannot be
unlocked. Reconcile the submission or retry the same XML when eligible.
Acceptance seals the record permanently. Use a linked correction or credit
note for later changes. A refusal leaves the record locked. Review the
reason and use **Unlock** to correct it and send it again with the same
number. Approval of the books also seals records permanently. You can
still send an unsent record sealed this way, but cannot unlock it.

A correction (384) reuses the original invoice’s lines and VAT. The
provider must have accepted the original before you can check and send
the correction. A credit note has its own lines.

See [Slovak VAT and advances](einvoicing_advances.md) for foreign currency
invoices, tax point dates, payment receipts and deductions on final invoices.
See [Invoice details](einvoicing_details.md) for additional billing fields.
See [Document types and channels](einvoicing_billing_types.md) for debit notes,
factoring, Self-Billing and profiles that already use an earlier preset.

If the server stops after saving the provider’s answer, a background task
retries the lock change and any missing archive entry about once a minute.
Check, Send, Receive and Reconcile also retry these steps in the profile.

## Set up iPoštár

1. Open the company's profile with permission to manage table structure.
   Apply the SK eFaktúra preset if you need the tables, format and XML
   mapping. Edit its unused **eFaktúra** channel or choose **Add channel**.
2. Select **iPoštár** under **Access point**. For the preset use
   **Peppol BIS Billing 3.0 (SK eFaktúra 2027)** and **Peppol invoice**.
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
   start the [inbox sync](receiving_invoices.md). Select **Send**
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
[Enable and test the local validator](peppol_validation.md#set-up-and-test-in-kompress)
for the sandbox too.
Use **Record → New row** and **Save** in this order. The link picker uses
saved record IDs for **Seller**, **Buyer**, **Invoice** and **VAT row**. Keep the IČO
and invoice number in their own fields.

| Table | Enter these values | UBL result |
|---|---|---|
| 1. `einvoice_parties` | Create two rows with **Name**, **Street**, **City**, **Postal code**, **Country**. Set **Currency code** to EUR on both rows for this example. A is `Kompress Sandbox A`, `Testovacia 1`, `Bratislava`, `81101`, `SK`. B is `Kompress Sandbox B`, `Testovacia 2`, `Žilina`, `01001`, `SK`. | Supplier and customer names and addresses |
| Both party rows | From your sandbox `0245:<DIČ>`, enter the ten digits in both **Tax ID** and **Electronic address**. Set **Electronic address scheme** to `0245`, **Registration ID** (test IČO) to `12345679` and **VAT ID** to `SK<DIČ>`. | `EndpointID` uses **Electronic address** and its `schemeID`. Legal and VAT identifiers map to separate `CompanyID` elements. |
| 2. `einvoices` | Link **Seller** to A and **Buyer** to B. Keep the seller’s default currency for this example. Use a fresh **Number** such as `KOMPRESS-CHAIRS-1`, today for **Issue date**, **Delivery date** and **Due date**, **Type code** `380`, **Buyer reference** `SANDBOX`, **Payment means** `10`. | Invoice `ID`, parties, dates and `PaymentMeansCode` |
| 3. `einvoice_vat` | Link **Invoice** to the saved invoice. **VAT category** `S`, **VAT rate** `23`. | One `TaxSubtotal` |
| 4. `einvoice_lines` | Link **Invoice** to the same invoice and **VAT row** to the row from step 3. **Line ID** `1`, **Item** `Stolička`, **Quantity** `2`, **Unit** `H87`, **Unit price** `10.00`. | One `InvoiceLine` with VAT category `S` and rate `23` from the linked row |

Each line takes its VAT category and rate from its **VAT row**. The blueprint
calculates line amounts, VAT and invoice totals. For the chairs, that gives
20.00 EUR before VAT, 4.60 EUR in VAT and 24.60 EUR payable.

Create one VAT row per combination of rate, category and reason on each
invoice. For exemptions and reverse charge, enter **Exemption reason code**
(BT-121), **Exemption reason** (BT-120), or both. Leave both blank for
normal rates, including the chairs.

Set **Currency code** on the seller in `einvoice_parties` to prefill new
invoices. Choose or change it on `einvoices` before adding VAT rows and
lines. Each invoice uses one currency throughout. Its line amounts, VAT and totals
round to that currency’s precision, including whole yen for JPY.
Credit notes start in the original invoice's currency. Import keeps
the document currency and amounts. Link each imported line to its
VAT row before sending that invoice.

In **E-invoicing → Check and send**, select **eFaktúra** and enter the
`einvoices` row's **Record ID**. **Check** builds and displays the XML
locally. Verify the two matching endpoints and the **24.60 EUR** payable.
**Send** transmits the XML to iPoštár for validation and submission.
After simulated delivery, choose **Received documents → Receive now**
and choose **Open record** or **Original XML**. **Refresh** reloads the stored
list only. The invoice and its lines appear in the received tables.

To generate this XML locally without an API key, use a SQLx test database
and set `IPOSTAR_SANDBOX_XML_PATH` to a file that does not yet exist.
The test simulates delivery and checks that PostgreSQL stores one inbox
entry with the exact XML and a link to the invoice even after a duplicate arrival.

```sh
IPOSTAR_SANDBOX_XML_PATH=chairs.xml cargo test -p server --lib modules::einvoicing::tests::database::ipostar::blueprint_chairs_xml -- --exact
```

### Test everything against the sandbox

[Register a sandbox account](https://ipostar.app/zona/register?sandbox=1).
Copy the Peppol ID from the account overview and generate a REST API key
under **Prepojenie s ERP**. Sandbox accounts are deleted at the end of each month.

Use the project’s Nix shell or install Cargo, SQLx CLI and PostgreSQL.
In the shell where you run the sandbox tests, set and export
`KOMPRESS_PEPPOL_VALIDATORS` with the absolute path to the
[local Peppol validator](peppol_validation.md). Check requires a current
report without errors before it locks an invoice.
In the server directory, run `make test_ipostar`. Enter the ID and key when
prompted (the key is hidden), or supply them through
`IPOSTAR_SANDBOX_PARTICIPANT` and `IPOSTAR_SANDBOX_API_KEY`.

The test uses temporary PostgreSQL data and verifies the sandbox before
sending. It validates EUR, CZK and JPY invoices and checks VAT, rounding
and optional fields. After delivering an invoice for two chairs, it selects
the original invoice and credits one chair. It validates and sends the
dobropis (type `381`, with the original invoice number) through
**eFaktúra dobropis** using the same Peppol ID and key as **eFaktúra**.

The test also checks simulated delivery outcomes, duplicates and incoming
supplier invoices. It compares the returned XML and table values with the
originals. Each run uses new numbers and leaves the synthetic documents in
the sandbox account.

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
an explicit connection test. Stored XML and saved evidence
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

## Provider validation before sending

Table formulas calculate invoice amounts. Kompress checks the configured
format and routing rules. **Send** skips the local validator and asks the
digital postman to validate the exact XML before submission.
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

When iPoštár returns a matching document ID, environment and transfer in a
successful response, Kompress keeps the invoice locked as **Submitted**.
Even an immediate final status waits for verification against the exact XML.
The interval between checks is a quarter of the time since submission,
with a minimum of ten seconds. For waiting invoices the interval is capped
at one hour, including after a failed check. Each round checks waiting invoices across
all profiles first, then up to ten settled transfers, least recently checked
first. Checks continue until settlement. For seven days from submission
the server also checks for missing MLS responses, evidence and receipts.
A failed transfer has no AS4 receipt. Tracking never resends XML.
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
goes down. The SK preset has its own tables and its own channel,
**eFaktúra dobropis**. Set the channel up once with the same provider,
Peppol ID and credentials as **eFaktúra**. Use **Receive now** only on
**eFaktúra**. With iPoštár, receiving on both channels would store every
incoming document twice.

| Table | Enter these values | Filled from the original |
|---|---|---|
| 1. `einvoice_credit_notes` | **Number**, **Issue date**, **Original invoice** | Original number and date, currency, seller, buyer, buyer and order reference |
| 2. `einvoice_credit_note_vat` | **Credit note**, **Original VAT row** | VAT category, VAT rate, exemption reason code and text |
| 3. `einvoice_credit_note_lines` | **Credit note**, **Original line**, **VAT row** (from step 2), **Quantity** | Line ID, item, unit, unit price |

Enter the returned quantity as a positive number. One returned chair at
20.00 EUR gives 20.00 EUR before VAT, 4.60 EUR in VAT and 24.60 EUR in total.
Create one VAT row for each original VAT row that is affected. The rate is
the one from the original invoice, as section 25(7) of the VAT Act requires.

Later edits of the invoice do not change the credit note. You can type over
any filled value except the seller and buyer. For a later discount, type
the difference as the **Unit price**. For an invoice issued outside
Kompress, first create its row in `einvoices` with the number, issue date,
seller, buyer and buyer reference, and do not send it. Then type the line
and VAT values by hand.

Check and send it like an invoice, on the **eFaktúra dobropis** channel. The
original invoice number is mandatory. Send the credit note within
**15 days after the end of the calendar month** in which the reason arose.
For goods returned on 3 February that is 15 March. Kompress does not
know that day, so it does not warn about this deadline. It also does not
check that you return no more than you sold.

## Correcting a Slovak invoice

For two Slovak parties, create a row in `einvoice_corrections`. Enter a new
**Number** and **Issue date**, then select **Original invoice**. You can
correct names, postal addresses, references, the note and payment details.
The row copies the totals and the XML uses the original lines and VAT rows.
Check and send it through **eFaktúra oprava** with the same provider,
Peppol ID and credentials as **eFaktúra**. Receive only on **eFaktúra**.

## Recovering an outgoing submission

The server saves the XML and attempt before transmission, then records the
provider response before archiving. Correct issued invoices with a credit
note or a 384 correction using a new number. After immediate refusal you can
unlock, correct, check and manually send again. If the provider reports a
duplicate pointing to a refusal or test tracked by iPoštár on the same
record and channel, assign a new number. A manual decision alone leaves
the duplicate unconfirmed. The server retries incomplete settlement
automatically using the saved XML without sending the invoice again.

An uncertain result blocks a new submission. An iPoštár
submission with an unknown transport outcome can reuse the original key only with the same route, record
and request bytes. The full 10 minute submission timeout must fit
inside the original 30 day window. A retry has its own history row and never
extends that window. SAPI-SK sends require reconciliation.

For an unconfirmed attempt, check the original provider's records before
using **Record provider confirmation**. A duplicate invoice reference
alone cannot confirm that the original XML matches. Supply the provider
document ID for an acceptance and record the supporting reference. For
iPoštár, Kompress also retrieves and matches the original XML and routing
before applying the verified transfer result. A pending attempt becomes eligible for
verification after 15 minutes. Time alone never releases it.

Submitted invoices stay locked until verification. You cannot record a
result for them by hand.

Desktop receives delivery changes through the record change stream.
The invoice shows a delivery badge next to the lock button. A warning
explains what to do if delivery fails, the receiver refuses the invoice
or the outcome is unknown. A refusal by the provider refers to the last
attempt. Check omits it if the XML changed. Only readers of every
original source table can see the reason.

Reconciliation requires read access to every original source and update
access to the source root. The server records the editor, timestamp, prior
status and evidence. Only a verified refusal releases the reservation for
a new send. An accepted record remains protected across channels.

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
`GetDeliveryEvidence`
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
