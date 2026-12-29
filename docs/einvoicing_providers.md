# Connecting a digital postman

In **E-invoicing → Digital Postman**, choose the access point that serves the
company. Every year uses the same current postman in **global**. Give each
connection a name you will recognize in **Received** and **To send → Deliveries**.
Use the name filter in either list to see invoices from a particular postman.

**Switch postman** checks the new account and collects waiting invoices from
the old one before switching. If collection fails, retry or choose **Switch
anyway**. Invoices still waiting at the provider will need **Use again** and
then **Refresh** under **Received**. A failed connection leaves the current account in place.

Open **Previous postmen** to see earlier invoices or to use an account again.
Old deliveries still get status updates, proof of delivery and archive entries.
If several accounts were active, choose one with **Use again** before sending
or receiving. Kompress never picks an account based on its name.

| Channel | Credentials | Receive | Delivery tracking |
|---|---|---|---|
| [iPoštár](https://ipostar.app/vyvojari) | Company REST API key | Changes since the saved cursor, including pending and rejected documents | Transfer status, MLS, evidence JSON and available AS4 receipt XML |
| [SAPI-SK](https://www.sapi-sk.sk) | OAuth `client_id` and `client_secret` | Waiting documents with explicit acknowledgement | Submission status and provider document ID |

Both digital postmen must validate the exact XML before submission.

## Check, unlock and send

Restore retired records before checking or sending them. For Peppol Billing,
**Check** runs the [optional local validator](peppol_validation.md) if enabled.
Errors in a current report keep the draft editable. If the configured validator
cannot return a usable report, **Check** shows a warning. Warnings allow the
record to lock, including its lines, VAT and firm details.

With no local validator or with checks disabled, **Check** can still lock the
record. Self-Billing skips local validation. **Send** always asks the digital
postman to validate the XML before submission.

An invoice made from an order stays open after **Check** and keeps following
the order. **Send** takes its final version and locks it. If the order changed
after the check, nothing is sent and you look at the new version first.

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

Use **New correction** on an accepted invoice to copy the invoice with its
lines, VAT, references, accounts and attachments into an editable 384 draft.
Review the changes before sending. Kompress does not compare the two documents.

### Your own PDF, with or without sending

Attach a text template to the invoice table in the profile of the year. When a
postman accepts an invoice, its PDF is issued from the same locked data. If that
fails, the acceptance stands and the PDF can be issued later from the delivery.

An invoice that is never sent can be issued as PDF alone, also without any
postman account. The check asks for what the VAT Act needs, not for a Peppol ID.
The document, the seal on the invoice and the final state of the source record
are saved in one step or not at all. Such an invoice can no longer be sent, and a
sent one can no longer be issued as PDF alone. In a connection `on_seal` holds
the final values after sending and `on_issue` those after the PDF alone.

See [Invoice details](einvoicing_details.md) for additional billing fields.
See [Document types and channels](einvoicing_billing_types.md) for debit notes,
factoring, Self-Billing and profiles that already use an earlier preset.

If the server stops after saving the provider’s answer, a background task
retries the lock change and any missing archive entry about once a minute.
Check, Send, Receive and Reconcile also retry these steps in the profile.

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
   Production sends real invoices. Received invoices
   [arrive by themselves](receiving_invoices.md). Use **To send** to check and send.

Use **Rename** to update the name throughout both lists. The iPoštár
address is fixed at `https://ipostar.app/api/v1`.

Start with a sandbox account and synthetic invoices. The
[iPoštár sandbox](https://ipostar.app/vyvojari) simulates transfer to your
own participant or `0245:9999999999`. Test a transfer failure with
`0245:9999999998` or a negative MLS with `0245:9999999997`. Sandbox
receipts are unsigned samples. Keep production and sandbox on separate
channels.

### Send an invoice for two chairs to your own sandbox inbox

Connect the sandbox account as above and confirm **Sandbox**.
You can also [enable local checks](peppol_validation.md#set-up-and-test-in-kompress).
Use **Record → New row** and **Save** in this order. The link picker uses
saved record IDs for **Seller**, **Buyer**, **Invoice** and **VAT row**. Keep the IČO
and invoice number in their own fields.

| Table | Enter these values | UBL result |
|---|---|---|
| 1. `einvoice_adresar` | Create two rows with **Nazov**, **Ulica**, **Mesto**, **PSC**, **Stat**. Set **Currency code** to EUR on both rows for this example. A is `Kompress Sandbox A`, `Testovacia 1`, `Bratislava`, `81101`, `SK`. B is `Kompress Sandbox B`, `Testovacia 2`, `Žilina`, `01001`, `SK`. | Supplier and customer names and addresses |
| Both party rows | From your sandbox `0245:<DIČ>`, enter the ten digits in both **DIC** and **Electronic address**. Set **Electronic address scheme** to `0245`, **ICO** (test IČO) to `12345679`, **Registration ID scheme** to `0158` and **IC DPH** to `SK<DIČ>`. | `EndpointID` uses **Electronic address** and its `schemeID`. Legal and VAT identifiers map to separate `CompanyID` elements. |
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
VAT row before sending that invoice.

In **E-invoicing → To send**, choose the invoice from the list of prepared
invoices. **Check** builds and displays the XML locally. Verify the two matching endpoints and the **24.60 EUR** payable.
**Send** transmits the XML to iPoštár for validation and submission.
After simulated delivery, choose **Received → Refresh** and then
**Open record** or **Original XML**. The invoice and its lines appear in the received tables.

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

iPoštár can activate a sandbox account for real sending. Kompress notices it
with the next question to that account, sends nothing and says so. **Digital
Postman** then offers **Connect for real sending** with a name you can change.
It connects the same account with the saved key as a new postman, so sandbox
and real invoices never share a connection. The sandbox connection stays in
the history. Its invoices that iPoštár confirmed as sandbox ones and that were
still on their way are let go, because they issued nothing, and their orders
are free again. An invoice whose answer was lost, or that came just when the
account was activated, may be a real one. It stays uncertain until a person
looks at iPoštár and records the result. Kompress compares the document. A real
invoice moves to the connection for real sending. One that was only a try ends
as tested, and its order is free again.

## Set up SAPI-SK

Select a listed SAPI-SK access point or **Other SAPI-SK provider**. Check
the provider's HTTPS base URL and enter the OAuth client credentials and
your Peppol ID. Select **Connect**. Kompress requests a
fresh token and, with a participant ID, checks the inbox. Confirm support
for validation without dispatch before enabling delivery. Leave transport
headers such as `Authorization`, `Content-Type`, `Idempotency-Key` and
`X-Peppol-Participant-Id` to Kompress.

For MRP, create a [SAPI client](https://ap.mrp.sk/manual/users/nastavenia/sapi-klienti.html)
for each company and use the [integration guide](https://test.ap.mrp.sk/manual/integrators/)
and [OpenAPI contract](https://test.ap.mrp.sk/api-docs) to configure access.
The SAPI-SK test service fills public demo credentials. Use only sample data.

## Provider validation before sending

Kompress exports the supplied invoice amounts and checks the configured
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
Check and send with the current postman. The
original invoice number is mandatory. Send the credit note within
**15 days after the end of the calendar month** in which the reason arose.
For goods returned on 3 February that is 15 March. Kompress does not
know that day, so it does not warn about this deadline. It also does not
check that you return no more than you sold.

## Correcting a Slovak invoice

For a nonfinancial correction, use a full [type 384 document](einvoicing_details.md#correct-nonfinancial-details)
with a new number and issue date. Check and send on the same channel.

## Recovering an outgoing submission

The server saves the XML and attempt before transmission, then records the
provider response before archiving. Correct issued invoices with a credit
note or a 384 correction using a new number.

Statuses 400, 402, 403, 422, 429 and 503 mean that iPoštár accepted nothing.
Such an invoice is **not sent** and you can send it again, after the full
waiting time from `Retry-After` when the provider names one. It reads the
same whether the account check, the validation or the submission was refused.
While Kompress itself keeps a pause that iPoštár asked for, it says until when.
The next attempt gets a new key. If the provider reports a
duplicate pointing to a refusal or test tracked by iPoštár on the same
record and channel, assign a new number. A manual decision alone leaves
the duplicate unconfirmed. The server retries incomplete settlement
automatically using the saved XML without sending the invoice again.

A lost answer and `IDEMPOTENCY_IN_PROGRESS` are uncertain. A broken connection,
a timeout and statuses 500, 502 and 504 count as a lost answer. Kompress then sends
the same bytes with the same key, which can never deliver the invoice twice.
It asks once by itself and later when you choose **Send**.

**Send** finishes on the server even if you close the desktop. If the server
stops in the middle, nobody works on the submission any more. For iPoštár that
counts as a lost answer too. The invoice returns to **To send** and the next
**Send** repeats the same bytes and key. Nothing is repeated without that click.
A submission that is still running stays protected from a second one.

No new key is made for an invoice that was handed over, is uncertain or was accepted. An
invoice tested in the sandbox needs a new number before it goes there again. The full 10 minute submission timeout must fit
inside the original 30 day window. A retry has its own history row and never
extends that window. SAPI-SK sends require reconciliation.

For `DUPLICATE_INVOICE_REF` Kompress downloads the document with the returned ID.
The same XML means it is this sent invoice. A different one means that the number
is already used. For an unconfirmed attempt, check the original provider's records before
using **Record provider confirmation**. A duplicate invoice reference
alone cannot confirm that the original XML matches. Supply the provider
document ID for an acceptance and record the supporting reference. For
iPoštár, Kompress also retrieves and matches the original XML and routing
before applying the verified transfer result. SAPI-SK has no safe repeat, so
an interrupted SAPI-SK submission waits for a person. It becomes eligible for
verification after 15 minutes. Time alone never releases it. The same goes for
an uncertain iPoštár submission once the 30 days of its key are over.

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
the credit of a submission, set the credit warning and look up a participant. Both operations check these
permissions again when used.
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
