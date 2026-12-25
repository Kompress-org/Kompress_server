# Which eFaktúra channel to use

Select **E-invoicing → Ready-made setups** to apply the [Slovak preset](../src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json)
in the chosen profile. Follow the [provider setup and sandbox example](einvoicing_providers.md#send-an-invoice-for-two-chairs-to-your-own-sandbox-inbox)
before sending. The preset adds five channels in that profile. Configure
each one you plan to use with the correct participant and credentials.

## Profiles with an earlier preset

Updating the server leaves existing profile tables, mappings and channels
unchanged. For an earlier installation, export the current profile blueprint
and compare it with the 2027 preset in a separate test profile. Review the
import plan, especially existing tables and mappings. A conflicting plan
requires merging those changes into your setup. Keeping an old table does
not add missing columns. Preserve custom mappings and test the exported XML
before enabling a changed channel. The [invoice details guide](einvoicing_details.md)
describes the new fields. Sales order data still needs its own mapping.

## Choose a document

Use **Type code** on the saved header. In **Check and send**, select the
channel below and enter that header’s record ID. Review the XML and party
addresses before sending.

| Channel | Header | Type code | Sender |
|---|---|---|---|
| eFaktúra | `einvoices` | 380 by default, 388 for a [taxed advance](einvoicing_advances.md), 80, 84 or 383 for a debit note, 393 for factoring | Seller |
| eFaktúra dobropis | `einvoice_credit_notes` | 381 by default, 396 for a factored credit | Seller |
| eFaktúra oprava | `einvoice_corrections` | 384 is fixed | Seller |
| eFaktúra samofaktúra | `einvoices` | Enter 389 for an invoice or 527 for a debit note | Buyer |
| eFaktúra samofaktúra dobropis | `einvoice_credit_notes` | Enter 261 | Buyer |

For a Slovak supplier, Kompress blocks outgoing Billing invoices with
**Type code** 71, 102, 218, 219, 386, 553 or 817.

For additional invoice and credit note types, see
[Peppol BIS Billing § 12.1.1](https://docs.peppol.eu/poacc/billing/3.0/bis/).
The [local validator](peppol_validation.md) checks type codes against the
selected document profile during **Check**. The digital postman checks
them again during **Send**.

## Increase an invoice or assign it to a factor

For a debit note, enter the additional amount on its own lines. For
example, to add two units to invoice FA-41, set **Type code** to 383,
**Original invoice number** to FA-41 and issue a new number. Enter the
two units with their VAT row. For a reduction, follow the
[credit note steps](einvoicing_providers.md#issuing-a-credit-note-dobropis).
A buyer or order reference and a preceding invoice number serve different
purposes. Both debit notes and credit notes require the original number.

For 393, enter the factor in **Payee name**, describe the assignment in
**Note**, and supply **Payment means** and the factor’s **IBAN**. If supplied,
the payee identifier and legal registration ID each have a separate scheme.
The seller remains the supplier. A linked credit note can use 396 and
copies the payee details, which you can edit. This follows the Slovak
[tax authority FAQ, questions I.76 and II.39](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Zverejnovanie_dok/Aktualne/DPH/2026/2026.11.20_009_DPH_2026_IM_FAQ_eFakt.pdf).

## Issue on the supplier’s behalf

Use [Peppol Self-Billing](https://docs.peppol.eu/poacc/self-billing/3.0/bis-sb/)
after agreeing the arrangement in writing with the supplier. The parties
manage the agreement outside Kompress. Confirm that the provider and the
supplier can exchange Self-Billing documents.

1. As the buyer, select the appropriate samofaktúra channel. The saved
   participant ID must match the buyer’s electronic address.
2. Keep the supplier in **Seller** and your company in **Buyer**. Enter the
   explicit type code from the table. For 527 and 261, identify the
   original invoice.
3. Leave **Note** empty to use the preset wording. A custom note for a
   Slovak supplier must include “vyhotovenie faktúry odberateľom”
   ([VAT Act §§ 72 and 74](https://static.slov-lex.sk/pdf/SK/ZZ/2004/222/ZZ_2004_222_20270101.pdf)).
4. Check the document. Its specification and process IDs contain
   `poacc:selfbilling`. The provider routes the document from buyer to seller.

As a supplier receiving these documents, use [Receive now](receiving_invoices.md)
on one channel for the provider account. The inbox accepts invoices and
credit notes for both processes, retains their original XML and keeps the
seller and buyer in their legal roles. Polling a shared account on several
channels can import its documents more than once.
