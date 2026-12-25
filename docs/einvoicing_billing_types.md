# Choose an eFaktúra document type

Apply the [Slovak preset](../src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json)
once in **global** under **E-invoicing → Ready-made setups**. Every year shares
the same documents and provider account. Follow the [sandbox example](einvoicing_providers.md#send-an-invoice-for-two-chairs-to-your-own-sandbox-inbox)
to configure the **eFaktúra** channel.

Create a row in `einvoices`. The **Type code** selects the XML layout.
Use the saved header's record ID for **Check and send**. Review the XML
and both electronic addresses before sending.

| Document | Type code | Sender |
|---|---|---|
| Invoice, [taxed advance](einvoicing_advances.md), factored invoice | 380, 388, 393 | Seller |
| Debit note | 80, 84, 383 | Seller |
| Credit note, factored credit note | 381, 396 | Seller |
| Correction | 384 | Seller |
| Self-billed invoice, debit note, credit note | 389, 527, 261 | Buyer |

**Status** follows locking and delivery. A refusal from a buyer can arrive after
the invoice was sealed. Reading the invoice then shows the new status without
changing the issued row. **Counted amount** gives credit notes a negative sign
and counts a 384 as zero.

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
issue a new number and add FA-41 in `einvoice_references` with **Purpose** `change`. Enter the
two units with their VAT row. For a reduction, follow the
[credit note steps](einvoicing_providers.md#issuing-a-credit-note-dobropis).
A buyer or order reference and a preceding invoice number serve different
purposes. Both debit notes and credit notes require the original number.

For 393, enter the factor in **Payee name**, describe the assignment in
**Note**, and supply **Payment means** and the factor’s **IBAN** in `einvoice_accounts`. If supplied,
the payee identifier and legal registration ID each have a separate scheme.
The seller remains the supplier. A linked credit note can use 396 and
copies the payee details, which you can edit. This follows the Slovak
[tax authority FAQ, questions I.76 and II.39](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Zverejnovanie_dok/Aktualne/DPH/2026/2026.11.20_009_DPH_2026_IM_FAQ_eFakt.pdf).

## Start a correction or credit note

On the issued invoice in **Deliveries**, select **New credit note** or
**New correction**. The first leaves out accounts, attachments and prior
references. The second keeps them and is available for Slovak seller
and buyer addresses. Both open an editable draft with a reference to the
original. Fill in the number and dates and review the draft before sending.
For self-billing, correct a wrong detail with a full 261 and a new 389.

## Issue on the supplier’s behalf

Use [Peppol Self-Billing](https://docs.peppol.eu/poacc/self-billing/3.0/bis-sb/)
after agreeing the arrangement in writing with the supplier. The parties
manage the agreement outside Kompress. Confirm that the provider and the
supplier can exchange Self-Billing documents.

1. As the buyer, use the same eFaktúra channel. The saved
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
