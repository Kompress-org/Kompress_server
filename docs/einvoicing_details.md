# Outgoing eFaktúra details

Start with the [sandbox invoice](einvoicing_providers.md#send-an-invoice-for-two-chairs-to-your-own-sandbox-inbox)
in a profile with the [SK eFaktúra preset](../src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json).
The tables below belong to that preset. Enabling the module alone does not
populate them from your sales orders.

## Price an item or service

Add a row to `einvoice_lines`. Pick **Invoice** and the **VAT row** for
the same invoice. Enter **Item**, **Quantity**, **Unit** and **Unit price**.
For an exemption, you can give the applicable **Exemption reason code**
alongside the **Exemption reason** on the VAT row.
**Price base quantity** defaults to 1. For a price of 12.00 EUR per 100
pieces, set the base to 100. A quantity of 25 then costs 3.00 EUR before
discounts and VAT. Use the same unit for the price and quantity. The
preset defaults to `C62` and also accepts codes such as `HUR` for hours.

Use **Description** for additional product information and **Line note**
for a comment on the transaction. **Buyer item ID**, **Seller item ID**,
**EAN** and **Origin country** are separate fields. Enter EAN as text,
including leading zeros. The mapping uses scheme `0160` for a GTIN.

In `einvoice_credit_note_lines`, selecting **Original line** copies
the item, price, price base, unit and product identifiers. Enter the
returned quantity and link a VAT row from this credit note. For a return
without a local original line, type **Line ID**, **Item**, **Quantity**,
**Unit**, **Unit price** and **Price base quantity** yourself. Use 1 for
an ordinary per-unit price. To reference more than one preceding invoice,
add each additional number and optional date in
`einvoice_credit_note_references` with the same **Credit note**.

## Enter a discount or charge

| Scope | Invoice table | Credit note table | Additional link |
| --- | --- | --- | --- |
| One line | `einvoice_line_adjustments` | `einvoice_credit_note_line_adjustments` | **Line** |
| Whole document | `einvoice_adjustments` | `einvoice_credit_note_adjustments` | **VAT row** |

1. Select the **Invoice** or **Credit note** that supplies the currency.
   Pick the affected line or VAT row from that document. **Check** blocks
   both documents if the two links disagree.
2. Enter a positive **Amount** before VAT. Set **Charge** to false for
   a discount or true for a charge. Give a **Reason** or a **Reason code**.
   For a percentage, also enter **Base amount** and **Percent** together.
   For example, enter 50.00 EUR, 10 and an **Amount** of 5.00 EUR. The
   calculation uses **Amount**. The other two fields explain how you got it.
3. For a document discount spanning multiple VAT rates, enter one row for
   each rate with its share of the discount. A line adjustment already
   inherits the line's VAT treatment.

For a 100.00 EUR line, a 5.00 EUR line discount leaves a **Line total**
of 95.00 EUR. A 2.00 EUR document charge on that VAT row makes the taxable
amount 97.00 EUR. At 23%, VAT is 22.31 EUR and the gross total is 119.31 EUR.
A **Prepaid amount** of 20.00 EUR and **Rounding amount** of -0.01 EUR
give a **Payable amount** of 99.30 EUR. Both leave VAT unchanged.
For a previously taxed payment, use the [advance procedure](einvoicing_advances.md).

## Add references, delivery and payment instructions

- Give the customer a **Buyer reference** or **Order reference**. A
  **Sales order reference** identifies the seller's order. Put a customer's
  line number in **Order line reference**. **Period start** and **Period
  end** can apply to the document or one line.
- Use **Delivery date**, **Delivery location ID**, the delivery address
  fields and **Delivery name** for the recipient. Include **Delivery country**
  when giving an address. Enter **Delivery note**, **Receipt reference**,
  **Tender reference** and **Contract reference** separately. Invoices have
  a **Project reference**. For a credit note, use an attachment row with the
  project identifier as **Document ID** and **Document type code** `50`.
- Enter **Payment terms** as text. For a bank transfer, use **Payment means**
  `30`, **IBAN**, and optionally **Account name**, **Payment provider ID**
  and **Payment ID**. Additional bank accounts go in `einvoice_accounts`,
  `einvoice_credit_note_accounts` or `einvoice_correction_accounts`.
  Give each row its own payment means and account. A credit note can have
  optional refund instructions and a due date.
- For a card, select the appropriate payment means and enter **Card network
  ID** and **Card last 4 to 6 digits**. A mask such as `**** 1234` is accepted.
  Never enter a full card number. For direct debit use **Mandate reference**
  and **Debited account**. Enter the bank-assigned **SEPA creditor ID**
  for SEPA direct debit. Clear unrelated account fields when switching methods.

## Attach a PDF or another supporting document

Before **Check**, select the outgoing channel and saved record in the digital
postman. Use the attachment button to choose a nonempty file up to 2 MiB.
Give each file a distinct name. Repeat for additional files. The picker
records the file’s media type. The [local validator](peppol_validation.md)
checks whether Peppol permits that type during **Check**. The digital
postman checks it again during **Send**.

The attachment rows are in `einvoice_attachments`,
`einvoice_credit_note_attachments` or `einvoice_correction_attachments`.
Each has a parent link and **Document ID**. The picker supplies **File name**,
**MIME type** and base64 **Content**. Add a description if useful. For an
external reference use **URI** instead of file fields. A reference can
also consist of the document ID alone. Leave **Document type code** empty
for ordinary supporting files. Review the XML before sending. Embedded
documents travel with the invoice and become part of the archived XML.

## Correct nonfinancial details

Create an `einvoice_corrections` row for an accepted invoice. Give it a new
number and issue date and select **Original invoice**. Correct copied values
such as the party's legal name, registration or VAT ID, address, contacts,
order, delivery, dates, terms or payment instructions. Include **Tax point
date** when delivery and issue dates differ.

The correction names the original invoice first, then carries forward its
preceding references, including settled advances. It keeps the original
supporting documents and additional bank accounts. Add only new documents
in `einvoice_correction_attachments`, each with a distinct document ID and
file name. Edit the primary account on the correction header. To add an
account, create an `einvoice_correction_accounts` row. To replace one
additional account, put its old IBAN in **Replaces IBAN** and enter the
complete new payment instructions on that row, including its **IBAN**.

To fix an item name, add an `einvoice_correction_items` row. Select
**Correction**, enter the **Line ID** from the issued invoice and the
**Corrected item name**. For example, enter `2` and `Travel to Bratislava`
to correct just the item name on line 2. Add one row per changed line.
Each ID must identify exactly one original line.

The 384 correction reuses the original lines, quantities, prices, VAT rows
and adjustments. The copied totals, prepayments and rounding stay locked.
Use the credit or debit workflow for changes to quantities or money.
**Check** compares the source data with the accepted invoice. Review the
corrected XML, including the references and payment accounts, before sending.
