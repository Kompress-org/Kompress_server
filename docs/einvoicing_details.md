# Outgoing eFaktúra details

Start with the [sample invoice](einvoicing_providers.md#preview-an-invoice-for-two-chairs)
in a profile with the [SK eFaktúra preset](../src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json).
The tables below belong to that preset. Enabling the module alone does not
populate them from your sales orders.

The preset stores the amounts you supply. A sales connection, an import or
a person entering a draft must provide each **Line amount**, each VAT row’s
**Taxable amount** and **Tax amount**, and the header’s **Line total**,
**Tax exclusive total**, **Tax total**, **Tax inclusive total** and
**Payable amount**. Supply the applicable discounts, charges, prepayment
and rounding too. Changing a quantity or a price leaves those amounts
unchanged until you supply the new values.

Set **Electronic address** and **Electronic address scheme** on the
`einvoice_adresar` rows used to match incoming documents. For a Slovak
company, two formulas in the address book suggest its DIČ under scheme
`0245`. You can overwrite both. If you clear them, the address stays blank
in the XML as well.

An open invoice always shows the seller and buyer from the address book.
Correct them there. Once the invoice is locked or issued, it keeps the
details it had.

**Seller tax id** shows the **DIC** of the seller. The XML carries it beside the
VAT number (BT-32). The buyer's DIČ has no field of its own there. The standard
documents print it from the buyer's electronic address when its scheme is `0245`.

## Price an item or service

Add a row to `einvoice_lines`. Pick **Invoice** and the **VAT row** for
the same invoice. Enter **Item**, **Quantity**, **Unit** and **Unit price**.
For an exemption, you can give the applicable **Exemption reason code**
alongside the **Exemption reason** on the VAT row. The standard invoice prints
both and the **Note**. It adds no legal sentence of its own.
Enter **Price base quantity** 1 for a unit price. For a price of 12.00 EUR per 100
pieces, set the base to 100. A quantity of 25 then costs 3.00 EUR before
discounts and VAT. Use the same unit for the price and quantity. Enter a
code such as `H87` for pieces or `HUR` for hours. A blank unit stays blank
in the XML.

Use **Description** for additional product information and **Line note**
for a comment on the transaction. **Buyer item ID**, **Seller item ID**,
**EAN** and **Origin country** are separate fields. Enter EAN as text,
including leading zeros. The mapping uses scheme `0160` for a GTIN.

Use the same line table for credit notes. Enter the returned quantity and
link the VAT row belonging to this credit note. Put each original invoice
in `einvoice_references` with **Purpose** `change`. For item classifications
use `einvoice_line_codes` and for named attributes use `einvoice_line_properties`.

## Enter a discount or charge

1. Select the **Invoice** that supplies the currency. In `einvoice_line_discounts`
   select its **Line**, or in `einvoice_discounts` select its **VAT row**.
2. Enter a positive **Amount** before VAT. Set **Charge** to false for
   a discount or true for a charge. Give a **Reason** or a **Reason code**.
   For a percentage, also enter **Base amount** and **Percent** together.
   For example, enter 50.00 EUR, 10 and an **Amount** of 5.00 EUR.
   Include the adjustment in the amounts you supply for the line or
   document and its VAT row.
3. For a document discount spanning multiple VAT rates, enter one row for
   each rate with its share of the discount. A line adjustment already
   inherits the line's VAT treatment.

For a 100.00 EUR line, a 5.00 EUR line discount leaves a **Line total**
of 95.00 EUR. A 2.00 EUR document charge on that VAT row makes the taxable
amount 97.00 EUR. At 23%, VAT is 22.31 EUR and the gross total is 119.31 EUR.
A **Prepaid amount** of 20.00 EUR and **Rounding amount** of -0.01 EUR
give a **Payable amount** of 99.30 EUR. Both leave VAT unchanged.
Deduct a previously taxed advance as a negative line. Add the original invoice
to `einvoice_references` with **Purpose** set to `advance`.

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
  and **Payment ID**. **Account name** is the holder of the account. The XML
  has no field for the name of the bank, so the invoice has none either.
  **Payment means text** (BT-82) is optional and names the payment in your own
  words, for example `Dobierka` beside the code `10`. The standard invoice and
  proforma print it exactly as written. Without it they print a word for the code.
  Use `einvoice_accounts` for every account.
  Give each row its own payment means and account. A credit note can have
  optional refund instructions and a due date.
- For a card, select the appropriate payment means and enter **Card network
  ID** and **Card last 4 to 6 digits**. A mask such as `**** 1234` is accepted.
  Never enter a full card number. For direct debit use **Mandate reference**
  and **Debited account**. Enter the bank-assigned **SEPA creditor ID**
  for SEPA direct debit. Clear unrelated account fields when switching methods.

## Attach a PDF or another supporting document

Under **Outgoing invoices**, choose the draft and use **Attach file** before review.
The picker takes a PDF, PNG, JPEG, CSV, XLSX or ODS file and an optional
description. Give each file a distinct name. Repeat for additional files.
Encoding a file in XML increases its size by about a third. Review the complete
XML again after adding attachments.

The attachment rows are in `einvoice_attachments`.
Each has a parent link and **Document ID**. The picker supplies **File name**,
**MIME type**, base64 **Content** and the **Description**. For an
external reference use **URI** instead of file fields. A reference can
also consist of the document ID alone. Leave **Document type code** empty
for ordinary supporting files. The standard invoice and proforma list the file
names, or the document ID where there is no file. Review the XML before issuing.
Embedded documents travel with the invoice and become part of the archived XML.

## Correct nonfinancial details

A 384 has its own header and children in the same tables as the accepted
invoice. Use a new number and issue date and link the accepted original in
`einvoice_references`. Preserve its earlier references, including advances.
Edit a name, street or description directly on the draft. Edit accounts and
attachments on their own rows. Review the full draft before issuing.
