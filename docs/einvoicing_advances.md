# Slovak VAT and advances

These steps use the [SK eFaktúra preset](../src/modules/einvoicing/presets/sk_efaktura_peppol_bis3.json).
Start with the [sandbox invoice example](einvoicing_providers.md#send-an-invoice-for-two-chairs-to-your-own-sandbox-inbox).

## Enter the supplier and VAT information

On the seller in `einvoice_parties`, use **Legal information** for the
legal form and register details, including the court, section and entry
number where applicable. These appear together in the supplier’s
`CompanyLegalForm` (BT-33). Keep **Registration ID** and **VAT ID** separate.

On the invoice, credit note or correction, enter **Tax point date** for the
VAT date. **Check** requires it when the supply and issue dates differ.

For an invoice or credit note in a currency other than EUR, enter
**VAT currency code** as `EUR` and **VAT in EUR** as the converted VAT
total for the whole document. For example, on a CZK invoice, leave the
lines, VAT rows and payable amount in CZK. Enter the EUR result from your
accounting system separately. Kompress does not fetch exchange rates.
For Slovak suppliers, **Check** requires EUR as the VAT currency. The
[local validator](peppol_validation.md) checks VAT totals and their signs
during **Check**. The digital postman checks them again during **Send**.
Look for two VAT totals in the XML, with a VAT breakdown only under the
first. Corrections reuse the original amounts. On EUR invoices leave both
extra fields empty.

## Record a taxed advance

1. In `einvoices`, give the receipt its own **Number** and set **Type code**
   to `388`. Enter the actual **Issue date**. If payment arrived that day,
   **Tax point date** can stay empty. The reminder then uses the issue date.
   For an earlier payment enter its actual date as **Tax point date**.
   The reminder counts 15 days from payment, independently of **Due date**.
2. Enter the advance in `einvoice_vat` and `einvoice_lines`. For example,
   100.00 EUR net at 23% gives 23.00 EUR VAT and 123.00 EUR gross.
3. Enter the received 123.00 EUR as **Prepaid amount** on this receipt.
   **Check** should show 0.00 EUR payable. It warns if a balance remains.
   Send the receipt and wait for acceptance.

## Deduct the advance on the final invoice

1. Create a new `380` invoice for the same seller, buyer and currency.
   Enter the full goods or services as positive lines.
2. Enter the receipt’s **Number** under **Original invoice number**.
   If entering **Original issue date**, use the receipt’s issue date.
   For each additional receipt, add one `einvoice_references` row linked
   through **Invoice** to the final invoice. List each receipt once.
3. For each portion you deduct, add one `einvoice_lines` row per receipt
   and VAT category and rate. Use **Quantity** `-1`, **Price base quantity**
   `1` and a positive **Unit price** equal to that net portion. Link
   **VAT row** to a row on the final invoice with the original category
   and rate, even if the new supply uses a different rate.
4. Leave **Prepaid amount** at zero unless there is a separate untaxed
   prepayment. For 300.00 EUR of goods at 23% and the receipt above, the
   negative line removes 100.00 EUR net and 23.00 EUR VAT. The remaining
   balance is 246.00 EUR. Entering the same receipt under **Prepaid amount**
   would deduct it twice.

For a payment without a tax invoice, enter just **Prepaid amount** on
the final invoice. It reduces the payable amount and leaves VAT unchanged.

For a partial deduction of 40.00 EUR net from that receipt, use a negative
line with a unit price of 40.00 EUR. The remaining 60.00 EUR net is available
for a later final invoice. Repeat the original reference on that invoice.
Each rate and category has its own balance. When different amounts could
be assigned to more than one receipt at the same rate, use separate final
invoices so the assignment is clear.

**Check** matches local advances using the profile, seller’s electronic
address and receipt number. It compares the negative lines to the issued
XML. A production send reserves the amounts immediately. A confirmed refusal
releases them. While the outcome is uncertain, reconcile or retry that send.
Sandbox sends do not spend a production advance. References to documents
issued elsewhere are exported, but their amounts and prior use must be
checked separately. Enter deduction lines manually.

## Credit a receipt or a final invoice

Use **Original invoice** on the credit note to select one accepted invoice
in the same profile. Its number must identify one local original for the
seller. The seller, buyer and currency must match. The original issue date
may be omitted. If supplied, it must match. Resolve competing deliveries
with the same number first.

- A credit to a `388` receipt reserves the credited net amount in each VAT
  category and rate. A full credit leaves nothing to deduct. For a partial
  credit of 20.00 EUR net against a receipt of 100.00 EUR net, only 80.00 EUR
  net remains. If the receipt has already been used, credit the relevant
  final invoice first to make those amounts available.
- To cancel a final invoice, credit all the original lines using their
  original line IDs, signed quantities, units, net amounts and VAT categories
  and rates. Include negative advance lines with their original signs.
  The VAT breakdown and totals, allowances, charges, prepayments, rounding
  and payable amount must agree with the accepted final invoice. Once this
  full credit is accepted, a replacement can use the amounts previously
  deducted by that final. Other final invoices keep their own deductions.

Partial credits of a final invoice do not release its deductions, even when
several separate credits add up to the total. A pending, rejected, uncertain
or sandbox credit cannot release a production deduction. For a credit to a
receipt, uncertain outcomes keep the credited amounts reserved until resolved.
