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
For Slovak suppliers, **Check** requires EUR as the VAT currency. The optional
local validator and the digital postman check the VAT totals and their signs.
Look for two VAT totals in the XML, with a VAT breakdown only under the
first. Corrections reuse the original amounts. On EUR invoices leave both
extra fields empty.

## Record a taxed advance

1. In `einvoices`, give the receipt its own **Number** and set **Type code**
   to `388`. Use the day the payment arrived as **Tax point date**. Enter
   the actual **Issue date**. The sending reminder counts 15 days from
   the receipt of payment, independently of the customer’s **Due date**.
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
3. For each VAT base on each receipt, add a separate `einvoice_lines` row
   on the final invoice. Use **Quantity** `-1`, **Price base quantity** `1`
   and a positive **Unit price** equal to that original net base. Link
   **VAT row** to a row on the final invoice with the original category
   and rate, even if the new supply uses a different rate.
4. Leave **Prepaid amount** at zero unless there is a separate untaxed
   prepayment. For 300.00 EUR of goods at 23% and the receipt above, the
   negative line removes 100.00 EUR net and 23.00 EUR VAT. The remaining
   balance is 246.00 EUR. Entering the same receipt under **Prepaid amount**
   would deduct it twice.

For a payment without a tax invoice, enter just **Prepaid amount** on
the final invoice. It reduces the payable amount and leaves VAT unchanged.

**Check** matches local advances using the profile, seller’s electronic
address and receipt number. It compares the negative lines to the issued
XML. A production send reserves the full advance until a confirmed refusal
releases it. While the outcome is uncertain, reconcile or retry that send.
Sandbox sends do not spend a production advance. References to documents
issued elsewhere are exported, but their amounts and prior use must be
checked separately. The preset does not create deduction lines automatically
or split one taxed advance across several final invoices.
