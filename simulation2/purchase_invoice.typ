#let kompress_fields = (
  "invoice.number",
  "invoice.received_at",
  "invoice.due_at",
  "supplier.name",
  "supplier.vat_id",
  "invoice.subtotal",
  "invoice.tax_total",
  "invoice.total",
  "invoice.currency",
  "invoice.status",
  "items[].description",
  "items[].quantity",
  "items[].unit",
  "items[].unit_price",
  "items[].tax_rate",
  "items[].line_total",
)

#let value(data, key) = data.at(key, default: "")

#let kompress_render(data) = {
  let invoice = data.at("invoice", default: (:))
  let supplier = data.at("supplier", default: (:))
  let items = data.at("items", default: ())
  let currency = value(invoice, "currency")

  set page(paper: "a4", margin: 18mm)
  set text(font: "Libertinus Sans", size: 9pt)

  [
    #text(18pt, weight: "bold")[PURCHASE INVOICE]
    #align(right)[*#value(invoice, "number")*]

    #v(7mm)
    *Supplier:* #value(supplier, "name") \
    *VAT ID:* #value(supplier, "vat_id")

    #v(5mm)
    Received: #value(invoice, "received_at") \
    Due: #value(invoice, "due_at")

    #v(7mm)
    #table(
      columns: (3fr, auto, auto, auto, auto),
      inset: 5pt,
      stroke: 0.4pt + rgb("d5dbe3"),
      fill: (x, y) => if y == 0 { rgb("edf2f7") },
      [*Description*], [*Qty*], [*Unit price*], [*VAT*], [*Total*],
      ..items.map(item => (
        [#value(item, "description")],
        [#value(item, "quantity") #value(item, "unit")],
        [#value(item, "unit_price") #currency],
        [#value(item, "tax_rate")%],
        [#value(item, "line_total") #currency],
      )).flatten(),
    )

    #v(7mm)
    #align(right)[
      Subtotal: #value(invoice, "subtotal") #currency \
      VAT: #value(invoice, "tax_total") #currency \
      *Total: #value(invoice, "total") #currency*
    ]

    #v(1fr)
    Status: #value(invoice, "status") · simulation2 purchasing fixture
  ]
}
