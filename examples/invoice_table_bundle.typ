// Server-side table contract.
//
// Registering this template with:
//   profile_name = the target profile
//   table_name   = "invoice"
// creates:
//   invoice
//   invoice_products             (invoice_id -> invoice.id)
//   invoice_products_allocations (invoice_products_id -> invoice_products.id)
//
// The referenced "customer" and "products" tables must already exist in the
// target profile.
//
// File-format rule: this must be the first meaningful Typst declaration.
// Only whitespace and // or /* */ comments may appear before it. Its value is
// always a literal tuple of quoted field paths separated by commas.
#let kompress_fields = (
  "invoice.number",
  "invoice.issued_at",
  "customer.name",
  "products[].name",
  "products[].requested_quantity",
  "products[].unit_price",
  "products[].allocations[].location",
  "products[].allocations[].quantity",
)

// Example data keeps the template directly compilable. Production rendering
// can replace this value with the JSON assembled from the registered tables.
#let invoice = (
  number: "2026-0042",
  issued_at: "2026-07-31",
  customer: "Example Customer",
  products: (
    (
      name: "Example Product",
      requested_quantity: 2,
      unit_price: (amount: "19.90", currency: "EUR"),
      allocations: (
        (location: "Main warehouse", quantity: 2),
      ),
    ),
  ),
)

#set page(paper: "a4", margin: 2cm)
#set text(size: 10pt)

= Invoice #invoice.number

Issued: #invoice.issued_at

Customer: #invoice.customer

#table(
  columns: (1fr, auto, auto),
  inset: 6pt,
  stroke: 0.5pt,
  [*Product*], [*Quantity*], [*Unit price*],
  ..invoice.products.map(product => (
    [#product.name],
    [#product.requested_quantity],
    [#product.unit_price.amount #product.unit_price.currency],
  )).flatten(),
)

#for product in invoice.products {
  if product.allocations.len() > 0 {
    [
      *Allocations for #product.name*

      #for allocation in product.allocations {
        [- #allocation.location: #allocation.quantity]
      }
    ]
  }
}
