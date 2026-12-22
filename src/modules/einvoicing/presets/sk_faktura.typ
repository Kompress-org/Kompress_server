#let kompress_fields = (
  "number", "type", "title", "issued", "delivered", "due",
  "order", "buyer_reference", "original", "original_issued", "note",
  "payment", "payment_label", "payment_symbol", "iban", "bic",
  "seller.name", "seller.registration_id", "seller.tax_id", "seller.vat_id",
  "seller.street", "seller.postal_code", "seller.city", "seller.country",
  "seller.register", "seller.email", "seller.phone",
  "buyer.name", "buyer.registration_id", "buyer.tax_id", "buyer.vat_id",
  "buyer.street", "buyer.postal_code", "buyer.city", "buyer.country",
  "lines[].number", "lines[].item", "lines[].quantity", "lines[].unit",
  "lines[].unit_price", "lines[].vat_rate", "lines[].amount",
  "vat[].rate", "vat[].base", "vat[].tax", "vat[].reason",
  "net", "tax", "gross", "balance_label", "payable",
)

// Money arrives as text on an issued document and as amount with currency in a preview.
#let text_of(value) = {
  if value == none { "" } else if type(value) == dictionary {
    value.at("amount", default: "")
  } else { str(value) }
}

#let field(record, key) = text_of(record.at(key, default: none))

// 2027-01-05 -> 5. 1. 2027
#let date_sk(raw) = {
  let parts = raw.split("-")
  if parts.len() != 3 { raw } else {
    str(int(parts.at(2))) + ". " + str(int(parts.at(1))) + ". " + parts.at(0)
  }
}

// 1234567.5 -> 1 234 567,5
#let number_sk(raw) = {
  if raw == "" { return "" }
  let negative = raw.starts-with("-")
  let digits = raw.trim("-", at: start)
  let (whole, fraction) = if digits.contains(".") { digits.split(".") } else { (digits, "") }
  let groups = ()
  while whole.len() > 3 {
    groups.insert(0, whole.slice(whole.len() - 3))
    whole = whole.slice(0, whole.len() - 3)
  }
  groups.insert(0, whole)
  let body = groups.join("\u{a0}")
  if fraction != "" { body += "," + fraction }
  if negative { "-" + body } else { body }
}

// 23.00 -> 23, 0.500 -> 0,5
#let short_number_sk(raw) = {
  number_sk(if raw.contains(".") { raw.trim("0", at: end).trim(".", at: end) } else { raw })
}

#let rate_sk(raw) = if raw == "" { "bez DPH" } else { short_number_sk(raw) + " %" }

// SK3112000000198742637541 -> SK31 1200 0000 1987 4263 7541
#let iban_sk(raw) = {
  let rest = raw.replace(" ", "")
  let groups = ()
  while rest.len() > 4 {
    groups.push(rest.slice(0, 4))
    rest = rest.slice(4)
  }
  groups.push(rest)
  groups.join("\u{a0}")
}

#let kompress_render(data) = {
  let ink = rgb("1d2731")
  let accent = rgb("1f5f8b")
  let muted = rgb("5d6a75")
  let pale = rgb("f1f4f7")
  let rule = rgb("cfd8df")

  let record(key) = {
    let value = data.at(key, default: none)
    if value == none { (:) } else { value }
  }
  let rows(key) = {
    let value = data.at(key, default: none)
    if value == none { () } else { value }
  }
  let seller = record("seller")
  let buyer = record("buyer")
  let lines = rows("lines")
  let recap = rows("vat")
  let title = field(data, "title")
  let number = field(data, "number")
  let payable = data.at("payable", default: none)
  let currency = if type(payable) == dictionary { payable.at("currency", default: "EUR") } else { "EUR" }

  set page(paper: "a4", margin: (x: 16mm, top: 15mm, bottom: 20mm),
    footer: context [
      #set text(size: 7.5pt, fill: muted)
      #line(length: 100%, stroke: 0.5pt + rule)
      #grid(columns: (1fr, auto), gutter: 5mm,
        [#field(seller, "name")#if number != "" [ · #title #number]],
        [Strana #counter(page).display("1 / 1", both: true)])
    ])
  set text(font: ("DejaVu Sans", "Liberation Sans", "Noto Sans", "Libertinus Serif"),
    size: 8.8pt, fill: ink, lang: "sk")
  set par(leading: 0.6em)

  let label(body) = text(size: 7pt, fill: muted, weight: "bold", tracking: 0.5pt, body)
  let filled(items) = items.filter(item => item != none and item != "")
  let stacked(items) = filled(items).join(linebreak())
  let named(name, value) = if value != "" { [#text(fill: muted, name + ":") #value] }
  let party(record, more) = {
    text(size: 10.5pt, weight: "bold", field(record, "name"))
    v(1mm)
    stacked((
      field(record, "street"),
      filled((field(record, "postal_code"), field(record, "city"))).join(" "),
      field(record, "country"),
    ))
    v(1.5mm)
    let ids = stacked((
      named("IČO", field(record, "registration_id")),
      named("DIČ", field(record, "tax_id")),
      named("IČ DPH", field(record, "vat_id")),
      ..more,
    ))
    text(size: 8pt)[#ids]
  }

  grid(columns: (1fr, auto), gutter: 8mm, align: (left + bottom, right + bottom),
    text(size: 14pt, weight: "bold", field(seller, "name")),
    [#label(title)
     #linebreak()#text(size: 16pt, weight: "bold", fill: accent, number)])
  v(2mm)
  line(length: 100%, stroke: 1.4pt + accent)
  v(4mm)

  grid(columns: (1fr, 1fr), gutter: 8mm,
    block(width: 100%, inset: (y: 4mm))[
      #label[DODÁVATEĽ]
      #v(1mm)
      #party(seller, (
        field(seller, "register"),
        named("E-mail", field(seller, "email")),
        named("Telefón", field(seller, "phone")),
      ))
    ],
    block(width: 100%, stroke: 0.8pt + rule, radius: 3pt, inset: 4mm)[
      #label[ODBERATEĽ]
      #v(1mm)
      #party(buyer, ())
    ])
  v(4mm)

  let facts = (
    ("DÁTUM VYHOTOVENIA", date_sk(field(data, "issued"))),
    ("DÁTUM DODANIA", date_sk(field(data, "delivered"))),
    ("DÁTUM SPLATNOSTI", date_sk(field(data, "due"))),
    ("ÚHRADA", field(data, "payment_label")),
    ("OBJEDNÁVKA", field(data, "order")),
    ("ZNAČKA ODBERATEĽA", field(data, "buyer_reference")),
    ("K FAKTÚRE", filled((
      field(data, "original"),
      if field(data, "original_issued") != "" { "zo dňa " + date_sk(field(data, "original_issued")) },
    )).join(" ")),
  ).filter(fact => fact.at(1) != none and fact.at(1) != "")
  block(width: 100%, fill: pale, radius: 3pt, inset: 3.5mm,
    grid(columns: (1fr,) * 4, column-gutter: 4mm, row-gutter: 3.5mm,
      ..facts.map(((name, value)) => [#label(name)#linebreak()#value])))
  v(3mm)

  let payment = (
    ("IBAN", iban_sk(field(data, "iban"))),
    ("BIC", field(data, "bic")),
    ("Variabilný symbol", field(data, "payment_symbol")),
  ).filter(entry => entry.at(1) != "")
  if payment.len() > 0 {
    block(width: 100%, stroke: 0.8pt + accent, radius: 3pt, inset: 3.5mm,
      payment.map(((name, value)) => [#text(fill: muted, name + ":") *#value*]).join(h(8mm)))
    v(3mm)
  }

  let head(title) = text(size: 7pt, fill: white, weight: "bold", title)
  set table.cell(breakable: false)
  table(
    columns: (10mm, 1fr, 17mm, 14mm, 24mm, 16mm, 27mm),
    align: (left, left, right, left, right, right, right),
    inset: (x: 1.8mm, y: 2.2mm), stroke: none,
    fill: (x, y) => if y == 0 { ink } else if calc.even(y) { pale } else { none },
    table.header(..("Č.", "Názov tovaru alebo služby", "Množstvo", "MJ", "Cena za MJ bez DPH", "DPH", "Spolu bez DPH")
      .map(head)),
    ..lines.enumerate(start: 1).map(((position, row)) => (
      if field(row, "number") != "" { field(row, "number") } else { str(position) },
      field(row, "item"),
      short_number_sk(field(row, "quantity")),
      field(row, "unit"),
      number_sk(field(row, "unit_price")),
      rate_sk(field(row, "vat_rate")),
      number_sk(field(row, "amount")),
    )).flatten(),
  )
  v(4mm)

  let reasons = filled(recap.map(row => field(row, "reason"))).dedup()
  block(width: 100%, breakable: false,
    grid(columns: (1fr, 74mm), gutter: 8mm,
      [
        #label[REKAPITULÁCIA DPH V #currency]
        #v(1mm)
        #table(columns: (auto, 1fr, 1fr, 1fr), align: right,
          inset: (x: 1.8mm, y: 1.8mm), stroke: (x, y) => (bottom: 0.4pt + rule),
          ..("Sadzba", "Základ dane", "DPH", "Spolu").map(label),
          ..recap.map(row => (
            rate_sk(field(row, "rate")),
            number_sk(field(row, "base")),
            number_sk(field(row, "tax")),
            if field(row, "base") != "" and field(row, "tax") != "" {
              number_sk(str(decimal(field(row, "base")) + decimal(field(row, "tax"))))
            } else { "" },
          )).flatten())
        #if reasons.len() > 0 [
          #v(2mm)
          #text(size: 8pt, weight: "bold", reasons.join(linebreak()))
        ]
      ],
      block(width: 100%, inset: 4mm, radius: 3pt, stroke: 0.8pt + rule)[
        #grid(columns: (1fr, auto), row-gutter: 2.4mm,
          [Základ dane spolu], [#number_sk(field(data, "net")) #currency],
          [DPH spolu], [#number_sk(field(data, "tax")) #currency],
          [Spolu s DPH], [#number_sk(field(data, "gross")) #currency])
        #v(1.5mm)
        #line(length: 100%, stroke: 1pt + accent)
        #v(1mm)
        #grid(columns: (1fr, auto), align: (left + horizon, right + horizon),
          text(weight: "bold", field(data, "balance_label")),
          text(size: 13pt, weight: "bold", fill: accent)[#number_sk(field(data, "payable")) #currency])
      ]))
  if field(data, "note") != "" {
    v(4mm)
    label[POZNÁMKA]
    linebreak()
    field(data, "note")
  }
}
