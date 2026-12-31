// The standard delivery note that goes with the goods, read from the same raw data as invoice.typ.
// It names no price. The signed foot also proves that goods sold to another EU country arrived there.
#let kompress_fields = (
  "einvoices.Number",
  "einvoices.Delivery note",
  "einvoices.Issue date",
  "einvoices.Delivery date",
  "einvoices.Order reference",
  "einvoices.Sales order reference",
  "einvoices.Buyer reference",
  "einvoices.Contract reference",
  "einvoices.Project reference",
  "einvoices.Receipt reference",
  "einvoices.Tender reference",
  "einvoices.Seller name",
  "einvoices.Seller street",
  "einvoices.Seller postal code",
  "einvoices.Seller city",
  "einvoices.Seller country",
  "einvoices.Seller registration id",
  "einvoices.Seller vat id",
  "einvoices.Seller legal information",
  "einvoices.Seller telephone",
  "einvoices.Seller contact",
  "einvoices.Seller email",
  "einvoices.Seller tax id",
  "einvoices.Seller electronic address",
  "einvoices.Seller electronic address scheme",
  "einvoices.Buyer name",
  "einvoices.Buyer street",
  "einvoices.Buyer postal code",
  "einvoices.Buyer city",
  "einvoices.Buyer country",
  "einvoices.Buyer registration id",
  "einvoices.Buyer vat id",
  "einvoices.Buyer telephone",
  "einvoices.Buyer contact",
  "einvoices.Buyer email",
  "einvoices.Buyer electronic address",
  "einvoices.Buyer electronic address scheme",
  "einvoices.Delivery name",
  "einvoices.Delivery street",
  "einvoices.Delivery postal code",
  "einvoices.Delivery city",
  "einvoices.Delivery country",
  "einvoices.Delivery location ID",
  "einvoice_lines[].einvoice_lines.Seller item ID",
  "einvoice_lines[].einvoice_lines.Buyer item ID",
  "einvoice_lines[].einvoice_lines.EAN",
  "einvoice_lines[].einvoice_lines.Origin country",
  "einvoice_lines[].einvoice_lines.Order line reference",
  "einvoice_lines[].einvoice_lines.Item",
  "einvoice_lines[].einvoice_lines.Description",
  "einvoice_lines[].einvoice_lines.Line note",
  "einvoice_lines[].einvoice_lines.Quantity",
  "einvoice_lines[].einvoice_lines.Unit",
  "einvoice_lines[].einvoice_line_codes[].einvoice_line_codes.Code",
  "einvoice_lines[].einvoice_line_codes[].einvoice_line_codes.Scheme",
  "einvoice_lines[].einvoice_line_properties[].einvoice_line_properties.Name",
  "einvoice_lines[].einvoice_line_properties[].einvoice_line_properties.Value",
)

// ---------- Paper ----------

// Change these freely. The number of lines on a page follows from them.
#let margin = (top: 10mm, bottom: 10mm, left: 20mm, right: 10mm)
// The letters get smaller by themselves when 75 characters do not fit between the margins.
#let largest-letters = 12pt
// How far apart the lines may stand. The first one is used unless a closer one saves a page.
#let line-spacings = (1.3, 1.25, 1.2, 1.15)

// ---------- Codes of the eFaktura ----------

// An electronic address of this scheme is the DIČ of a Slovak company.
#let tax-number-scheme = "0245"
// The first property of an item with one of these names has a column of its own.
#let batch-property = "Šarža"
#let expiry-property = "Expirácia"
// The code of an item in one of these lists is its customs code. Any other code names its list.
#let customs-lists = ("TSP", "HS")

// ---------- Placing text on the 75 character grid ----------

#let width = 75
// One character is 0.6 of the letter size wide, in the spare font 0.60205.
#let letters = calc.min(largest-letters, (210mm - margin.left - margin.right) / (width * 0.6025))
#let page-lines(spacing) = calc.floor((297mm - margin.top - margin.bottom + (spacing - 1) * letters) / (spacing * letters))
#let rule = "_" * width
#let length-of(text) = text.clusters().len()
#let padded(text, size) = text + " " * calc.max(0, size - length-of(text))

// Joins (column, text) pairs into one line. `end` pairs finish at the column.
#let end(column, text) = (column - length-of(text), text)
// `before` pairs start at the column, or further left when they would pass the limit.
#let before(limit, column, text) = (calc.max(0, calc.min(column, limit - length-of(text))), text)
#let row(..parts) = {
  let line = ""
  for (column, text) in parts.pos() {
    if text == "" { continue }
    // A value longer than its place moves the rest of the line, it is never cut.
    let least = if line == "" or text == "|" { 0 } else { 1 }
    line += " " * calc.max(least, column - length-of(line)) + text
  }
  line
}

// A role and the number of its company, which ends before the limit.
#let titled(role, company, column, limit) = {
  let (start, _) = before(limit, column, company)
  row((0, padded(role, calc.min(10, start - 2)) + ":"), (start, company))
}

// Breaks a text into lines of at most `limit` characters, whole words first.
#let wrap(text, limit) = {
  let lines = ()
  let line = ""
  for word in text.split(" ") {
    while length-of(word) > limit {
      if line != "" { lines.push(line) }
      line = ""
      // A word too long for the line breaks behind its last hyphen or slash.
      let letters = word.clusters()
      let breaks = range(1, limit + 1).filter(i => letters.at(i - 1) in ("-", "/"))
      let cut = breaks.at(-1, default: limit)
      lines.push(letters.slice(0, cut).join())
      word = letters.slice(cut).join()
    }
    if line == "" { line = word } else if length-of(line) + 1 + length-of(word) <= limit {
      line += " " + word
    } else {
      lines.push(line)
      line = word
    }
  }
  lines + (line,)
}

// Breaks only the lines that would run off the page.
#let fold(lines) = lines.map(line => if length-of(line) > width { wrap(line, width) } else { (line,) }).flatten()

// `label: value` for every pair that has a value.
#let labelled(..pairs) = pairs.pos().filter(((_, value)) => value != "").map(((label, value)) => label + ": " + value)

// Puts as many of the texts on a line as fit there whole, with commas between them.
#let pack(texts, limit) = {
  let lines = ()
  for text in texts {
    let longer = lines.at(-1, default: "") + ", " + text
    if lines.len() > 0 and length-of(longer) <= limit { lines.at(-1) = longer } else { lines.push(text) }
  }
  lines
}

// Two columns side by side, for texts that may need more lines.
#let beside(left, right) = range(calc.max(left.len(), right.len())).map(i => row(
  (0, left.at(i, default: "")), (45, right.at(i, default: "")),
))

// The goods as a table. Every product has its numbers on its first line, and a
// long text goes on below itself, inside its own column. Without the prices the
// names and the batch numbers have the whole middle of the line.
#let goods-table(products, heads) = {
  let widest(key, least, most) = calc.min(most, calc.max(least, ..products.map(product => length-of(product.at(key)))))
  let card = widest("card", 4, 12)
  let (name, batch) = (widest("name", length-of(heads.name), width), widest("batch", length-of(heads.batch), width))
  let expiry = if heads.expiry == "" { 0 } else { widest("expiry", length-of(heads.expiry), 10) }
  let unit = widest("unit", length-of(heads.unit), 8)

  let name-start = card + 2
  let unit-start = width - widest("count", length-of(heads.count), width) - unit - 2
  let expiry-start = if expiry == 0 { unit-start } else { unit-start - expiry - 2 }
  let room = expiry-start - name-start - 4
  if name + batch > room {
    // The two share the room so that the goods need the fewest lines, a batch number stays whole if it can.
    let half = calc.max(5, calc.quo(room, 2))
    let longest = calc.max(0, ..products.map(product => product.batch.split(" ")).flatten().map(length-of))
    let name-beside(batch) = calc.max(8, calc.min(name, room - batch))
    let lines(batch) = products.map(product => calc.max(
      wrap(product.name, name-beside(batch)).len(), wrap(product.batch, batch).len(),
    )).sum(default: 0)
    let shares = range(calc.clamp(longest, 5, half), calc.clamp(batch, 5, half) + 1)
    batch = shares.rev().sorted(key: lines).first()
    name = name-beside(batch)
  }
  // The batch numbers stand in the middle of the line, a long one starts further left.
  let batch-start = calc.max(name-start + name + 2, calc.min(36, expiry-start - batch - 2))

  let line(card, name, batch, expiry, unit, count) = row(
    (0, card), (name-start, name), (batch-start, batch), (expiry-start, expiry), (unit-start, unit), end(width, count),
  )
  let rows = products.map(product => {
    let cells = (
      wrap(product.card, card), wrap(product.name, name), wrap(product.batch, batch),
      wrap(product.expiry, calc.max(8, expiry)), wrap(product.unit, unit), (product.count,),
    )
    let lines = range(calc.max(..cells.map(cell => cell.len()))).map(i => line(..cells.map(cell => cell.at(i, default: ""))))
    // Everything else about a product stands under its name and may use the rest of the line.
    let room = width - name-start
    let details = (..product.details, ..pack(product.codes, room)).map(text => wrap(text, room)).flatten()
    lines + details.map(text => row((name-start, text)))
  })
  (head: line(heads.card, heads.name, heads.batch, heads.expiry, heads.unit, heads.count), rows: rows)
}

// ---------- Reading the data ----------

// Line breaks, tabs, hard spaces and invisible characters would move the columns.
#let clean(text) = text.replace(regex("\\s+"), " ").replace(regex("\\p{C}"), "").trim()

// A missing or empty value is an empty text.
#let field(record, name) = {
  let value = record.at(name, default: none)
  if type(value) == str { clean(value) } else if type(value) in (int, float) { str(value).replace("\u{2212}", "-") } else { "" }
}

#let part(record, name) = {
  let value = record.at(name, default: none)
  if type(value) == dictionary { value } else { (:) }
}

#let list(record, name) = {
  let value = record.at(name, default: none)
  if type(value) != array { return () }
  // Keep child lists alongside the columns of their parent row.
  value.filter(item => type(item) == dictionary).map(item => item + part(item, name))
}

// The words of the document in its language. Without `labels` the Slovak ones stand in.
#let wording(data) = {
  let labels = part(data, "labels")
  (key, fallback) => {
    let text = field(labels, key)
    if text == "" { fallback } else { text }
  }
}

// Our number of the order before the one of the customer, OP26-0004/PO-88.
#let order-number(invoice) = {
  let numbers = ("Sales order reference", "Order reference").map(name => field(invoice, name))
  numbers.filter(text => text != "").join("/", default: "")
}

// The other numbers the invoice names. Each one stands there only when the invoice has it.
#let other-numbers(t, invoice) = pack(labelled(
  (t("buyer-reference", "Referencia zákazníka"), field(invoice, "Buyer reference")),
  (t("contract", "Zmluva"), field(invoice, "Contract reference")),
  (t("project", "Projekt"), field(invoice, "Project reference")),
  (t("tender", "Verejná zákazka"), field(invoice, "Tender reference")),
  (t("receipt", "Príjemka"), field(invoice, "Receipt reference")),
  (t("delivery-location", "ID miesta dodania"), field(invoice, "Delivery location ID")),
), width)

// The codes of an item, which share their lines.
#let item-codes(t, item) = labelled(
  (t("ean", "EAN"), field(item, "EAN")),
  ..list(item, "einvoice_line_codes").map(code => {
    let name = field(code, "Scheme")
    (if name in customs-lists { t("customs-code", "Colný kód") } else { clean(t("code", "Kód") + " " + name) }, field(code, "Code"))
  }),
  (t("origin", "Krajina pôvodu"), field(item, "Origin country")),
  (t("buyer-item", "Kód tovaru u zákazníka"), field(item, "Buyer item ID")),
  (t("order-line", "Riadok objednávky"), field(item, "Order line reference")),
)

// 20.00 -> 20
#let plain-number(raw) = if raw.contains(".") { raw.trim("0", at: std.end).trim(".", at: std.end) } else { raw }

// Reads 2017-12-28, also with a time or a time zone behind it. Anything else is none.
#let day(raw) = {
  let found = raw.match(regex("^(\\d{4})-(\\d{2})-(\\d{2})([TZ +-]|$)"))
  if found == none { return none }
  let (year, month, day) = found.captures.slice(0, 3).map(int)
  if year > 9998 or month < 1 or month > 12 or day < 1 { return none }
  let next-month = datetime(year: year + calc.quo(month, 12), month: calc.rem(month, 12) + 1, day: 1)
  if day > (next-month - duration(days: 1)).day() { return none }
  datetime(year: year, month: month, day: day)
}

// 2017-12-28 -> 28-12-17
#let short-date(raw) = {
  let date = day(raw)
  if date == none { raw } else { date.display("[day]-[month]-[year repr:last_two]") }
}

// ---------- Codes in words ----------

#let unit-words(t) = {
  let pieces = t("pieces", "ks")
  (
    C62: pieces, H87: pieces, EA: pieces, NAR: pieces, PCE: pieces, XPP: pieces,
    KGM: "kg", GRM: "g", TNE: "t", LTR: "l", MLT: "ml", MTR: "m", KMT: "km", MTK: "m2", MTQ: "m3", KWH: "kWh",
    HUR: t("hour", "hod"), DAY: t("day", "deň"), MON: t("month", "mes"), SET: t("set", "sada"), PR: t("pair", "pár"),
    XPK: t("pack", "bal"), XBX: t("box", "krab"), XCT: t("carton", "kart"), XPX: t("pallet", "pal"),
  )
}

// What a finished delivery note has. A gap stays blank on the paper and is named in a warning above the preview.
// To refuse the print instead, call panic with the same text.
#let missing(data) = {
  let t = wording(data)
  let invoice = part(data, "einvoices")
  let items = list(data, "einvoice_lines")
  let blank(..names) = names.pos().any(name => field(invoice, name) == "")
  let gaps = (
    (t("missing-delivery-note-number", "číslo dodacieho listu"), blank("Delivery note")),
    (t("missing-supplier-name", "názov dodávateľa"), blank("Seller name")),
    (t("missing-supplier-address", "adresa dodávateľa"), blank("Seller street", "Seller city")),
    (t("missing-customer-name", "názov odberateľa"), blank("Buyer name")),
    // Without a place of delivery the goods go to the address of the buyer.
    (t("missing-delivery-address", "adresa dodania"), blank("Delivery street", "Delivery city") and blank("Buyer street", "Buyer city")),
    (t("missing-delivered", "dátum dodania"), day(field(invoice, "Delivery date")) == none),
    (t("missing-delivery-note-lines", "položky dodacieho listu"), items.len() == 0),
    (t("missing-item-name", "názov položky"), items.any(item => field(item, "Item") == "")),
    (t("missing-quantity", "množstvo položky"), items.any(item => field(item, "Quantity") == "")),
  )
  gaps.filter(((_, gap)) => gap).map(((label, _)) => label)
}

// ---------- The delivery note ----------

// The lines of every page, and how far apart they stand.
#let lay-out(data) = {
  let t = wording(data)
  let invoice = part(data, "einvoices")
  let items = list(data, "einvoice_lines")
  let property(item, name) = {
    let found = list(item, "einvoice_line_properties").find(property => field(property, "Name") == name)
    if found == none { "" } else { field(found, "Value") }
  }
  let with-expiry = items.any(item => property(item, expiry-property) != "")

  let dated(label, raw) = padded(label, 17) + ":" + short-date(raw)
  let (issued, delivered) = (field(invoice, "Issue date"), field(invoice, "Delivery date"))

  // Once the buyer or the delivery is in another country than the seller, every address names its own.
  let countries = ("Seller", "Buyer", "Delivery").map(side => upper(field(invoice, side + " country")))
  let abroad = countries.slice(1).any(code => code not in ("", countries.first()))
  let country(side) = if abroad { upper(field(invoice, side + " country")) } else { "" }
  let place(side) = clean(field(invoice, side + " postal code") + " " + field(invoice, side + " city") + " " + country(side))
  let seat = (field(invoice, "Seller name"), field(invoice, "Seller street"), place("Seller")).filter(text => text != "").join(", ", default: "")

  let address(limit) = (
    field(invoice, "Buyer name"),
    field(invoice, "Buyer street"),
    row((0, field(invoice, "Buyer postal code")), (9, clean(field(invoice, "Buyer city") + " " + country("Buyer")))),
  ).filter(text => text != "").map(text => wrap(text, limit)).flatten()
  let (left, right) = (address(39), address(30))
  // A shorter address stands at the bottom, as on the old form.
  let height = calc.max(4, left.len(), right.len())
  let addresses = range(-height, 0).map(i => row(
    (0, left.at(i, default: "")), (40, "|"), (45, right.at(i, default: "")),
  ))
  let company(side, start) = row((0, t("company-id", "IČO") + ":"), (start, field(invoice, side + " registration id")))
  // The XML has an element only for the DIČ of the seller. The one of the buyer can only be its electronic address.
  let addressed-tax-id(side) = if field(invoice, side + " electronic address scheme") == tax-number-scheme {
    field(invoice, side + " electronic address")
  } else { "" }
  let own-tax-id = field(invoice, "Seller tax id")
  let seller-tax-id = if own-tax-id == "" { addressed-tax-id("Seller") } else { own-tax-id }
  let buyer-tax-id = addressed-tax-id("Buyer")
  let tax-id(number) = t("tax-id", "DIČ") + ":" + number
  let vat-id(side) = t("vat-id", "IČ DPH") + ":" + field(invoice, side + " vat id")
  // Both numbers of the buyer share a line when they end before the one in the middle.
  let buyer-ids = {
    let tax = tax-id(buyer-tax-id) + if buyer-tax-id != "" { "," }
    let line = row((0, tax), before(39, 19, vat-id("Buyer")))
    if length-of(line) <= 39 { (line,) } else { wrap(tax, 39) + wrap(vat-id("Buyer"), 39) }
  }

  let heading = t("delivery-note", "Dodací list")
  let (own-number, invoice-number) = (field(invoice, "Delivery note"), field(invoice, "Number"))
  // The number of the invoice never stands in for the number of the delivery note.
  let number = upper(heading) + " " + t("number", "č.") + ": " + own-number
  let belongs = if invoice-number == "" { "" } else { t("invoice-number", "Faktúra č.") + ": " + invoice-number }
  // The invoice ends before the 13 characters of the page count. Beside a long number it goes to its own line.
  let fits = length-of(number) + length-of(belongs) <= 60
  let (beside-number, below-number) = if fits { (belongs, "") } else { ("", belongs) }
  let number-start = calc.clamp(60 - length-of(number) - length-of(beside-number), 0, 22)
  let title(page) = fold((
    row((number-start, number), end(62, beside-number), end(width, page)),
    ..if below-number == "" { () } else { (row(before(width, 22, below-number)),) },
  ))

  let units = unit-words(t)
  let products = items.map(item => {
    let code = field(item, "Unit")
    // An item with two batches has two such properties. The second one stands below like any other.
    let properties = list(item, "einvoice_line_properties")
    let placed = (batch-property, expiry-property).map(name => properties.position(property => field(property, "Name") == name))
    let others = properties.enumerate()
      .filter(((i, _)) => i not in placed)
      .map(((_, property)) => (field(property, "Name"), field(property, "Value")).filter(text => text != "").join(": ", default: ""))
    (
      card: field(item, "Seller item ID"),
      name: field(item, "Item"),
      batch: property(item, batch-property),
      expiry: property(item, expiry-property),
      unit: upper(units.at(code, default: code)),
      count: plain-number(field(item, "Quantity")),
      details: (field(item, "Description"), ..others, field(item, "Line note")).filter(text => text != ""),
      codes: item-codes(t, item),
    )
  })
  let table = goods-table(products, (
    card: upper(t("code", "Kód")),
    name: t("goods", "Tovar"),
    batch: t("batch", "Šarža"),
    expiry: if with-expiry { t("expiry", "EXP") } else { "" },
    unit: t("unit", "MJ"),
    count: t("count", "Počet"),
  ))
  let goods-head = (rule, table.head, "")

  let street = field(invoice, "Delivery street")
  let city = place("Delivery")
  let delivery = if length-of(street) < 22 and length-of(city) < 23 {
    (row((0, street), (22, city)),)
  } else { wrap(street, 44) + wrap(city, 44) }
  let contact = ("Seller telephone", "Seller contact", "Seller email").map(name => field(invoice, name)).filter(text => text != "").join(", ", default: "")
  let buyer-contact = ("Buyer contact", "Buyer telephone", "Buyer email").map(name => field(invoice, name)).filter(text => text != "").join(", ", default: "")

  let head = fold((
    rule,
    row(
      (0, titled(t("supplier", "Dodávateľ"), company("Seller", 6), 17, 33)),
      (34, dated(t("delivered", "Dátum dodania"), delivered)),
    ),
    row((0, tax-id(seller-tax-id)), (34, if issued == "" { "" } else { dated(t("issued", "Dátum vyhotovenia"), issued) })),
    vat-id("Seller"),
    t("seat", "sídlo") + ": " + seat,
    ..(field(invoice, "Seller legal information"),).filter(text => text != ""),
    t("phone", "tel. kontakt") + ": " + contact,
    rule,
    row(
      (0, titled(t("customer", "Odberateľ"), company("Buyer", 8), 21, 39)),
      (40, "|"), (45, t("postal-customer", "Poštová adresa odberateľa") + ":"),
    ),
    ..buyer-ids.map(line => row((0, line), (40, "|"))),
    ..addresses,
    "-" * width,
    t("store-customer", "Adresa skladu odberateľa") + ": " + field(invoice, "Delivery name"),
    ..beside(delivery, wrap(buyer-contact, 30)),
    t("order", "Objednávka") + ": " + order-number(invoice),
    ..other-numbers(t, invoice),
    ..goods-head,
  ))

  // Every product is a group of lines that stays together on one page.
  // Only an absurdly long product is cut, so that a page can hold it.
  let goods = table.rows.map(group => fold(group).chunks(15)).join(default: ())

  // Filled in by hand. The name of the recipient, the place, the day, the vehicle and the driver
  // are what the tax office asks for when the goods left for another EU country.
  let blank(label, size) = label + ": " + "_" * calc.max(8, size - length-of(label) - 2)
  let foot = fold((
    "",
    t("defects", "Viditeľné vady a chýbajúce kusy") + ":",
    "",
    rule,
    "",
    row((0, t("handed-over", "Odovzdal") + ":"), (40, t("received", "Prevzal") + ":")),
    row((0, "(" + t("name-signature", "meno, podpis") + ")"), (40, "(" + t("printed-name-signature", "meno paličkovým písmom, podpis") + ")")),
    "", "", "",
    row((0, blank(t("vehicle", "EČ vozidla"), 26)), (40, blank(t("received-on", "Dátum prevzatia"), 34))),
    "",
    row((0, blank(t("driver", "Vodič"), 26)), (40, blank(t("received-at", "Miesto prevzatia"), 34))),
    "(" + t("printed-name", "paličkovým písmom") + ")",
    "",
    blank(t("driver-signature", "Podpis vodiča"), 26),
  ))

  // ---------- Pages ----------

  let page-word = t("page", "strana")
  let count-lines(groups) = groups.map(group => group.len()).sum(default: 0)
  let title-lines = 1 + title(page-word + " 99/99").len()

  // Fills one page after another. Returns the products of every page.
  let split(limit) = {
    let sheets = ((),)
    let used = title-lines + head.len()
    let rest = count-lines(goods)
    for (i, group) in goods.enumerate() {
      let all-fits = used + rest + foot.len() <= limit
      let one-fits = i + 1 < goods.len() and used + group.len() + 1 <= limit
      if not all-fits and not one-fits {
        sheets.push(())
        used = title-lines + goods-head.len()
      }
      sheets.at(-1).push(group)
      used += group.len()
      rest -= group.len()
    }
    // The last page gets a few products from the page before, never just one.
    while sheets.len() > 1 and sheets.last().len() < 4 and sheets.at(-2).len() > 4 {
      let moved = (sheets.at(-2).last(), ..sheets.last())
      if title-lines + goods-head.len() + count-lines(moved) + foot.len() > limit { break }
      sheets.at(-1) = moved
      sheets.at(-2) = sheets.at(-2).slice(0, -1)
    }
    sheets
  }

  // The lines move a little closer together only when that saves a page.
  let choices = line-spacings.map(spacing => (spacing, page-lines(spacing), split(page-lines(spacing))))
  let fewest = calc.min(..choices.map(((_, _, sheets)) => sheets.len()))
  let (spacing, limit, sheets) = choices.find(((_, _, sheets)) => sheets.len() == fewest)

  let pages = sheets.enumerate(start: 1).map(((number, groups)) => {
    let page = if sheets.len() > 1 { page-word + " " + str(number) + "/" + str(sheets.len()) } else { "" }
    let lines = (rule, ..title(page), ..if number == 1 { head } else { goods-head }, ..groups.flatten())
    if number < sheets.len() { (..lines, row(end(width, t("continued", "pokračovanie na ďalšej strane")))) } else {
      // The signatures always stand at the bottom of the last page.
      lines + ("",) * calc.max(0, limit - lines.len() - foot.len()) + foot
    }
  })
  (title: heading + " " + own-number, spacing: spacing, pages: pages)
}

#let kompress_render(data) = {
  let t = wording(data)
  let gaps = missing(data)
  let (title, spacing, pages) = lay-out(data)

  set document(title: title)
  set page(paper: "a4", margin: margin, fill: white)
  let gap = (spacing - 1) * letters
  set par(leading: gap, spacing: gap)
  set block(spacing: gap)
  show raw: set text(
    font: ("JetBrainsMonoNL NFM", "DejaVu Sans Mono"),
    size: letters, fill: black, top-edge: 0.8em, bottom-edge: -0.2em,
  )
  // Kompress shows this above the PDF, nothing of it is printed. It has to stand behind `set page`.
  if gaps.len() > 0 { [#metadata(t("missing", "Chýbajú údaje") + ": " + gaps.join(", ")) <kompress-warning>] }
  // The block is wider than the lines, so no font can break them.
  pages.map(lines => block(width: 120%, raw(lines.join("\n"), block: true))).join(pagebreak())
}
