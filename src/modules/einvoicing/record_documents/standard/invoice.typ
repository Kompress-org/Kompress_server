// The standard invoice, also as a credit note, a debit note, a correction or an invoice for an advance.
// The type code alone decides which one it is.
// It reads the same raw data as the templates of a profile. Everything on the paper is decided here:
// the title, the wording, the layout and the warnings. No sentence is added to what the invoice says.
#let kompress_fields = (
  "einvoices.Number",
  "einvoices.Type code",
  "einvoices.Issue date",
  "einvoices.Tax point date",
  "einvoices.Delivery date",
  "einvoices.Due date",
  "einvoices.Period start",
  "einvoices.Period end",
  "einvoices.Order reference",
  "einvoices.Sales order reference",
  "einvoices.Buyer reference",
  "einvoices.Contract reference",
  "einvoices.Project reference",
  "einvoices.Receipt reference",
  "einvoices.Tender reference",
  "einvoices.Delivery note",
  "einvoices.Payment terms",
  "einvoices.Note",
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
  "einvoices.Payee name",
  "einvoices.Payee identifier",
  "einvoices.Payee registration ID",
  "einvoices.SEPA creditor ID",
  "einvoices.Tax exclusive total",
  "einvoices.Tax total",
  "einvoices.VAT in EUR",
  "einvoices.Tax inclusive total",
  "einvoices.Prepaid amount",
  "einvoices.Rounding amount",
  "einvoices.Payable amount",
  "einvoice_references[].einvoice_references.Original invoice number",
  "einvoice_references[].einvoice_references.Original issue date",
  "einvoice_accounts[].einvoice_accounts.IBAN",
  "einvoice_accounts[].einvoice_accounts.Account name",
  "einvoice_accounts[].einvoice_accounts.Payment ID",
  "einvoice_accounts[].einvoice_accounts.Payment means",
  "einvoice_accounts[].einvoice_accounts.Payment means text",
  "einvoice_accounts[].einvoice_accounts.Payment provider ID",
  "einvoice_accounts[].einvoice_accounts.Card last 4 to 6 digits",
  "einvoice_accounts[].einvoice_accounts.Card network ID",
  "einvoice_accounts[].einvoice_accounts.Card holder",
  "einvoice_accounts[].einvoice_accounts.Mandate reference",
  "einvoice_accounts[].einvoice_accounts.Debited account",
  "einvoice_attachments[].einvoice_attachments.Document ID",
  "einvoice_attachments[].einvoice_attachments.Document type code",
  "einvoice_attachments[].einvoice_attachments.Description",
  "einvoice_attachments[].einvoice_attachments.File name",
  "einvoice_attachments[].einvoice_attachments.URI",
  "einvoice_discounts[].einvoice_discounts.Charge",
  "einvoice_discounts[].einvoice_discounts.Reason",
  "einvoice_discounts[].einvoice_discounts.Amount",
  "einvoice_lines[].einvoice_lines.Seller item ID",
  "einvoice_lines[].einvoice_lines.Buyer item ID",
  "einvoice_lines[].einvoice_lines.EAN",
  "einvoice_lines[].einvoice_lines.Origin country",
  "einvoice_lines[].einvoice_lines.Order line reference",
  "einvoice_lines[].einvoice_lines.Item",
  "einvoice_lines[].einvoice_lines.Description",
  "einvoice_lines[].einvoice_lines.Line note",
  "einvoice_lines[].einvoice_lines.Period start",
  "einvoice_lines[].einvoice_lines.Period end",
  "einvoice_lines[].einvoice_lines.Quantity",
  "einvoice_lines[].einvoice_lines.Unit",
  "einvoice_lines[].einvoice_lines.Unit price",
  "einvoice_lines[].einvoice_lines.Price base quantity",
  "einvoice_lines[].einvoice_lines.Line amount",
  "einvoice_lines[].einvoice_lines.VAT category",
  "einvoice_lines[].einvoice_lines.VAT rate",
  "einvoice_lines[].einvoice_line_codes[].einvoice_line_codes.Code",
  "einvoice_lines[].einvoice_line_codes[].einvoice_line_codes.Scheme",
  "einvoice_lines[].einvoice_line_properties[].einvoice_line_properties.Name",
  "einvoice_lines[].einvoice_line_properties[].einvoice_line_properties.Value",
  "einvoice_lines[].einvoice_line_discounts[].einvoice_line_discounts.Charge",
  "einvoice_lines[].einvoice_line_discounts[].einvoice_line_discounts.Reason",
  "einvoice_lines[].einvoice_line_discounts[].einvoice_line_discounts.Amount",
  "einvoice_vat[].einvoice_vat.VAT category",
  "einvoice_vat[].einvoice_vat.VAT rate",
  "einvoice_vat[].einvoice_vat.Taxable amount",
  "einvoice_vat[].einvoice_vat.Tax amount",
  "einvoice_vat[].einvoice_vat.Exemption reason",
  "einvoice_vat[].einvoice_vat.Exemption reason code",
)

// ---------- Paper ----------

// Change these freely. The number of lines on a page follows from them.
#let margin = (top: 10mm, bottom: 10mm, left: 20mm, right: 10mm)
// The letters get smaller by themselves when 75 characters do not fit between the margins.
#let largest-letters = 12pt
// How far apart the lines may stand. The first one is used unless a closer one saves a page.
#let line-spacings = (1.3, 1.25, 1.2, 1.15)

// ---------- Codes of the eFaktura ----------

#let invoices = ("380", "388", "389", "393")
#let credit-notes = ("381", "261", "396")
#let debit-notes = ("80", "84", "383", "527")
#let correction = "384"
#let prepayment = "386"
// The buyer writes these for the seller, and every document of the self-billing process.
#let self-billing = ("389", "527", "261")
#let self-billing-process = "urn:fdc:peppol.eu:2017:poacc:selfbilling:01:1.0"
// Without a method, or with an undefined one, the missing IBAN is worth a warning too.
#let undefined-payments = ("", "1")
#let transfers = ("30", "42", "58")
// An electronic address of this scheme is the DIČ of a Slovak company.
#let tax-number-scheme = "0245"
// An item names its category of VAT only when it is another one.
#let usual-category = "S"
// A reference with one of these codes names a project or what is invoiced. It is no attachment.
#let other-references = ("50", "130")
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
// long text goes on below itself, inside its own column. The columns stand where
// the old form had them. Only when a text does not fit there do they move.
#let goods-table(products, heads) = {
  let widest(key, least, most) = calc.min(most, calc.max(least, ..products.map(product => length-of(product.at(key)))))
  let (card, rate) = (widest("card", 4, 12), widest("rate", 2, 6))
  let (name, batch) = (widest("name", length-of(heads.name), width), widest("batch", length-of(heads.batch), width))
  let expiry = if heads.expiry == "" { 0 } else { widest("expiry", length-of(heads.expiry), 10) }
  let unit = widest("unit", length-of(heads.unit), 8)
  let price = widest("price", calc.max(length-of(heads.price), length-of(heads.net)), width)

  let name-start = card + rate + 2
  let price-end = width - widest("count", calc.max(length-of(heads.count), length-of(heads.total)), width) - 2
  let last-unit-start = price-end - price - unit - 2
  let before-expiry(start) = if expiry == 0 { start } else { start - expiry - 2 }
  let unit-start = calc.min(52, last-unit-start)
  let expiry-start = calc.min(if expiry == 0 { 52 } else { 42 }, before-expiry(unit-start))
  if name-start + name + batch + 2 > expiry-start {
    unit-start = last-unit-start
    expiry-start = before-expiry(unit-start)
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
  }
  let gap = if name-start + name + batch + 3 > expiry-start { 1 } else { 2 }
  let batch-start = calc.max(name-start + name + gap, calc.min(31, expiry-start - batch - gap))

  let line(card, rate, name, batch, expiry, unit, price, count) = row(
    (0, card), end(name-start - 1, rate), (name-start, name), (batch-start, batch),
    (expiry-start, expiry), (unit-start, unit), end(price-end, price), end(width, count),
  )
  let head = (
    line("", heads.rate, heads.name, heads.batch, heads.expiry, heads.unit, heads.price, heads.count),
    line("", "%", "", "", "", "", heads.net, heads.total),
  )
  let rows = products.map(product => {
    let cells = (
      wrap(product.card, card), (product.rate,), wrap(product.name, name), wrap(product.batch, batch),
      wrap(product.expiry, calc.max(8, expiry)), wrap(product.unit, unit), (product.price,), (product.count,),
    )
    let lines = range(calc.max(..cells.map(cell => cell.len()))).map(i => line(..cells.map(cell => cell.at(i, default: ""))))
    // Everything else about a product stands under its name and may use the rest of the line.
    let room = width - name-start
    let details = (..product.details, ..pack(product.codes, room)).map(text => wrap(text, room)).flatten()
    lines += details.map(text => row((name-start, text)))
    if product.total == "" { return lines }
    // The amount stands right below the count, beside another text when both have room there.
    let below = lines.at(1, default: "")
    let shared = lines.len() > 1 and length-of(below) + 2 + length-of(product.total) <= width
    let second = row((0, if shared { below } else { "" }), end(width, product.total))
    (lines.first(), second, ..lines.slice(if shared { 2 } else { 1 }))
  })
  (head: head, rows: rows)
}

// ---------- Reading the data ----------

// Line breaks, tabs, hard spaces and invisible characters would move the columns.
#let clean(text) = text.replace(regex("\\s+"), " ").replace(regex("\\p{C}"), "").trim()

// A missing or empty value is an empty text.
#let field(record, name) = {
  let value = record.at(name, default: none)
  if type(value) == str { clean(value) } else if type(value) in (int, float) { str(value).replace("\u{2212}", "-") } else { "" }
}

// A note keeps the lines it was written in.
#let lines-of(record, name) = {
  let value = record.at(name, default: none)
  if type(value) == str { value.split("\n").map(clean).filter(line => line != "") } else { () }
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

#let is-number(text) = text.match(regex("^-?\\d+(\\.\\d+)?$")) != none

// Every amount arrives written out in the decimals of its currency. Without a currency it is no amount.
#let money(record, name) = {
  let amount = field(part(record, name), "amount")
  if field(part(record, name), "currency") == "" or not is-number(amount) { "" } else { amount }
}

// `field` leaves a yes or no empty, so it is read here.
#let is-true(record, name) = {
  let value = record.at(name, default: none)
  value == true or (type(value) == str and lower(clean(value)) == "true")
}

#let is-zero(amount) = amount.match(regex("[1-9]")) == none
#let is-positive(amount) = not is-zero(amount) and not amount.starts-with("-")

// The discounts take from the price and the charges add to it. One without an amount is left out.
#let price-changes(t, record, name) = {
  let changes = list(record, name).map(change => {
    let (charge, amount, reason) = (is-true(change, "Charge"), money(change, "Amount"), field(change, "Reason"))
    let label = if charge { t("charge", "Príplatok") } else { t("discount", "Zľava") }
    let sign = if charge { amount } else if amount.starts-with("-") { amount.slice(1) } else { "-" + amount }
    (label: if reason == "" { label } else { label + ", " + reason }, amount: sign)
  })
  changes.filter(change => not is-zero(change.amount))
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
  (t("vat-category", "Kategória DPH"), if field(item, "VAT category") == usual-category { "" } else { field(item, "VAT category") }),
)

// The currency of the invoice. Without it the amounts name theirs.
#let currency-of(invoice) = {
  let amounts = ("Payable amount", "Tax exclusive total", "Tax total").map(name => field(part(invoice, name), "currency"))
  upper((field(invoice, "Currency code"), ..amounts).filter(code => code != "").first(default: ""))
}

// The law wants the tax in euros, whatever the invoice is in. An amount in another currency does not count.
#let tax-in-euros(invoice) = {
  if upper(field(part(invoice, "VAT in EUR"), "currency")) == "EUR" { money(invoice, "VAT in EUR") } else { "" }
}

#let is-credit(invoice) = field(invoice, "Root") == "CreditNote" or field(invoice, "Type code") in credit-notes

// A seller who does not pay VAT has only rows of the category O and no IČ DPH. An empty draft does not say it yet.
#let outside-vat(invoice, rates) = {
  rates.len() > 0 and rates.all(tax => field(tax, "VAT category") == "O") and field(invoice, "Seller vat id") == ""
}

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

// 01-12-17 / 31-12-17, or only the day that is there.
#let period(record) = {
  let days = ("Period start", "Period end").map(name => short-date(field(record, name)))
  days.filter(text => text != "").join(" / ", default: "")
}

// SK3112000000198742637541 -> SK31 1200 0000 1987 4263 7541
#let account-number(raw) = {
  let iban = upper(raw.replace(" ", ""))
  if iban.match(regex("^[A-Z]{2}\\d{2}[A-Z0-9]{8,}$")) == none { return raw }
  iban.replace(regex(".{4}"), part => part.text + " ").trim()
}

// Every account once, with everything its own row says about the payment.
#let account-lines(t, accounts) = accounts.map(account => {
  let parts = labelled(
    (t("account-holder", "majiteľ účtu"), field(account, "Account name")),
    (t("account", "č. účtu-IBAN"), account-number(field(account, "IBAN"))),
    (t("bic", "BIC"), field(account, "Payment provider ID")),
    (t("reference", "VS"), field(account, "Payment ID")),
    (t("mandate", "mandát"), field(account, "Mandate reference")),
    (t("debited-account", "inkaso z účtu"), account-number(field(account, "Debited account"))),
    (t("payment-card", "karta"), clean(field(account, "Card network ID") + " " + field(account, "Card last 4 to 6 digits"))),
    (t("card-holder", "držiteľ karty"), field(account, "Card holder")),
  )
  let line = parts.join(", ", default: "")
  // A long name keeps its own line, so that no account number breaks in two.
  if length-of(line) <= width { (line,) } else { (parts.first(), ..pack(parts.slice(1), width)) }
}).dedup().flatten()

// The attachments by the names of their files. One without a file has only its number.
// The description and the address of an attachment stand behind its name.
#let attachment-names(data) = {
  let files = list(data, "einvoice_attachments").filter(file => field(file, "Document type code") not in other-references)
  let names = files.map(file => {
    let name = ("File name", "Document ID").map(name => field(file, name)).filter(text => text != "").first(default: "")
    let about = ("Description", "URI").map(name => field(file, name)).filter(text => text != "").join(", ", default: "")
    if about == "" { name } else { clean(name + " (" + about + ")") }
  })
  names.filter(text => text != "").join(", ", default: "")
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

// The methods of payment, each once. The text of the invoice is printed exactly as it is, only a code alone gets a word.
// A code without one is printed as it is, also 1 for an undefined method. An account without a method names none.
#let payment-words(t, accounts) = {
  let (transfer, card, debit) = (t("payment-transfer", "prevod"), t("payment-card", "karta"), t("payment-debit", "inkaso"))
  let words = (
    "10": t("payment-cash", "hotovosť"), "30": transfer, "42": transfer, "58": transfer,
    "48": card, "54": card, "55": card, "49": debit, "59": debit, "97": t("payment-offset", "zápočet"),
  )
  accounts.map(account => {
    let (code, text) = (field(account, "Payment means"), field(account, "Payment means text"))
    if text != "" { text } else { upper(words.at(code, default: code)) }
  }).filter(text => text != "").dedup().join(", ", default: "")
}

// The word of the heading. A code without one is printed as it is, a missing code leaves the heading out.
#let heading-word(t, invoice) = {
  let code = field(invoice, "Type code")
  if code in invoices { t("invoice", "Faktúra") } else if code in credit-notes { t("credit-note", "Dobropis") } else if code == correction {
    t("correction", "Opravná faktúra")
  } else if code in debit-notes { t("debit-note", "Ťarchopis") } else if code == prepayment { t("prepayment", "Faktúra k platbe") } else { code }
}

// What a finished invoice has. A gap stays blank on the paper and is named in a warning above the preview.
// To refuse the print instead, call panic with the same text.
#let missing(data) = {
  let t = wording(data)
  let invoice = part(data, "einvoices")
  let (rates, items) = (list(data, "einvoice_vat"), list(data, "einvoice_lines"))
  let (accounts, references) = (list(data, "einvoice_accounts"), list(data, "einvoice_references"))
  let blank(..names) = names.pos().any(name => field(invoice, name) == "")
  let no-day(name) = day(field(invoice, name)) == none
  let no-money(name) = money(invoice, name) == ""
  let category(tax) = field(tax, "VAT category")
  let unexplained(tax) = category(tax) == "E" and field(tax, "Exemption reason") == "" and field(tax, "Exemption reason code") == ""
  let untaxed = outside-vat(invoice, rates)
  // Money goes back with a credit note, so it needs no due date and no account.
  let credit = is-credit(invoice)
  let by-transfer = accounts.len() == 0 or accounts.any(account => field(account, "Payment means") in transfers + undefined-payments)
  let gaps = (
    (t("missing-invoice-number", "číslo faktúry"), blank("Number")),
    (t("missing-seller-name", "názov predávajúceho"), blank("Seller name")),
    (t("missing-buyer-name", "názov kupujúceho"), blank("Buyer name")),
    (t("missing-issued", "dátum vyhotovenia"), no-day("Issue date")),
    (t("missing-due", "dátum splatnosti"), not credit and no-day("Due date")),
    (t("missing-base", "základ DPH spolu"), no-money("Tax exclusive total")),
    (t("missing-tax", "DPH spolu"), not untaxed and no-money("Tax total")),
    (t("missing-payable", "suma na úhradu"), no-money("Payable amount")),
    (t("missing-lines", "položky faktúry"), items.len() == 0),
    (t("missing-recap", "rozpis DPH"), not untaxed and rates.len() == 0),
    (t("missing-seller-address", "adresa predávajúceho"), blank("Seller street", "Seller city")),
    (t("missing-buyer-address", "adresa kupujúceho"), blank("Buyer street", "Buyer city")),
    (t("missing-seller-vat", "IČ DPH predávajúceho"), not untaxed and blank("Seller vat id")),
    (t("missing-buyer-vat", "IČ DPH kupujúceho"), rates.any(tax => category(tax) in ("AE", "K")) and blank("Buyer vat id")),
    (t("missing-delivered", "dátum dodania"), no-day("Delivery date") and no-day("Tax point date")),
    (t("missing-item-name", "názov položky"), items.any(item => field(item, "Item") == "")),
    (t("missing-quantity", "množstvo položky"), items.any(item => field(item, "Quantity") == "")),
    (t("missing-price", "cena položky"), items.any(item => money(item, "Unit price") == "")),
    (t("missing-rate", "sadzba DPH položky"), not untaxed and items.any(item => category(item) != "O" and field(item, "VAT rate") == "")),
    (t("missing-exemption", "dôvod oslobodenia od dane"), rates.any(unexplained)),
    (t("missing-euros", "DPH v EUR"), not untaxed and currency-of(invoice) not in ("", "EUR") and tax-in-euros(invoice) == ""),
    // A credit note and a correction name the invoice they change.
    (t("missing-original", "číslo pôvodnej faktúry"), (credit or field(invoice, "Type code") == correction)
      and references.all(ref => field(ref, "Original invoice number") == "")),
    (t("missing-iban", "IBAN"), not credit and by-transfer and is-positive(money(invoice, "Payable amount"))
      and accounts.all(account => field(account, "IBAN") == "")),
    (t("missing-type-code", "typ dokladu"), field(invoice, "Type code") not in invoices + credit-notes + debit-notes + (correction, prepayment)),
  )
  gaps.filter(((_, gap)) => gap).map(((label, _)) => label)
}

// ---------- The invoice ----------

// The lines of every page, and how far apart they stand.
#let lay-out(data) = {
  let t = wording(data)
  let invoice = part(data, "einvoices")
  let accounts = list(data, "einvoice_accounts")
  let items = list(data, "einvoice_lines")
  let rates = list(data, "einvoice_vat")
  let credit = is-credit(invoice)
  let self-billed = field(invoice, "Type code") in self-billing or field(invoice, "Profile ID") == self-billing-process
  let untaxed = outside-vat(invoice, rates)
  let currency = currency-of(invoice)
  let foreign = currency not in ("", "EUR")
  let property(item, name) = {
    let found = list(item, "einvoice_line_properties").find(property => field(property, "Name") == name)
    if found == none { "" } else { field(found, "Value") }
  }
  let with-expiry = items.any(item => property(item, expiry-property) != "")
  let with-total = items.any(item => money(item, "Line amount") != "")

  // The dates stand below each other, the due date behind them.
  let dated(label, raw) = padded(label, 17) + ":" + short-date(raw)
  let (issued, due) = (field(invoice, "Issue date"), field(invoice, "Due date"))
  let (delivered, tax-point) = (field(invoice, "Delivery date"), field(invoice, "Tax point date"))
  // The tax point alone is enough, for example for the services of a month.
  let supplied = if delivered == "" and tax-point != "" { "" } else { dated(t("delivered", "Dátum dodania"), delivered) }
  let (issued-day, due-day) = (day(issued), day(due))
  let due-label = t("due", "Splatná")
  let due-text = if credit and due == "" { "" } else if issued-day == none or due-day == none { due-label } else {
    let days = int((due-day - issued-day).days())
    let word = if calc.abs(days) == 1 { t("day-one", "deň") } else if calc.abs(days) in (2, 3, 4) { t("day-few", "dni") } else { t("day-many", "dní") }
    days = str(days).replace("\u{2212}", "-")
    // 14 characters are left there. A long number of days comes closer to its word or stands alone.
    let texts = (" ", "").map(space => row((0, due-label), end(14, days + space + word)))
    let fitting = texts.find(text => length-of(text) <= 14)
    if fitting == none { days + " " + word } else { fitting }
  }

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

  let heading = heading-word(t, invoice)
  let number = (upper(heading), t("number", "č.") + ":", field(invoice, "Number")).filter(text => text != "").join(" ")
  let number-start = calc.max(0, calc.min(22, 47 - length-of(number)))
  let payment-ids = accounts.map(account => field(account, "Payment ID")).filter(text => text != "")
  let reference = t("reference", "VS") + " :" + payment-ids.first(default: "")
  // A credit note or a correction names the invoice it belongs to.
  let originals = list(data, "einvoice_references").filter(ref => field(ref, "Original invoice number") != "").map(ref => {
    let date = field(ref, "Original issue date")
    let dated = if date == "" { "" } else { " " + t("dated", "zo dňa") + " " + short-date(date) }
    row(before(width, 22, t("original-invoice", "K faktúre č.") + ": " + field(ref, "Original invoice number") + dated))
  })
  let title(page) = {
    let line = row((number-start, number), (48, reference), end(width, page))
    // A long payment reference stands below the number.
    let lines = if length-of(line) <= width { (line,) } else {
      (row((number-start, number), end(width, page)), row(before(width, number-start, reference)))
    }
    fold(lines + originals)
  }

  let units = unit-words(t)
  let with-label(label, text) = if text == "" { "" } else { label + ": " + text }
  let products = items.map(item => {
    let code = field(item, "Unit")
    // 12.50/100 is a price for a hundred pieces.
    let (price, base) = (money(item, "Unit price"), plain-number(field(item, "Price base quantity")))
    // An item with two batches has two such properties. The second one stands below like any other.
    let properties = list(item, "einvoice_line_properties")
    let placed = (batch-property, expiry-property).map(name => properties.position(property => field(property, "Name") == name))
    let others = properties.enumerate()
      .filter(((i, _)) => i not in placed)
      .map(((_, property)) => (field(property, "Name"), field(property, "Value")).filter(text => text != "").join(": ", default: ""))
    (
      card: field(item, "Seller item ID"),
      rate: plain-number(field(item, "VAT rate")),
      name: field(item, "Item"),
      batch: property(item, batch-property),
      expiry: property(item, expiry-property),
      unit: upper(units.at(code, default: code)),
      price: price + if price == "" or base in ("", "1") { "" } else { "/" + base },
      count: plain-number(field(item, "Quantity")),
      total: money(item, "Line amount"),
      details: (
        field(item, "Description"),
        ..others,
        with-label(t("period", "Obdobie"), period(item)),
        field(item, "Line note"),
        ..price-changes(t, item, "einvoice_line_discounts").map(change => change.label + ": " + change.amount),
      ).filter(text => text != ""),
      codes: item-codes(t, item),
    )
  })
  let table = goods-table(products, (
    rate: t("vat", "DPH"),
    name: t("goods", "Tovar"),
    batch: t("batch", "Šarža"),
    expiry: if with-expiry { t("expiry", "EXP") } else { "" },
    unit: t("unit", "MJ"),
    price: t("unit-price", "JCzaMJ"),
    net: t("unit-price-net", "bezDPH"),
    count: t("count", "Počet"),
    total: if with-total { t("together", "Spolu") } else { "" },
  ))
  let goods-head = (rule, ..table.head, "")

  let street = field(invoice, "Delivery street")
  let city = place("Delivery")
  let delivery = if length-of(street) < 22 and length-of(city) < 23 {
    (row((0, street), (22, city)),)
  } else { wrap(street, 44) + wrap(city, 44) }
  let order = t("order", "Objednávka") + ": " + order-number(invoice)
  let delivery-note = with-label(t("delivery-note", "Dodací list"), field(invoice, "Delivery note"))
  let ordered = row((0, order), (22, delivery-note))
  // Both share a line only when they fit there whole.
  let ordered = if length-of(ordered) <= 44 { (ordered,) } else {
    (order, delivery-note).filter(text => text != "").map(text => wrap(text, 44)).flatten()
  }
  let payment = with-label(t("payment", "spôsob úhrady"), payment-words(t, accounts))
  let (phone, email) = (field(invoice, "Seller telephone"), field(invoice, "Seller email"))
  let contact = (
    if phone == "" and email != "" { "" } else { t("phone", "tel. kontakt") + ": " + phone },
    with-label(t("email", "e-mail"), email),
  ).filter(text => text != "").join(", ")
  let buyer-contact = ("Buyer contact", "Buyer telephone", "Buyer email").map(name => field(invoice, name)).filter(text => text != "").join(", ", default: "")

  let head = fold((
    rule,
    row(
      (0, titled(t("seller", "Predávajúci"), company("Seller", 6), 17, 33)),
      // No other date stands in for the tax point.
      (34, dated(t("tax-point", "Daňová povinnosť"), tax-point)),
      (61, if foreign { t("currency", "Mena") + ": " + currency } else { "" }),
    ),
    row((0, tax-id(seller-tax-id)), (34, dated(t("issued", "Dátum vyhotovenia"), issued)), (61, due-text)),
    row((0, vat-id("Seller")), (34, supplied), (61, if due == "" { "" } else { t("until", "do") + " " + short-date(due) })),
    t("seat", "sídlo") + ": " + seat,
    ..(
      field(invoice, "Seller legal information"),
      ..account-lines(t, accounts),
      with-label(t("creditor", "SEPA ID veriteľa"), field(invoice, "SEPA creditor ID")),
      ..pack(labelled(
        (t("payee", "Príjemca platby"), field(invoice, "Payee name")),
        (t("payee-id", "ID príjemcu"), field(invoice, "Payee identifier")),
        (t("payee-company-id", "IČO príjemcu"), field(invoice, "Payee registration ID")),
      ), width),
    ).filter(text => text != ""),
    contact,
    rule,
    row(
      (0, titled(t("buyer", "Kupujúci"), company("Buyer", 8), 21, 39)),
      (40, "|"), (45, t("postal-buyer", "Poštová adresa kupujúceho") + ":"),
    ),
    ..buyer-ids.map(line => row((0, line), (40, "|"))),
    ..addresses,
    "-" * width,
    t("store-buyer", "Adresa skladu kupujúceho") + ": " + field(invoice, "Delivery name"),
    ..beside(delivery, wrap(buyer-contact, 30)),
    ..beside(ordered, if payment == "" { () } else { wrap(payment, 30) }),
    ..other-numbers(t, invoice),
    ..if period(invoice) == "" { () } else { (t("period", "Obdobie") + ": " + period(invoice),) },
    ..goods-head,
  ))

  // Every product is a group of lines that stays together on one page.
  // Only an absurdly long product is cut, so that a page can hold it.
  let goods = table.rows.map(group => fold(group).chunks(15)).join(default: ())

  let taxes = rates.map(tax => {
    let (rate, category) = (plain-number(field(tax, "VAT rate")), field(tax, "VAT category"))
    let label = if rate == "" { "" } else { rate + "%" }
    // Several rows can have 0 %, only the category tells them apart.
    if category != "S" or rate == "0" { label = clean(label + " " + category) }
    (rate, label, money(tax, "Taxable amount"), money(tax, "Tax amount"))
  })

  let summary-line(label, net, tax) = (end(43, label), end(56, net), end(69, tax))
  let changes = price-changes(t, data, "einvoice_discounts").map(change => {
    let lines = wrap(change.label, 43)
    (..lines.slice(0, -1).map(line => (end(43, line),)), summary-line(lines.last(), change.amount, ""))
  }).sum(default: ())
  let in-euros = tax-in-euros(invoice)
  // The sign belongs to the paper, some records already carry it.
  let prepaid = "-" + money(invoice, "Prepaid amount").trim("-", at: std.start)
  // An amount is never shown in another currency than its own.
  let payable-currency = upper(field(part(invoice, "Payable amount"), "currency"))
  let summary = (
    // The VAT base already counts these in, so they stand above it.
    ..changes,
    ..if untaxed { () } else { (
      (end(56, t("base", "Základ")), end(69, t("vat", "DPH"))),
      // A row without a rate stands last.
      ..taxes.sorted(key: ((rate, ..)) => if is-number(rate) { decimal(rate) } else { decimal(100) })
        .map(((_, label, net, tax)) => summary-line(label, net, tax)),
    ) },
    summary-line(t("together", "Spolu"), money(invoice, "Tax exclusive total"), if untaxed { "" } else { money(invoice, "Tax total") }),
    // The number stands under the VAT of the other rows, its currency behind it.
    ..if foreign and not untaxed { ((end(43, t("vat-in-euros", "DPH v EUR")), end(73, if in-euros == "" { "" } else { in-euros + " EUR" })),) } else { () },
    ..if untaxed { () } else { (summary-line(t("with-vat", "Spolu s DPH"), money(invoice, "Tax inclusive total"), ""),) },
    ..((t("prepaid", "Preddavok"), prepaid), (t("rounding", "Zaokrúhlenie"), money(invoice, "Rounding amount")))
      .filter(((_, amount)) => not is-zero(amount)).map(((label, amount)) => summary-line(label, amount, "")),
    ((34, "_" * 36),),
    ((33, "|"), (70, "|")),
    (
      (33, "|"), (35, if credit { t("credit-note-total", "Dobropis") } else { t("payable", "K úhrade") }),
      end(56, money(invoice, "Payable amount")), (57, if payable-currency == "" { currency } else { payable-currency }), (70, "|"),
    ),
    ((33, "|" + "_" * 36 + "|"),),
  )
  // On self-billing the buyer writes and signs the invoice.
  let writers = if self-billed { ("Buyer contact", "Seller contact") } else { ("Seller contact",) }
  let writer = writers.map(name => field(invoice, name)).filter(text => text != "").first(default: "")
  let author = wrap(t("issued-by", "Vyhotovil") + ": " + writer, 32)
  let left = ("",) * calc.max(0, summary.len() - author.len()) + author
  summary = ((),) * calc.max(0, author.len() - summary.len()) + summary

  // The invoice itself explains a row without VAT, with a code, with words or with both.
  let reasons = rates.map(tax => {
    ("Exemption reason code", "Exemption reason").map(name => field(tax, name)).filter(text => text != "").join(": ", default: "")
  })
  let terms = with-label(t("payment-terms", "Platobné podmienky"), field(invoice, "Payment terms"))
  let attachments = with-label(t("attachments", "Prílohy"), attachment-names(data))
  let notes = (..reasons, terms, ..lines-of(invoice, "Note"), attachments).filter(text => text != "").dedup().map(text => wrap(text, width)).flatten()
  // Very long notes flow over the pages behind the goods.
  if notes.len() > 20 {
    goods += ("", ..notes).chunks(10)
    notes = ()
  }
  let stamp = if self-billed { t("stamp-buyer", "Pečiatka a podpis odberateľa") } else { t("stamp-seller", "Pečiatka a podpis predávajúceho") }
  let foot = fold((
    "",
    ..notes,
    "",
    ..left.zip(summary).map(((left, right)) => row((0, left), ..right)),
    rule,
    row(before(width, 42, stamp + ":")),
    "", "", "", "",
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
      // The total always stands at the bottom of the last page.
      lines + ("",) * calc.max(0, limit - lines.len() - foot.len()) + foot
    }
  })
  (title: number, spacing: spacing, pages: pages)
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
