// The layout of every standard document, on the same grid of 75 characters as
// the invoice form of Sklad a predaj. All wording and all amounts arrive in the
// data, so this file only places them on the page and writes the dates.

// ---------- Paper ----------

// Change these freely. The number of lines on a page follows from them.
#let margin = (top: 10mm, bottom: 10mm, left: 20mm, right: 10mm)
// The letters get smaller by themselves when 75 characters do not fit between the margins.
#let largest-letters = 12pt
// How far apart the lines may stand. The first one is used unless a closer one saves a page.
#let line-spacings = (1.3, 1.25, 1.2, 1.15)

// ---------- Placing text on the 75 character grid ----------

#let width = 75
// One character is 0.6 of the letter size wide, in the spare font 0.60205.
#let letters = calc.min(largest-letters, (210mm - margin.left - margin.right) / (width * 0.6025))
#let page-lines(spacing) = calc.floor((297mm - margin.top - margin.bottom + (spacing - 1) * letters) / (spacing * letters))
#let rule = "_" * width
#let length-of(text) = text.clusters().len()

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

// An empty text takes no line at all.
#let lines-of(text, limit) = if text == "" { () } else { wrap(text, limit) }

// Breaks only the lines that would run over the limit.
#let fold(lines, limit: width) = lines.map(line => if length-of(line) > limit { wrap(line, limit) } else { (line,) }).flatten()

// Joins short facts with commas. A fact that does not fit starts the next line whole.
#let packed(facts, limit) = {
  let lines = ()
  for fact in facts {
    if lines.len() > 0 and length-of(lines.at(-1)) + 2 + length-of(fact) <= limit {
      lines.at(-1) += ", " + fact
    } else {
      lines.push(fact)
    }
  }
  lines
}

// Two columns side by side, for texts that may need more lines.
#let beside(left, right, start: 45) = range(calc.max(left.len(), right.len())).map(i => row(
  (0, left.at(i, default: "")), (start, right.at(i, default: "")),
))

// The same with the line that separates both addresses of the buyer.
#let divided(left, right) = range(calc.max(left.len(), right.len())).map(i => row(
  (0, left.at(i, default: "")), (40, "|"), (45, right.at(i, default: "")),
))

// The goods as a table. Every product has its numbers on its first line, and a
// long text goes on below itself, inside its own column. The columns stand where
// the old form had them. Only when a text does not fit there do they move.
#let goods-table(products, columns) = {
  // A column the document does not have takes no place.
  let heading(key) = if columns.at(key) == none { ("", "") } else { columns.at(key) }
  let widest(key, least, most) = if columns.at(key) == none { 0 } else {
    let cells = heading(key) + products.map(product => product.at(key))
    calc.min(most, calc.max(least, ..cells.map(length-of)))
  }
  let (card, rate, expiry) = (widest("code", 4, 12), widest("rate", 2, 6), widest("expiry", 3, 10))
  let (batch, unit) = (widest("batch", 5, width), widest("unit", 2, 8))
  let (price, count) = (widest("price", 6, width), widest("count", 5, width))
  let texts = heading("name") + products.map(product => product.texts).flatten()
  let name = calc.min(width, calc.max(5, ..texts.map(length-of)))
  let named(product, limit) = product.texts.map(text => wrap(text, limit)).flatten()

  let name-start = card + 1 + if rate == 0 { 0 } else { rate + 1 }
  let price-end = width - count - 2
  let last-unit-start = price-end - unit - if price == 0 { 0 } else { price + 2 }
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
        named(product, name-beside(batch)).len(), wrap(product.batch, batch).len(),
      )).sum(default: 0)
      let shares = range(calc.clamp(longest, 5, half), calc.clamp(batch, 5, half) + 1)
      batch = shares.rev().sorted(key: lines).first()
      name = name-beside(batch)
    }
  }
  let gap = if name-start + name + batch + 3 > expiry-start { 1 } else { 2 }
  let batch-start = calc.max(name-start + name + gap, calc.min(31, expiry-start - batch - gap))

  let line(code, rate, name, batch, expiry, unit, price, count) = row(
    (0, code), end(name-start - 1, rate), (name-start, name), (batch-start, batch),
    (expiry-start, expiry), (unit-start, unit), end(price-end, price), end(width, count),
  )
  let keys = ("code", "rate", "name", "batch", "expiry", "unit", "price", "count")
  let head = range(2).map(i => line(..keys.map(key => heading(key).at(i))))
  let rows = products.map(product => {
    let cells = (
      wrap(product.code, card), (product.rate,), named(product, name), wrap(product.batch, batch),
      wrap(product.expiry, calc.max(8, expiry)), wrap(product.unit, unit), (product.price,), (product.count,),
    )
    range(calc.max(..cells.map(cell => cell.len()))).map(i => line(..cells.map(cell => cell.at(i, default: ""))))
  })
  (head: head, rows: rows)
}

// ---------- Reading the data ----------

// Line breaks, tabs, hard spaces and invisible characters would move the columns.
#let clean(text) = text.replace(regex("\\s+"), " ").replace(regex("\\p{C}"), "").trim()
#let cleaned(value) = {
  if type(value) == str { clean(value) } else if type(value) == array { value.map(cleaned) } else if type(value) == dictionary {
    value.pairs().map(((key, item)) => (key, cleaned(item))).to-dict()
  } else { value }
}

// Reads 2017-12-28. Anything else is none.
#let day(raw) = {
  let found = raw.match(regex("^(\\d{4})-(\\d{2})-(\\d{2})$"))
  if found == none { return none }
  let (year, month, day) = found.captures.map(int)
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

// ---------- The end of a document ----------

// The amounts in a box at the right, with the author at the left.
#let sums(summary, author) = {
  // A long label, such as the reason of a discount, begins above its amount.
  let amounts(rows) = rows.map(((label, net, tax)) => {
    let parts = wrap(label, 42)
    let last = parts.pop()
    parts.map(part => (end(43, part),)) + ((end(43, last), end(56, net), end(69, tax)),)
  }).join(default: ())
  let payable = summary.payable
  let right = (
    // The VAT base below already counts the discounts and charges in.
    ..amounts(summary.changes.map(((label, amount)) => (label, amount, ""))),
    ..if summary.heads == none { () } else { ((end(56, summary.heads.at(0)), end(69, summary.heads.at(1))),) },
    ..amounts(summary.rows),
    ((34, "_" * 36),),
    ((33, "|"), (70, "|")),
    ((33, "|"), (35, payable.label), end(56, payable.amount), (57, payable.currency), (70, "|")),
    ((33, "|" + "_" * 36 + "|"),),
  )
  let left = wrap(author, 32)
  left = ("",) * calc.max(0, right.len() - left.len()) + left
  right = ((),) * calc.max(0, left.len() - right.len()) + right
  left.zip(right).map(((left, right)) => row((0, left), ..right))
}

// What the driver and the customer fill in by hand when they take the goods.
#let handover-lines(handover) = {
  let blank(label, size) = if label == "" { "" } else { label + " " + "_" * calc.max(8, size - length-of(label) - 1) }
  let pairs = handover.blanks.map(((left, right)) => {
    // The hint stands below the line it explains.
    let hints = row(
      before(37, length-of(left.label) + 1, left.hint),
      before(width, 40 + length-of(right.label), right.hint),
    )
    ("", row((0, blank(left.label, 35)), (39, blank(right.label, 36))), ..if hints == "" { () } else { (hints,) })
  }).flatten()
  (..wrap(handover.defects, width), "", rule, ..pairs)
}

// ---------- The document ----------

// The lines of every page, and how far apart they stand.
#let lay-out(data) = {
  let data = cleaned(data)
  let words = data.words
  let period(dates) = words.period + " " + dates.filter(date => date != "").map(short-date).join(" / ")

  let name = (upper(data.title) + " " + words.number + " " + data.number).trim()
  let name-start = calc.max(0, calc.min(22, 47 - length-of(name)))
  // A credit note or a correction names the invoice it belongs to.
  let originals = data.originals.map(original => {
    let dated = if original.date == "" { "" } else { " " + words.dated + " " + short-date(original.date) }
    row(before(width, name-start, original.text + dated))
  })
  let title(page) = {
    let line = row((name-start, name), (48, data.reference), end(width, page))
    // Long words of a language push the payment reference below the number.
    let lines = if length-of(line) <= width { (line,) } else {
      (row((name-start, name), end(width, page)), row(before(width, name-start, data.reference)))
    }
    fold(lines.filter(line => line != "") + originals + lines-of(data.notice, width))
  }

  // The dates stand at the right, the due date and the currency behind them.
  let dates = data.facts.map(fact => (fact.label, short-date(fact.date)))
  let due = if data.due == none { () } else {
    (data.due.text, if data.due.date == "" { "" } else { data.due.until + " " + short-date(data.due.date) })
  }
  let asides = (data.currency, ..due).filter(aside => aside != "")
  asides = ("",) * calc.max(0, dates.len() - asides.len()) + asides
  let label-width = calc.max(0, ..dates.map(((label, _)) => length-of(label)))
  let date-width = calc.max(8, ..dates.map(((_, date)) => length-of(date)))
  let aside-width = calc.max(0, ..asides.map(length-of))
  let facts = range(calc.max(dates.len(), asides.len())).map(i => {
    let (label, date) = dates.at(i, default: ("", ""))
    row((0, label), (label-width + 1, date), (label-width + date-width + 3, asides.at(i, default: "")))
  })
  let facts-width = label-width + 1 + date-width + if aside-width == 0 { 0 } else { aside-width + 2 }
  // Whatever stands in the dates, the seller keeps some room.
  let facts-start = calc.max(26, width - facts-width)
  let seller-width = facts-start - 2
  let seller = fold(
    (row((0, data.seller.label), before(seller-width, 17, data.seller.company)), ..packed(data.seller.numbers, seller-width)),
    limit: seller-width,
  )

  let buyer = fold(
    (row((0, data.buyer.label), before(39, 21, data.buyer.company)), ..packed(data.buyer.numbers, 39), ""),
    limit: 39,
  )
  let address(limit) = {
    let lines = data.buyer.address.map(text => wrap(text, limit)).flatten()
    lines + ("",) * calc.max(0, 3 - lines.len())
  }
  let ordered = {
    let line = row(..data.orders.enumerate().map(((i, text)) => (i * 22, text)))
    if length-of(line) <= 44 { lines-of(line, 44) } else { fold(data.orders, limit: 44) }
  }

  let products = data.items.map(item => item + (
    texts: item.texts + if item.period == none { () } else { (period(item.period),) },
  ))
  let table = goods-table(products, data.columns)
  let goods-head = (rule, ..table.head, "")

  let head = fold((
    rule,
    ..beside(seller, facts, start: facts-start),
    ..data.seller.lines,
    rule,
    ..divided(buyer, wrap(data.buyer.postal, 30)),
    ..divided(address(39), address(30)),
    "-" * width,
    ..lines-of(data.delivery.name, width),
    ..beside(lines-of(data.delivery.address, 44), lines-of(data.contact, 30)),
    ..beside(ordered, lines-of(data.payment, 30)),
    ..if data.period == none { () } else { (period(data.period),) },
    ..goods-head,
  ))

  // Every product is a group of lines that stays together on one page.
  // Only an absurdly long product is cut, so that a page can hold it.
  let goods = table.rows.map(group => fold(group).chunks(15)).join(default: ())
  let notes = data.notes.map(text => wrap(text, width)).flatten()
  // Very long notes flow over the pages behind the goods.
  if notes.len() > 20 {
    goods += ("", ..notes).chunks(10)
    notes = ()
  }

  let foot = fold(("",) + if data.handover != none { handover-lines(data.handover) } else {
    (
      ..notes,
      ..if notes.len() == 0 { () } else { ("",) },
      ..sums(data.summary, data.author),
      ..lines-of(data.summary.remark, 42).map(text => row((33, text))),
      rule,
      row(before(width, 42, data.signature)),
      "", "", "", "",
      ..lines-of(data.copy, width),
    )
  })

  // ---------- Pages ----------

  let count-lines(groups) = groups.map(group => group.len()).sum(default: 0)
  let title-lines = 1 + title(words.page + " 99/99").len()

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
    let page = if sheets.len() > 1 { words.page + " " + str(number) + "/" + str(sheets.len()) } else { "" }
    let lines = (rule, ..title(page), ..if number == 1 { head } else { goods-head }, ..groups.flatten())
    if number < sheets.len() { (..lines, row(end(width, words.continued))) } else {
      // The total always stands at the bottom of the last page.
      lines + ("",) * calc.max(0, limit - lines.len() - foot.len()) + foot
    }
  })
  (spacing: spacing, pages: pages)
}

#let kompress_render(data) = {
  let (spacing, pages) = lay-out(data)

  set document(title: data.title + " " + data.number)
  set page(paper: "a4", margin: margin, fill: white)
  let gap = (spacing - 1) * letters
  set par(leading: gap, spacing: gap)
  set block(spacing: gap)
  show raw: set text(
    font: ("JetBrainsMonoNL NFM", "DejaVu Sans Mono"),
    size: letters, fill: black, top-edge: 0.8em, bottom-edge: -0.2em,
  )
  // Kompress shows this above the PDF, nothing of it is printed. It has to stand behind `set page`.
  if data.warning != none { [#metadata(data.warning) <kompress-warning>] }
  // The block is wider than the lines, so no font can break them.
  pages.map(lines => block(width: 120%, raw(lines.join("\n"), block: true))).join(pagebreak())
}
