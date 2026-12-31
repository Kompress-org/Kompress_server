// The layout of every standard document. All wording and formatting arrives in
// the data, so this file only places it on the page.
#let muted = luma(95)
#let line-stroke = 0.5pt + luma(190)

#let pairs(rows) = grid(
  columns: (auto, 1fr),
  column-gutter: 4mm,
  row-gutter: 2mm,
  ..rows.map(row => (text(fill: muted, row.at(0)), row.at(1))).flatten(),
)

#let party(item) = {
  text(size: 8pt, fill: muted, item.label)
  v(1.5mm, weak: true)
  text(size: 11pt, weight: "bold", item.name)
  for line in item.lines { linebreak(); line }
}

#let kompress_render(data) = {
  set page(
    paper: "a4",
    margin: (x: 16mm, top: 16mm, bottom: 18mm),
    footer: context {
      let pages = counter(page).final().first()
      if pages > 1 {
        align(right, text(size: 8pt, fill: muted)[#counter(page).display() / #pages])
      }
    },
  )
  set text(font: "DejaVu Sans", size: 9pt)
  set par(leading: 0.6em)

  grid(
    columns: (1fr, auto),
    align: (left + bottom, right + bottom),
    text(size: 18pt, weight: "bold", data.title), text(size: 14pt, data.number),
  )
  if data.notice != none { v(2mm, weak: true); text(fill: muted, data.notice) }
  v(4mm, weak: true)
  line(length: 100%, stroke: line-stroke)
  v(5mm, weak: true)

  grid(columns: (1fr, 1fr), column-gutter: 8mm, row-gutter: 6mm, ..data.parties.map(party))
  if data.facts.len() > 0 {
    v(6mm, weak: true)
    let half = calc.ceil(data.facts.len() / 2)
    grid(columns: (1fr, 1fr), column-gutter: 8mm, pairs(data.facts.slice(0, half)), pairs(data.facts.slice(half)))
  }

  v(7mm, weak: true)
  table(
    columns: (1fr, ..data.columns.slice(1).map(_ => auto)),
    align: (x, _) => if x == 0 { left } else { right },
    inset: (x: 5pt, y: 5pt),
    stroke: (x: none, y: line-stroke),
    table.header(..data.columns.map(label => text(size: 8pt, weight: "bold", label))),
    ..data.rows.map(row => (
      {
        row.item
        for detail in row.detail { linebreak(); text(size: 7.5pt, fill: muted, detail) }
      },
      ..row.cells,
    )).flatten(),
  )

  if data.vat.len() > 0 or data.totals.len() > 0 {
    v(5mm, weak: true)
    grid(
      columns: (1.25fr, 1fr),
      column-gutter: 8mm,
      if data.vat.len() > 0 {
        table(
          columns: (1fr, auto, auto),
          align: (x, _) => if x == 0 { left } else { right },
          inset: (x: 4pt, y: 4pt),
          stroke: (x: none, y: line-stroke),
          table.header(..data.vat_columns.map(label => text(size: 8pt, weight: "bold", label))),
          ..data.vat.flatten(),
        )
      },
      {
        grid(
          columns: (1fr, auto),
          column-gutter: 4mm,
          row-gutter: 2.2mm,
          align: (left, right),
          ..data.totals.flatten(),
        )
        if data.payable != none {
          v(2.5mm, weak: true)
          line(length: 100%, stroke: 0.8pt)
          v(2.5mm, weak: true)
          block(breakable: false, grid(
            columns: (1fr, auto),
            column-gutter: 4mm,
            text(size: 11pt, weight: "bold", data.payable.at(0)),
            text(size: 11pt, weight: "bold", data.payable.at(1)),
          ))
        }
      },
    )
  }

  for section in data.sections {
    v(6mm, weak: true)
    block(breakable: false, {
      text(weight: "bold", section.label)
      v(2mm, weak: true)
      if section.pairs.len() > 0 { pairs(section.pairs) }
      stack(spacing: 2mm, ..section.texts)
    })
  }

  if data.signatures.len() > 0 {
    v(22mm)
    block(breakable: false, grid(
      columns: (1fr, 1fr),
      column-gutter: 20mm,
      ..data.signatures.map(label => {
        line(length: 100%, stroke: line-stroke)
        v(1.5mm, weak: true)
        text(size: 8pt, fill: muted, label)
      }),
    ))
  }
}
