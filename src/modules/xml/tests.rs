use std::collections::HashMap;

use super::infer::infer;
use super::mapping::{ColumnRef, Direction, Mapping, Node, Source, TableRef};
use super::path::{Name, Path};
use super::read::{MisfitKind, extract, parse};
use super::template::Template;
use super::write::{Record, render};

fn table(id: i64, name: &str) -> TableRef {
    TableRef {
        id,
        name: name.into(),
    }
}

fn column(table_id: i64, physical: &str, name: &str) -> ColumnRef {
    ColumnRef {
        id: table_id * 100 + physical.parse::<i64>().unwrap(),
        table_id,
        physical: physical.into(),
        name: name.into(),
        links_to: None,
    }
}

fn link(table_id: i64, physical: &str, name: &str, target: TableRef) -> ColumnRef {
    ColumnRef {
        links_to: Some(target),
        ..column(table_id, physical, name)
    }
}

fn node(path: &str, source: Source) -> Node {
    Node {
        path: Path::parse(path).unwrap(),
        source,
        direction: Direction::Both,
    }
}

fn value(table_id: i64, physical: &str) -> Source {
    Source::Column {
        column: column(table_id, physical, physical),
        default: None,
    }
}

/// An invoice (table 1) with lines (table 2) and a buyer in companies (3).
fn invoice_mapping() -> Mapping {
    let invoices = table(1, "invoices");
    Mapping {
        rules: Vec::new(),
        name: "invoice".into(),
        table: invoices.clone(),
        root: Name::parse("Invoice").unwrap(),
        namespaces: vec![
            ("".into(), "urn:inv".into()),
            ("cbc".into(), "urn:cbc".into()),
            ("cac".into(), "urn:cac".into()),
        ],
        nodes: vec![
            node("cbc:CustomizationID", Source::Constant("urn:spec".into())),
            node("cbc:ID", value(1, "1")),
            node("cbc:Note", value(1, "2")),
            node(
                "cbc:TypeCode",
                Source::Column {
                    column: column(1, "6", "Type"),
                    default: Some("380".into()),
                },
            ),
            node(
                "cac:Buyer/cbc:Name",
                Source::Linked {
                    via: link(1, "3", "Buyer", table(3, "companies")),
                    column: column(3, "1", "Name"),
                    default: None,
                },
            ),
            node("cac:TaxTotal/cbc:TaxAmount", value(1, "4")),
            node(
                "cac:TaxTotal/cbc:TaxAmount/@currencyID",
                Source::Constant("EUR".into()),
            ),
            node("cac:TaxTotal[2]/cbc:TaxAmount", value(1, "5")),
            node(
                "cac:TaxTotal[2]/cbc:TaxAmount/@currencyID",
                Source::Constant("EUR".into()),
            ),
            node(
                "cac:Line",
                Source::Repeat {
                    via: None,
                    table: table(2, "invoice_lines"),
                    link: link(2, "1", "Invoice", invoices),
                },
            ),
            node("cac:Line/cbc:ID", value(2, "2")),
            node("cac:Line/cbc:Quantity", value(2, "3")),
            node(
                "cac:Line/cbc:Quantity/@unitCode",
                Source::Column {
                    column: column(2, "4", "Unit"),
                    default: Some("C62".into()),
                },
            ),
        ],
    }
}

fn values(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

fn invoice_record() -> Record {
    Record {
        values: values(&[
            ("1", "FA-1"),
            ("2", ""),
            ("3", "7"),
            ("4", "20.00"),
            ("5", ""),
        ]),
        currencies: Vec::new(),
        linked: HashMap::from([("3".to_string(), values(&[("1", "Buyer s.r.o.")]))]),
        children: HashMap::from([(
            1,
            vec![
                Record {
                    values: values(&[("2", "Item A"), ("3", "2"), ("4", "")]),
                    ..Default::default()
                },
                Record {
                    values: values(&[("2", "Item <B> & co"), ("3", "1.5"), ("4", "KGM")]),
                    ..Default::default()
                },
            ],
        )]),
    }
}

const INVOICE_XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc" xmlns:cac="urn:cac">
  <cbc:CustomizationID>urn:spec</cbc:CustomizationID>
  <cbc:ID>FA-1</cbc:ID>
  <cbc:TypeCode>380</cbc:TypeCode>
  <cac:Buyer>
    <cbc:Name>Buyer s.r.o.</cbc:Name>
  </cac:Buyer>
  <cac:TaxTotal>
    <cbc:TaxAmount currencyID="EUR">20.00</cbc:TaxAmount>
  </cac:TaxTotal>
  <cac:Line>
    <cbc:ID>Item A</cbc:ID>
    <cbc:Quantity unitCode="C62">2</cbc:Quantity>
  </cac:Line>
  <cac:Line>
    <cbc:ID>Item &lt;B&gt; &amp; co</cbc:ID>
    <cbc:Quantity unitCode="KGM">1.5</cbc:Quantity>
  </cac:Line>
</Invoice>"#;

#[test]
fn paths_round_trip_and_reject_malformed_steps() {
    for path in [
        "cbc:ID",
        "cac:TaxTotal[2]/cbc:TaxAmount/@currencyID",
        "@version",
        "a/b-c/d.e/@xml:lang",
    ] {
        assert_eq!(Path::parse(path).unwrap().to_string(), path);
    }
    for path in ["", "a//b", "@a/b", "a[0]", "a[x]", "1a", "a:b:c"] {
        assert!(Path::parse(path).is_err(), "{path}");
    }
}

#[test]
fn blueprint_directions_default_missing_value_to_both() {
    let direction = |json: &str| {
        serde_json::from_str::<super::blueprint::PortableNode>(json).map(|node| node.direction)
    };
    assert_eq!(direction(r#"{"path": "a"}"#).unwrap(), Direction::Both);
    assert!(direction(r#"{"path": "a", "direction": ""}"#).is_err());
    assert_eq!(
        direction(r#"{"path": "a", "direction": "import"}"#).unwrap(),
        Direction::Import
    );
    assert!(direction(r#"{"path": "a", "direction": "sideways"}"#).is_err());
}

#[test]
fn export_writes_values_constants_and_repeats_and_omits_empty_data() {
    let template = Template::compile(&invoice_mapping()).unwrap();
    let xml = render(&template, &invoice_record()).unwrap();
    assert_eq!(xml, INVOICE_XML);
}

#[test]
fn a_blank_column_leaves_its_attribute_out_and_the_element_whole() {
    let mut mapping = invoice_mapping();
    mapping.nodes.push(node("cbc:TypeCode/@name", value(1, "7")));
    let template = Template::compile(&mapping).unwrap();
    for (name, written) in [
        (None, "<cbc:TypeCode>380</cbc:TypeCode>"),
        (Some(""), "<cbc:TypeCode>380</cbc:TypeCode>"),
        (Some("Dobierka"), r#"<cbc:TypeCode name="Dobierka">380</cbc:TypeCode>"#),
    ] {
        let mut record = invoice_record();
        record.values.extend(name.map(|name| ("7".to_string(), name.to_string())));
        let xml = render(&template, &record).unwrap();
        assert!(xml.contains(written), "{xml}");
    }
}

#[test]
fn export_can_append_child_rows_after_one_header_reference() {
    let mut mapping = invoice_mapping();
    mapping.nodes.push(node("cac:Ref/cbc:ID", value(1, "1")));
    let repeat = Node {
        direction: Direction::Export,
        ..node("cac:Ref[2]", Source::Repeat {
            via: None,
            table: table(2, "invoice_lines"),
            link: link(2, "1", "Invoice", table(1, "invoices")),
        })
    };
    mapping.nodes.push(repeat.clone());
    mapping.nodes.push(node("cac:Ref[2]/cbc:ID", value(2, "2")));
    let template = Template::compile(&mapping).unwrap();
    let mut record = invoice_record();
    let references = record.children[&1].clone();
    record.children.insert(2, references);
    let xml = render(&template, &record).unwrap();
    let document = parse(&xml).unwrap();
    let ids = document.children.iter().filter(|node| node.name.local == "Ref")
        .map(|node| node.children[0].text.as_str()).collect::<Vec<_>>();
    assert_eq!(ids, ["FA-1", "Item A", "Item <B> & co"]);
    let imported = extract(&template, &document).unwrap();
    assert_eq!(imported.record.values["1"], "FA-1");
    assert!(!imported.record.children.contains_key(&2));

    let mut gap = invoice_mapping();
    gap.nodes.push(repeat);
    assert!(Template::compile(&gap).is_err());
    mapping.nodes.push(node("cac:Ref[3]/cbc:ID", value(1, "2")));
    assert!(Template::compile(&mapping).is_err());
}

#[test]
fn constant_child_selects_a_fixed_reference_in_any_position() {
    let mut mapping = invoice_mapping();
    mapping.nodes.extend([
        node("cac:Ref/cbc:ID", value(1, "7")),
        node("cac:Ref/cbc:Type", Source::Constant("50".into())),
        node("cac:Ref[2]", Source::Repeat {
            via: None, table: table(4, "refs"), link: link(4, "1", "Invoice", table(1, "invoices")),
        }),
        node("cac:Ref[2]/cbc:ID", value(4, "2")),
    ]);
    let template = Template::compile(&mapping).unwrap();
    let fixed = "<cac:Ref><cbc:ID>P</cbc:ID><cbc:Type>50</cbc:Type></cac:Ref>";
    let other = "<cac:Ref><cbc:ID>A</cbc:ID></cac:Ref>";
    for refs in [format!("{fixed}{other}"), format!("{other}{fixed}"), other.into()] {
        let xml = format!(r#"<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc" xmlns:cac="urn:cac">{refs}</Invoice>"#);
        let extracted = extract(&template, &parse(&xml).unwrap()).unwrap();
        assert_eq!(extracted.record.values.get("7").map(String::as_str), refs.contains(fixed).then_some("P"));
        assert_eq!(extracted.record.children[&2].len(), 1);
        assert_eq!(extracted.record.children[&2][0].values["2"], "A");
    }
    // A repeat that only exports needs no constant to tell its rows apart.
    mapping.nodes.retain(|node| node.path != Path::parse("cac:Ref/cbc:Type").unwrap());
    assert!(Template::compile(&mapping).is_err());
    mapping.nodes.last_mut().unwrap().direction = Direction::Export;
    Template::compile(&mapping).unwrap();
}

#[test]
fn parent_column_is_carried_once_even_without_child_rows() {
    let mut mapping = invoice_mapping();
    mapping.nodes.push(node("parent::cac:Line/cbc:Date", value(1, "7")));
    let template = Template::compile(&mapping).unwrap();
    let mut record = invoice_record();
    record.values.insert("7".into(), "2027-01-01".into());
    for rows in [2, 0] {
        record.children.get_mut(&1).unwrap().truncate(rows);
        let xml = render(&template, &record).unwrap();
        assert_eq!(xml.matches("<cbc:Date>").count(), 1);
        assert_eq!(xml.matches("<cac:Line>").count(), rows.max(1));
        let imported = extract(&template, &parse(&xml).unwrap()).unwrap();
        assert_eq!(imported.record.values["7"], "2027-01-01");
    }
    record.values.remove("7");
    assert!(!render(&template, &record).unwrap().contains("<cac:Line>"));
}

#[test]
fn import_reads_back_what_export_wrote() {
    let template = Template::compile(&invoice_mapping()).unwrap();
    let extracted = extract(&template, &parse(INVOICE_XML).unwrap()).unwrap();
    // Linked values are export only, so the buyer has no place; constants
    // the document repeats as expected need none.
    assert_eq!(
        extracted
            .misfits
            .listed
            .iter()
            .map(|misfit| (misfit.path.as_str(), misfit.value.as_str(), &misfit.kind))
            .collect::<Vec<_>>(),
        [("cac:Buyer/cbc:Name", "Buyer s.r.o.", &MisfitKind::Unmapped)]
    );
    let record = extracted.record;
    assert_eq!(
        record.values,
        values(&[("1", "FA-1"), ("4", "20.00"), ("6", "380")])
    );
    assert!(record.linked.is_empty());
    let lines = &record.children[&1];
    assert_eq!(lines.len(), 2);
    assert_eq!(
        lines[0].values,
        values(&[("2", "Item A"), ("3", "2"), ("4", "C62")])
    );
    assert_eq!(
        lines[1].values,
        values(&[("2", "Item <B> & co"), ("3", "1.5"), ("4", "KGM")])
    );
}

#[test]
fn import_matches_namespaces_not_prefixes() {
    let template = Template::compile(&invoice_mapping()).unwrap();
    let renamed = r#"<i:Invoice xmlns:i="urn:inv" xmlns:b="urn:cbc"><b:ID>X</b:ID></i:Invoice>"#;
    let record = extract(&template, &parse(renamed).unwrap()).unwrap().record;
    assert_eq!(record.values, values(&[("1", "X")]));
    let wrong = r#"<Invoice xmlns="urn:other"><ID>X</ID></Invoice>"#;
    assert!(extract(&template, &parse(wrong).unwrap()).is_err());
}

#[test]
fn import_notes_every_value_it_has_no_place_for() {
    let template = Template::compile(&invoice_mapping()).unwrap();
    let xml = r#"<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc" xmlns:cac="urn:cac"
    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="urn:inv inv.xsd" version="2">
  <cbc:CustomizationID>urn:other</cbc:CustomizationID>
  <cbc:ID>FA-1</cbc:ID>
  <cbc:Extra>x</cbc:Extra>
  <cbc:Note>   </cbc:Note>
  <cac:TaxTotal><cbc:TaxAmount currencyID="EUR">20.00</cbc:TaxAmount></cac:TaxTotal>
  <cac:TaxTotal><cbc:TaxAmount currencyID="EUR">3.00</cbc:TaxAmount></cac:TaxTotal>
  <cac:TaxTotal><cbc:TaxAmount currencyID="USD">4.00</cbc:TaxAmount></cac:TaxTotal>
  <cac:Line><cbc:ID>A</cbc:ID><cbc:Note lang="sk">n</cbc:Note></cac:Line>
</Invoice>"#;
    let extracted = extract(&template, &parse(xml).unwrap()).unwrap();
    let differs = MisfitKind::Differs {
        expected: "urn:spec".into(),
    };
    assert_eq!(
        extracted
            .misfits
            .listed
            .iter()
            .map(|misfit| (misfit.path.as_str(), misfit.value.as_str(), &misfit.kind))
            .collect::<Vec<_>>(),
        [
            ("@version", "2", &MisfitKind::Unmapped),
            ("cbc:CustomizationID", "urn:other", &differs),
            ("cbc:Extra", "x", &MisfitKind::Unmapped),
            (
                "cac:TaxTotal[3]/cbc:TaxAmount",
                "4.00",
                &MisfitKind::Unmapped
            ),
            (
                "cac:TaxTotal[3]/cbc:TaxAmount/@currencyID",
                "USD",
                &MisfitKind::Unmapped
            ),
            ("cac:Line/cbc:Note", "n", &MisfitKind::Unmapped),
            ("cac:Line/cbc:Note/@lang", "sk", &MisfitKind::Unmapped),
        ]
    );
    assert_eq!(extracted.misfits.total, 7);
    // What fits is still read.
    assert_eq!(
        extracted.record.values,
        values(&[("1", "FA-1"), ("4", "20.00"), ("5", "3.00")])
    );
    assert_eq!(
        extracted.record.children[&1][0].values,
        values(&[("2", "A")])
    );
}

#[test]
fn a_column_read_from_several_places_needs_them_to_agree() {
    let mut mapping = invoice_mapping();
    mapping.nodes.push(node("cbc:Currency", value(1, "7")));
    mapping
        .nodes
        .push(node("cbc:Total/@currencyID", value(1, "7")));
    mapping
        .nodes
        .push(node("cbc:Paid/@currencyID", value(1, "7")));
    let template = Template::compile(&mapping).unwrap();
    let xml = r#"<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc">
  <cbc:ID>FA-1</cbc:ID>
  <cbc:Currency>EUR</cbc:Currency>
  <cbc:Total currencyID="EUR"/>
  <cbc:Paid currencyID="USD"/>
</Invoice>"#;
    let extracted = extract(&template, &parse(xml).unwrap()).unwrap();
    assert_eq!(
        extracted.record.values,
        values(&[("1", "FA-1"), ("7", "EUR")])
    );
    let misfits = &extracted.misfits.listed;
    assert_eq!(misfits.len(), 1);
    assert_eq!(misfits[0].path, "cbc:Paid/@currencyID");
    assert_eq!(misfits[0].value, "USD");
    assert_eq!(
        misfits[0].kind,
        MisfitKind::Differs {
            expected: "EUR".into()
        }
    );
}

#[test]
fn line_breaks_in_attributes_and_text_are_kept_as_written() {
    let document = parse("<a note='one\ntwo&#10;three'>one\r\ntwo</a>").unwrap();
    assert_eq!(document.attributes[0].1, "one\ntwo\nthree");
    assert_eq!(document.text, "one\ntwo");
}

#[test]
fn line_breaks_and_quotes_survive_an_export_and_an_import() {
    let mut mapping = invoice_mapping();
    mapping.nodes.push(node("cbc:TypeCode/@name", value(1, "7")));
    let template = Template::compile(&mapping).unwrap();
    let (number, name) = ("FA\r\n1 ]]>", "one\ntwo\tthree\r\n\"four\" & 'five' <six>");
    let mut record = invoice_record();
    record.values.extend(values(&[("1", number), ("7", name)]));
    let xml = render(&template, &record).unwrap();
    // A reader may turn a plain line break or tab in an attribute into a space, and a plain \r into \n.
    for written in [
        "<cbc:ID>FA&#13;\n1 ]]&gt;</cbc:ID>",
        r#"<cbc:TypeCode name="one&#10;two&#9;three&#13;&#10;&quot;four&quot; &amp; &apos;five&apos; &lt;six&gt;">380</cbc:TypeCode>"#,
    ] {
        assert!(xml.contains(written), "{xml}");
    }
    let record = extract(&template, &parse(&xml).unwrap()).unwrap().record;
    assert_eq!(record.values["1"], number);
    assert_eq!(record.values["7"], name);
}

#[test]
fn an_attribute_or_prefix_given_twice_is_refused() {
    for xml in [
        "<a x='1' x='2'/>",
        "<a x='1' y='2' x='3'>text</a>",
        "<a xmlns:p='urn:1' xmlns:p='urn:2'/>",
        "<a xmlns='urn:1' xmlns='urn:2'/>",
        "<a xmlns:='urn:1'/>",
    ] {
        assert!(parse(xml).is_err(), "{xml}");
    }
    let same_local_name = "<a xmlns:p='urn:1' xmlns:q='urn:2' p:x='1' q:x='2' x='3'/>";
    assert_eq!(parse(same_local_name).unwrap().attributes.len(), 3);
}

#[test]
fn a_namespace_counts_only_while_its_element_is_open() {
    let document = format!("<a>{}</a>", "<p:b xmlns:p='urn:p'/>".repeat(1_000));
    assert_eq!(parse(&document).unwrap().children.len(), 1_000);
}

#[test]
fn an_element_that_floods_the_reader_with_namespaces_is_refused() {
    let document = |count: usize| {
        let namespaces: String = (0..count)
            .map(|index| format!(" xmlns:p{index}='urn:{index}'"))
            .collect();
        format!("<a{namespaces}/>")
    };
    assert!(parse(&document(100)).is_ok());
    assert!(parse(&document(1_000)).is_err());
}

#[test]
fn documents_with_doctype_or_two_roots_are_rejected() {
    for xml in [
        r#"<!DOCTYPE a [<!ENTITY x "y">]><a>&x;</a>"#,
        "<a/><b/>",
        "<a>",
        "",
        "<a xmlns:p='u'><q:b/></a>",
    ] {
        assert!(parse(xml).is_err(), "{xml}");
    }
}

#[test]
fn mappings_that_cannot_work_are_rejected() {
    let mut wrong_table = invoice_mapping();
    wrong_table
        .nodes
        .push(node("cac:Line/cbc:Note", value(1, "2")));
    let mut twice = invoice_mapping();
    twice.nodes.push(node("cbc:ID", value(1, "2")));
    let mut undeclared = invoice_mapping();
    undeclared.nodes.push(node("x:Other", value(1, "2")));
    let mut wrong_link = invoice_mapping();
    wrong_link.nodes.push(node(
        "cac:Other",
        Source::Repeat {
            via: None,
            table: table(2, "invoice_lines"),
            link: column(2, "2", "Item"),
        },
    ));
    let mut indexed_repeat = invoice_mapping();
    indexed_repeat.nodes.push(node(
        "cac:Other[2]",
        Source::Repeat {
            via: None,
            table: table(2, "invoice_lines"),
            link: link(2, "1", "Invoice", table(1, "invoices")),
        },
    ));
    let mut repeat_by_position = invoice_mapping();
    repeat_by_position
        .nodes
        .push(node("cac:Line[2]/cbc:Note", value(1, "7")));
    let mut against_repeat = invoice_mapping();
    set_direction(&mut against_repeat, "cac:Line", Direction::Export);
    against_repeat.nodes.push(Node {
        direction: Direction::Import,
        ..node("cac:Line/cbc:Note", value(2, "5"))
    });
    for mapping in [
        wrong_table,
        twice,
        undeclared,
        wrong_link,
        indexed_repeat,
        repeat_by_position,
        against_repeat,
    ] {
        assert!(Template::compile(&mapping).is_err());
    }
    // Import and export may use different columns for one place.
    let mut split = invoice_mapping();
    split.nodes.push(Node {
        direction: Direction::Import,
        ..node("cac:Buyer/cbc:Name", value(1, "7"))
    });
    Template::compile(&split).unwrap();
}

fn set_direction(mapping: &mut Mapping, path: &str, direction: Direction) {
    for node in &mut mapping.nodes {
        if node.path.to_string() == path {
            node.direction = direction;
        }
    }
}

#[test]
fn repeats_import_rows_only_when_they_import_something() {
    let document = parse(INVOICE_XML).unwrap();
    let mut export_only = invoice_mapping();
    set_direction(&mut export_only, "cac:Line", Direction::Export);
    let mut nothing_inside = invoice_mapping();
    for path in [
        "cac:Line/cbc:ID",
        "cac:Line/cbc:Quantity",
        "cac:Line/cbc:Quantity/@unitCode",
    ] {
        set_direction(&mut nothing_inside, path, Direction::Export);
    }
    for mapping in [export_only, nothing_inside] {
        let template = Template::compile(&mapping).unwrap();
        let extracted = extract(&template, &document).unwrap();
        assert!(extracted.record.children.is_empty());
        // What the lines hold is kept nowhere, so the import says so.
        assert!(
            extracted
                .misfits
                .listed
                .iter()
                .any(|misfit| misfit.path == "cac:Line[2]/cbc:Quantity/@unitCode")
        );
        // Export still writes the lines.
        assert_eq!(render(&template, &invoice_record()).unwrap(), INVOICE_XML);
    }
}

const SAMPLE: &str = r#"<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc" xmlns:cac="urn:cac">
  <cbc:ID>FA-1</cbc:ID>
  <cac:Seller><cac:Party><cbc:Name>S</cbc:Name></cac:Party></cac:Seller>
  <cac:Buyer><cac:Party><cbc:Name>B</cbc:Name><cbc:ID schemeID="0245">123</cbc:ID></cac:Party></cac:Buyer>
  <cac:Line><cbc:ID>1</cbc:ID><cbc:Quantity unitCode="C62">2</cbc:Quantity></cac:Line>
  <cac:Line><cbc:ID>2</cbc:ID><cbc:Note>x</cbc:Note><cbc:Quantity unitCode="C62">1</cbc:Quantity></cac:Line>
  <cac:Payment><cbc:Code>30</cbc:Code></cac:Payment>
</Invoice>"#;

#[test]
fn inference_names_columns_by_their_shortest_unique_path() {
    let inferred = infer(&parse(SAMPLE).unwrap(), "invoices", &[]).unwrap();
    assert_eq!(inferred.root.to_string(), "Invoice");
    assert_eq!(
        inferred.namespaces,
        vec![
            ("".to_string(), "urn:inv".to_string()),
            ("cbc".to_string(), "urn:cbc".to_string()),
            ("cac".to_string(), "urn:cac".to_string()),
        ]
    );
    let tables = inferred
        .tables
        .iter()
        .map(|table| {
            (
                table.name.as_str(),
                table.link_column.as_deref(),
                table.columns.iter().map(String::as_str).collect::<Vec<_>>(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        tables,
        vec![
            (
                "invoices",
                None,
                vec![
                    "Invoice_ID",
                    "Seller_Party_Name",
                    "Buyer_Party_Name",
                    "schemeID",
                    "Party_ID",
                    "Code"
                ]
            ),
            (
                "invoices_line",
                Some("invoices"),
                vec!["Line_ID", "Note", "unitCode", "Quantity"]
            ),
        ]
    );
    let paths = inferred
        .nodes
        .iter()
        .map(|node| node.path.to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        paths,
        [
            "cbc:ID",
            "cac:Seller/cac:Party/cbc:Name",
            "cac:Buyer/cac:Party/cbc:Name",
            "cac:Buyer/cac:Party/cbc:ID/@schemeID",
            "cac:Buyer/cac:Party/cbc:ID",
            "cac:Line",
            "cac:Line/cbc:ID",
            "cac:Line/cbc:Note",
            "cac:Line/cbc:Quantity/@unitCode",
            "cac:Line/cbc:Quantity",
            "cac:Payment/cbc:Code",
        ]
    );
}

#[test]
fn inference_repeats_named_paths_even_with_one_occurrence() {
    let single = r#"<a><line><x>1</x></line><note>n</note><note>m</note></a>"#;
    let forced = [Path::parse("line").unwrap()];
    let inferred = infer(&parse(single).unwrap(), "docs", &forced).unwrap();
    let names = inferred
        .tables
        .iter()
        .map(|table| (table.name.as_str(), table.columns.clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![
            ("docs", vec![]),
            ("docs_line", vec!["x".to_string()]),
            ("docs_note", vec!["note".to_string()]),
        ]
    );
    let missing = [Path::parse("nothing").unwrap()];
    assert!(infer(&parse(single).unwrap(), "docs", &missing).is_err());
}

#[test]
fn inference_moves_a_field_that_repeats_only_in_a_later_occurrence() {
    let later = r#"<a><item><tag>t</tag></item><item><tag>u</tag><tag>v</tag></item></a>"#;
    let inferred = infer(&parse(later).unwrap(), "docs", &[]).unwrap();
    let names = inferred
        .tables
        .iter()
        .map(|table| (table.name.as_str(), table.columns.clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![
            ("docs", vec![]),
            ("docs_item", vec![]),
            ("docs_item_tag", vec!["tag".to_string()]),
        ]
    );
}

#[test]
fn inference_keeps_the_namespace_of_an_attribute_in_the_default_namespace() {
    let qualified = r#"<a xmlns="urn:a" xmlns:p="urn:a"><b p:id="1">x</b></a>"#;
    let inferred = infer(&parse(qualified).unwrap(), "docs", &[]).unwrap();
    assert_eq!(
        inferred.namespaces,
        vec![
            ("".to_string(), "urn:a".to_string()),
            ("p".to_string(), "urn:a".to_string()),
        ]
    );
    let paths = inferred
        .nodes
        .iter()
        .map(|node| node.path.to_string())
        .collect::<Vec<_>>();
    assert_eq!(paths, ["b/@p:id", "b"]);
}

pub(crate) mod database {
    use common::proto::kompress::table_definition::{
        ColumnDefinition, ModuleScope, PostTableDefinitionRequest, SetModuleConfigurationRequest,
        module_scope,
    };
    use common::proto::kompress::tables_data::{GetTableDataRequest, PostTableDataRequest};
    use common::proto::kompress::xml as api;
    use std::collections::HashMap;
    use tokio::sync::mpsc;

    use crate::db::DatabaseContext;
    use crate::modules::xml::{Writer, service};

    pub(crate) const PROFILE: &str = "xml_profile";

    pub(crate) async fn setup(pool: &sqlx::PgPool, modules: &[&str]) -> (DatabaseContext, Writer) {
        crate::db::migrate(pool).await.unwrap();
        let actor = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO users (id, username, phone_country) VALUES ($1, 'xml-test', 'SK')",
        )
        .bind(actor)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
            .bind(PROFILE)
            .execute(pool)
            .await
            .unwrap();
        let db = DatabaseContext::uncached(pool.clone());
        crate::capabilities::runtime::configuration::set_configuration(
            &db,
            SetModuleConfigurationRequest {
                scope: Some(ModuleScope {
                    target: Some(module_scope::Target::ProfileName(PROFILE.into())),
                }),
                enabled_modules: modules.iter().map(|module| module.to_string()).collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        (
            db,
            Writer {
                actor,
                timezone: "UTC".into(),
            },
        )
    }

    pub(crate) async fn create_table(db: &DatabaseContext, name: &str, columns: &[(&str, &str)]) {
        crate::table_definition::post_table_definition(
            db,
            PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: name.into(),
                columns: columns
                    .iter()
                    .map(|(name, field_type)| ColumnDefinition {
                        name: name.to_string(),
                        field_type: field_type.to_string(),
                        currency: if *field_type == "money" {
                            "EUR".into()
                        } else {
                            String::new()
                        },
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    pub(crate) async fn insert(db: &DatabaseContext, table: &str, values: &[(&str, &str)]) -> i64 {
        let table_id = crate::catalog::shared::table_resolution::resolve_visible_table(db, PROFILE, table)
            .await.unwrap().table_definition_id;
        let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(db, table_id, &[])
            .await.unwrap();
        let (indexer, _receiver) = mpsc::channel(64);
        crate::tables_data::post_table_data(
            db,
            PostTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                data: values
                    .iter()
                    .map(|(name, value)| {
                        (
                            name.to_string(),
                            {
                                let column = columns.iter().find(|column| column.display_name == *name).unwrap();
                                crate::catalog::shared::cell::Cell::parse(value, &column.field_type, column.currency.as_deref(), name).unwrap().to_proto()
                            }.into(),
                        )
                    })
                    .collect::<HashMap<_, _>>(),
            },
            &indexer,
        )
        .await
        .unwrap()
        .inserted_id
    }

    async fn export(db: &DatabaseContext, mapping: &str, record: i64) -> String {
        let template = service::template(db, PROFILE, mapping).await.unwrap();
        service::export(db, PROFILE, &template, record)
            .await
            .unwrap()
    }

    async fn import(
        db: &DatabaseContext,
        indexer: &mpsc::Sender<crate::search::IndexCommand>,
        writer: &Writer,
        mapping: &str,
        xml: &str,
    ) -> api::ImportXmlResponse {
        let template = service::template(db, PROFILE, mapping).await.unwrap();
        service::import(db, indexer, writer, PROFILE, &template, xml)
            .await
            .unwrap()
    }

    fn outcome(imported: &api::ImportXmlResponse) -> api::XmlImportOutcome {
        imported.import.as_ref().unwrap().outcome()
    }

    fn mapping() -> api::XmlMapping {
        let field = |path: &str, column: &str| api::XmlMappingNode {
            path: path.into(),
            column: column.into(),
            ..Default::default()
        };
        api::XmlMapping {
            profile_name: PROFILE.into(),
            name: "Simple invoice".into(),
            table_name: "invoices".into(),
            root_element: "Invoice".into(),
            namespaces: vec![
                api::XmlNamespace {
                    prefix: String::new(),
                    uri: "urn:inv".into(),
                },
                api::XmlNamespace {
                    prefix: "cbc".into(),
                    uri: "urn:cbc".into(),
                },
            ],
            nodes: vec![
                field("cbc:ID", "Number"),
                field("cbc:IssueDate", "Issued"),
                api::XmlMappingNode {
                    path: "Buyer".into(),
                    via_column: "Customer".into(),
                    column: "Company name".into(),
                    ..Default::default()
                },
                field("cbc:Total", "Total"),
                api::XmlMappingNode {
                    path: "cbc:Total/@currencyID".into(),
                    value: "EUR".into(),
                    ..Default::default()
                },
                api::XmlMappingNode {
                    path: "Line".into(),
                    repeat_table: "xml_test_invoice_lines".into(),
                    column: "Invoice".into(),
                    ..Default::default()
                },
                field("Line/cbc:Name", "Item"),
                field("Line/cbc:Quantity", "Qty"),
            ],
        }
    }

    const EXPECTED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc">
  <cbc:ID>FA-2026-1</cbc:ID>
  <cbc:IssueDate>2026-10-13</cbc:IssueDate>
  <Buyer>Odberateľ s.r.o.</Buyer>
  <cbc:Total currencyID="EUR">123.40</cbc:Total>
  <Line>
    <cbc:Name>Consulting</cbc:Name>
    <cbc:Quantity>2.5</cbc:Quantity>
  </Line>
  <Line>
    <cbc:Name>Travel</cbc:Name>
    <cbc:Quantity>1</cbc:Quantity>
  </Line>
</Invoice>"#;

    #[sqlx::test(migrations = false)]
    async fn mapping_exports_imports_and_survives_renames(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml"]).await;
        let (indexer, _receiver) = mpsc::channel(64);
        create_table(&db, "companies", &[("Company name", "text")]).await;
        create_table(
            &db,
            "invoices",
            &[
                ("Number", "text"),
                ("Issued", "date"),
                ("Customer", "link(companies)"),
                ("Total", "money"),
            ],
        )
        .await;
        create_table(
            &db,
            "xml_test_invoice_lines",
            &[
                ("Invoice", "link(invoices)"),
                ("Item", "text"),
                ("Qty", "numeric"),
            ],
        )
        .await;
        let company = insert(&db, "companies", &[("Company name", "Odberateľ s.r.o.")]).await;
        let invoice = insert(
            &db,
            "invoices",
            &[
                ("Number", "FA-2026-1"),
                ("Issued", "2026-10-13"),
                ("Customer", &company.to_string()),
                ("Total", "123.4"),
            ],
        )
        .await;
        for (item, qty) in [("Consulting", "2.5"), ("Travel", "1")] {
            insert(
                &db,
                "xml_test_invoice_lines",
                &[
                    ("Invoice", &invoice.to_string()),
                    ("Item", item),
                    ("Qty", qty),
                ],
            )
            .await;
        }

        let saved = service::put_mapping(&db, mapping()).await.unwrap();
        assert_eq!(saved.nodes.len(), mapping().nodes.len());
        assert_eq!(export(&db, "simple invoice", invoice).await, EXPECTED);
        // Money is padded to its currency's decimals when written out, so the
        // app and the document both get `123.40`.
        let stored = crate::tables_data::operations::get_table_data(
            &db,
            GetTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "invoices".into(),
                id: invoice,
            },
        )
        .await
        .unwrap();
        assert_eq!(stored.data["Total"], "123.40");

        // Mappings follow columns by identity.
        rename(&db, "xml_test_invoice_lines", "Item", "Description").await;
        assert_eq!(export(&db, "Simple invoice", invoice).await, EXPECTED);
        let described = service::get_mapping(&db, PROFILE, "Simple invoice")
            .await
            .unwrap();
        assert!(
            described
                .nodes
                .iter()
                .any(|node| node.column == "Description")
        );

        let imported = import(&db, &indexer, &writer, "Simple invoice", EXPECTED).await;
        // The buyer is a linked value, which import leaves out, so the
        // import needs revision; everything else comes back the same.
        assert_eq!(outcome(&imported), api::XmlImportOutcome::Partial);
        let kept = imported.import.unwrap();
        assert!(kept.needs_revision);
        assert_eq!(
            kept.problems
                .iter()
                .map(|problem| problem.path.as_str())
                .collect::<Vec<_>>(),
            ["Buyer"]
        );
        let record = imported.record.unwrap();
        assert_eq!(record.tables.len(), 2);
        assert_eq!(record.tables[1].inserted_ids.len(), 2);
        let copy = export(&db, "Simple invoice", record.record_id).await;
        assert_eq!(
            copy,
            EXPECTED.replace("  <Buyer>Odberateľ s.r.o.</Buyer>\n", "")
        );

        // Documents that cannot be imported are kept all the same.
        let rows_before: i64 = sqlx::query_scalar("SELECT count(*) FROM xml_imports")
            .fetch_one(db.pool())
            .await
            .unwrap();
        for unreadable in [
            "<Invoice xmlns=\"urn:inv\"><cbc:ID>",
            r#"<Invoice xmlns="urn:other"/>"#,
            // Fits the mapping but not the numeric column; nothing of it stays.
            &EXPECTED.replace("2.5", "lots"),
        ] {
            let rejected = import(&db, &indexer, &writer, "Simple invoice", unreadable).await;
            assert_eq!(
                outcome(&rejected),
                api::XmlImportOutcome::Rejected,
                "{unreadable}"
            );
            assert!(rejected.record.is_none());
            let kept = rejected.import.unwrap();
            assert!(!kept.error.is_empty());
            assert!(kept.needs_revision);
            let stored = service::get_import(&db, PROFILE, kept.id, crate::auth::rbac::SUPERADMIN).await.unwrap();
            assert_eq!(stored.xml, unreadable);
        }
        let rows_after: i64 = sqlx::query_scalar("SELECT count(*) FROM xml_imports")
            .fetch_one(db.pool())
            .await
            .unwrap();
        assert_eq!(rows_after - rows_before, 3);
        let with_record: i64 =
            sqlx::query_scalar("SELECT count(*) FROM xml_imports WHERE record_id IS NOT NULL")
                .fetch_one(db.pool())
                .await
                .unwrap();
        assert_eq!(with_record, 1);

        async fn needing_revision(db: &DatabaseContext) -> usize {
            service::list_imports(
                db,
                &api::ListXmlImportsRequest {
                    profile_name: PROFILE.into(),
                    table_name: "invoices".into(),
                    needs_revision: true,
                    ..Default::default()
                },
                crate::auth::rbac::SUPERADMIN,
            )
            .await
            .unwrap()
            .imports
            .len()
        }
        assert_eq!(needing_revision(&db).await, 4);
        let revised = service::revise_import(&db, PROFILE, kept.id, writer.actor, crate::auth::rbac::SUPERADMIN)
            .await
            .unwrap();
        assert!(!revised.needs_revision);
        assert!(!revised.revised_at.is_empty());
        assert_eq!(needing_revision(&db).await, 3);

        let broken = api::XmlMapping {
            nodes: vec![api::XmlMappingNode {
                path: "cbc:ID".into(),
                column: "Missing".into(),
                ..Default::default()
            }],
            ..mapping()
        };
        let error = service::put_mapping(&db, broken).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("Missing"), "{}", error.message());

        assert_eq!(service::list_mappings(&db, PROFILE).await.unwrap().len(), 1);
        service::delete_mapping(&db, PROFILE, "simple INVOICE")
            .await
            .unwrap();
        assert!(
            service::list_mappings(&db, PROFILE)
                .await
                .unwrap()
                .is_empty()
        );
    }

    /// Renames a column's public alias the way clients do.
    pub(crate) async fn rename(db: &DatabaseContext, table: &str, from: &str, to: &str) {
        let table_id: i64 = sqlx::query_scalar(
            "SELECT definition.id FROM active_table_definitions definition
             JOIN schemas profile ON profile.id = definition.schema_id
             WHERE profile.name = $1 AND definition.table_name = $2",
        )
        .bind(PROFILE)
        .bind(table)
        .fetch_one(db.pool())
        .await
        .unwrap();
        let revision: i64 =
            sqlx::query_scalar("SELECT row_revision FROM active_table_definitions WHERE id = $1")
                .bind(table_id)
                .fetch_one(db.pool())
                .await
                .unwrap();
        let columns: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, display_name FROM table_definition_columns
             WHERE table_definition_id = $1 ORDER BY ordinal",
        )
        .bind(table_id)
        .fetch_all(db.pool())
        .await
        .unwrap();
        crate::table_definition::set_column_presentation(
            db,
            common::proto::kompress::table_definition::SetColumnPresentationRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                expected_row_version: revision,
                columns: columns
                    .into_iter()
                    .map(|(column_id, alias)| {
                        common::proto::kompress::table_definition::ColumnPresentation {
                            column_id,
                            alias: if alias == from { to.into() } else { alias },
                        }
                    })
                    .collect(),
            },
        )
        .await
        .unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn a_sample_document_creates_tables_mapping_and_first_record(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml"]).await;
        let (indexer, _receiver) = mpsc::channel(64);
        let sample = r#"<?xml version="1.0" encoding="UTF-8"?>
<Invoice xmlns="urn:inv" xmlns:cbc="urn:cbc" xmlns:cac="urn:cac">
  <cbc:ID>FA-1</cbc:ID>
  <cac:Seller>
    <cbc:Name>Seller</cbc:Name>
  </cac:Seller>
  <cac:Line>
    <cbc:ID>1</cbc:ID>
    <cbc:Quantity unitCode="C62">2</cbc:Quantity>
  </cac:Line>
</Invoice>"#;
        let plan = service::plan_tables(&api::CreateTablesFromXmlRequest {
            profile_name: PROFILE.into(),
            table_name: "received".into(),
            mapping_name: String::new(),
            xml: sample.into(),
            repeat_paths: vec!["cac:Line".into()],
        })
        .unwrap();
        service::create_planned_tables(&db, &plan).await.unwrap();
        let created = service::import_sample(&db, &indexer, &writer, plan)
            .await
            .unwrap();
        let mapping = created.mapping.unwrap();
        assert_eq!(mapping.name, "received");
        let imported = created.imported.unwrap();
        // Tables made from the document take all of it.
        assert_eq!(outcome(&imported), api::XmlImportOutcome::Exact);
        let imported = imported.record.unwrap();
        assert_eq!(
            imported
                .tables
                .iter()
                .map(|table| (table.table_name.as_str(), table.inserted_ids.len()))
                .collect::<Vec<_>>(),
            vec![("received", 1), ("received_line", 1)]
        );
        // What came in goes out the same way.
        assert_eq!(export(&db, "received", imported.record_id).await, sample);
        // A second document of the same shape lands in the same tables.
        let second = sample.replace("FA-1", "FA-2");
        let next = import(&db, &indexer, &writer, "received", &second).await;
        assert_eq!(outcome(&next), api::XmlImportOutcome::Exact);
        assert_eq!(
            export(&db, "received", next.record.unwrap().record_id).await,
            second
        );
    }

    #[sqlx::test(migrations = false)]
    async fn blueprints_carry_mappings_by_public_names(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &["xml"]).await;
        create_table(&db, "companies", &[("Company name", "text")]).await;
        create_table(
            &db,
            "invoices",
            &[
                ("Number", "text"),
                ("Issued", "date"),
                ("Customer", "link(companies)"),
                ("Total", "money"),
            ],
        )
        .await;
        create_table(
            &db,
            "xml_test_invoice_lines",
            &[
                ("Invoice", "link(invoices)"),
                ("Item", "text"),
                ("Qty", "numeric"),
            ],
        )
        .await;
        let saved = service::put_mapping(&db, mapping()).await.unwrap();
        let exported = crate::table_definition::export_profile_blueprint(
            &db,
            common::proto::kompress::table_definition::ExportProfileBlueprintRequest {
                profile_name: PROFILE.into(),
                table_names: vec![],
            },
        )
        .await
        .unwrap();
        let blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
        let portable = &blueprint["profile"]["xml_mappings"][0];
        assert_eq!(portable["name"], "Simple invoice");
        assert_eq!(portable["nodes"][2]["via_column"], "Customer");
        assert_eq!(portable["nodes"][5]["repeat_table"], "xml_test_invoice_lines");

        let plan = crate::table_definition::plan_profile_blueprint_import(
            &db,
            common::proto::kompress::table_definition::PlanProfileBlueprintImportRequest {
                keep_existing_tables: vec![],
                target_profile_name: "xml_copy".into(),
                blueprint_json: exported.blueprint_json.clone(),
            },
        )
        .await
        .unwrap();
        assert!(plan.can_import, "{:?}", plan.actions);
        crate::table_definition::import_profile_blueprint(
            &db,
            common::proto::kompress::table_definition::ImportProfileBlueprintRequest {
                keep_existing_tables: vec![],
                target_profile_name: "xml_copy".into(),
                blueprint_json: exported.blueprint_json,
                expected_plan_sha256: plan.plan_sha256,
            },
            writer.actor,
        )
        .await
        .unwrap();
        let copied = service::get_mapping(&db, "xml_copy", "Simple invoice")
            .await
            .unwrap();
        assert_eq!(
            copied,
            api::XmlMapping {
                profile_name: "xml_copy".into(),
                ..saved
            }
        );
    }

    #[sqlx::test(migrations = false)]
    async fn linked_repeat_survives_blueprint_and_shares_nested_children(pool: sqlx::PgPool) {
        use crate::modules::xml::blueprint;

        let (db, _) = setup(&pool, &["xml"]).await;
        create_table(&db, "batches", &[("Name", "text")]).await;
        create_table(&db, "sets", &[("Name", "text")]).await;
        create_table(&db, "choices", &[("Batch", "link(batches)"), ("Set", "link(sets)")]).await;
        create_table(&db, "parts", &[("Owner", "link(sets)"), ("Name", "text")]).await;
        create_table(&db, "details", &[("Part", "link(parts)"), ("Name", "text")]).await;
        let batch = insert(&db, "batches", &[("Name", "Batch")]).await;
        let other = insert(&db, "sets", &[("Name", "Other")]).await.to_string();
        let set = insert(&db, "sets", &[("Name", "Shared")]).await.to_string();
        for _ in 0..2 {
            insert(&db, "choices", &[("Batch", &batch.to_string()), ("Set", &set)]).await;
        }
        insert(&db, "parts", &[("Owner", &other), ("Name", "Excluded")]).await;
        let part = insert(&db, "parts", &[("Owner", &set), ("Name", "Included")]).await;
        insert(&db, "details", &[("Part", &part.to_string()), ("Name", "Nested")]).await;
        let node = |path: &str, table: &str, column: &str| api::XmlMappingNode {
            path: path.into(), repeat_table: table.into(), column: column.into(), ..Default::default()
        };
        let mut mapping = api::XmlMapping {
            profile_name: PROFILE.into(), name: "Parts list".into(), table_name: "batches".into(),
            root_element: "Batch".into(),
            nodes: vec![
                node("Choice", "choices", "Batch"),
                api::XmlMappingNode { via_column: "Set".into(), ..node("Choice/Part", "parts", "Owner") },
                node("Choice/Part/Name", "", "Name"),
                node("Choice/Part/Detail", "details", "Part"),
                node("Choice/Part/Detail/Name", "", "Name"),
            ],
            ..Default::default()
        };
        mapping.nodes[1].direction = api::XmlDirection::Import.into();
        assert!(service::put_mapping(&db, mapping.clone()).await.is_err());
        mapping.nodes[1].direction = api::XmlDirection::Both.into();
        service::put_mapping(&db, mapping).await.unwrap();
        rename(&db, "choices", "Set", "Selected").await;
        let mut connection = pool.acquire().await.unwrap();
        let schema = service::require_enabled(&mut connection, PROFILE).await.unwrap();
        let portable = blueprint::capture(&mut connection, schema).await.unwrap();
        assert_eq!(portable[0].nodes[1].via_column, "Selected");
        drop(connection);
        service::delete_mapping(&db, PROFILE, "Parts list").await.unwrap();
        blueprint::apply(&mut *pool.acquire().await.unwrap(), schema, PROFILE, &portable).await.unwrap();
        let template = service::template(&db, PROFILE, "Parts list").await.unwrap();
        assert!(template.read_tables().contains("sets"));
        assert!(!template.scopes[2].direction.imports());
        let xml = export(&db, "Parts list", batch).await;
        assert_eq!(xml.matches("<Name>Included</Name>").count(), 2);
        assert_eq!(xml.matches("<Name>Nested</Name>").count(), 2);
        assert!(!xml.contains("Excluded"));
    }

    /// Two years link to one global table, each from its own table of the same name.
    #[sqlx::test(migrations = false)]
    async fn an_import_ignores_links_from_other_profiles(pool: sqlx::PgPool) {
        let (db, writer) = setup(&pool, &[]).await;
        let (indexer, _receiver) = mpsc::channel(64);
        crate::capabilities::runtime::configuration::set_configuration(
            &db,
            SetModuleConfigurationRequest {
                scope: Some(ModuleScope {
                    target: Some(module_scope::Target::ProfileName("global".into())),
                }),
                enabled_modules: vec!["xml".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let create = async |profile: &str, table: &str, global: bool, column: ColumnDefinition| {
            crate::table_definition::post_table_definition(
                &db,
                PostTableDefinitionRequest {
                    profile_name: profile.into(),
                    table_name: table.into(),
                    global,
                    columns: vec![column],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        };
        let column = |name: &str, field_type: &str| ColumnDefinition {
            name: name.into(),
            field_type: field_type.into(),
            ..Default::default()
        };
        create("global", "bills", true, column("Number", "text")).await;
        for year in ["year_2025", "year_2026"] {
            sqlx::query("INSERT INTO schemas (name) VALUES ($1)").bind(year).execute(&pool).await.unwrap();
            create(year, "payments", false, column("Bill", "link(bills)")).await;
        }
        service::put_mapping(
            &db,
            api::XmlMapping {
                profile_name: "global".into(),
                name: "Bill".into(),
                table_name: "bills".into(),
                root_element: "Bill".into(),
                nodes: vec![api::XmlMappingNode {
                    path: "Number".into(),
                    column: "Number".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let template = service::template(&db, "global", "Bill").await.unwrap();
        let xml = "<Bill><Number>42</Number></Bill>";
        let imported = service::import(&db, &indexer, &writer, "global", &template, xml).await.unwrap();
        assert_eq!(outcome(&imported), api::XmlImportOutcome::Exact);
    }

    #[sqlx::test(migrations = false)]
    async fn the_module_must_be_enabled(pool: sqlx::PgPool) {
        let (db, _) = setup(&pool, &[]).await;
        let error = service::list_mappings(&db, PROFILE).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
}
