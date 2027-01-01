use std::collections::HashMap;

use rust_decimal_macros::dec;
use tonic::Code;

use crate::modules::accounting::posting::{AccountNumber, AccountSide};

use super::evaluate::{Filled, generate};
use super::model::{
    AmountKind, ConstantValue, InputDef, InputKey, InputKind, LineAccount, LineAmount, LineDef,
    TargetColumn, TargetTable, Template,
};
use super::script::AmountScript;

fn column(id: i64, physical: &str, name: &str) -> TargetColumn {
    TargetColumn {
        id,
        physical: physical.into(),
        public_name: name.into(),
        linked_table: None,
        field_type: common::field_type::FieldType::Text,
        currency: None,
    }
}

fn target() -> TargetTable {
    TargetTable {
        id: 1,
        name: "uctovnictvo".into(),
        currency: "EUR".into(),
        document_column: "1".into(),
        date_column: "2".into(),
        account_column: "account_id".into(),
        debit_column: "3".into(),
        credit_column: "4".into(),
        columns: vec![
            column(1, "1", "C.Dokladu"),
            column(2, "2", "Datum"),
            column(3, "3", "MD"),
            column(4, "4", "D"),
            column(5, "account_id", "C.Uctu"),
            column(7, "7", "Obsah"),
            TargetColumn {
                id: 11,
                physical: "11".into(),
                public_name: "Firma".into(),
                linked_table: Some(9),
                field_type: common::field_type::FieldType::Link("firmy".into()),
                currency: None,
            },
        ],
    }
}

fn input(key: &str, kind: InputKind, required: bool) -> InputDef {
    InputDef {
        key: InputKey::parse(key).unwrap(),
        label: key.into(),
        kind,
        required,
        target_column: None,
    }
}

fn line(id: i64, account: &str, side: AccountSide, amount: Option<&str>) -> LineDef {
    LineDef {
        id,
        account: LineAccount::Fixed(AccountNumber::parse(account).unwrap()),
        side,
        amount: match amount {
            Some(script) => LineAmount::Script(AmountScript::parse(script).unwrap()),
            None => LineAmount::Balance,
        },
        when: None,
    }
}

/// Received invoice with VAT: cost and VAT on the debit side, the supplier
/// liability balances it.
fn invoice() -> Template {
    Template {
        id: 1,
        revision: 1,
        name: "Received invoice".into(),
        active: true,
        target: target(),
        inputs: vec![
            input("base", InputKind::Money, true),
            input("rate", InputKind::Decimal, true),
        ],
        lines: vec![
            line(10, "518", AccountSide::Debit, Some("$base")),
            line(
                11,
                "343",
                AccountSide::Debit,
                Some("(money-mul $base $rate)"),
            ),
            line(12, "321", AccountSide::Credit, None),
        ],
        values: Vec::new(),
    }
}

fn fill(template: &Template, inputs: &[(&str, &str)]) -> Result<Filled, tonic::Status> {
    let inputs = inputs
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect::<HashMap<_, _>>();
    Filled::parse(template, "FA001", "2026-10-06", &inputs)
}

#[test]
fn scripts_read_inputs_and_reject_other_data_access() {
    let script = AmountScript::parse(r#"(money-mul $base (decimal "0.2"))"#).unwrap();
    assert_eq!(
        script.inputs().map(InputKey::as_str).collect::<Vec<_>>(),
        ["base"]
    );
    for forbidden in [
        r#"(steel_get_column "invoice" "price")"#,
        r#"(quantity-add "stock" "quantity" 1)"#,
        r#"(steel_related_count_rows "lines" "invoice")"#,
    ] {
        assert_eq!(
            AmountScript::parse(forbidden).unwrap_err().code(),
            Code::InvalidArgument,
            "{forbidden}"
        );
    }
    assert!(AmountScript::parse("(money-mul $Base 2)").is_err());
    assert!(AmountScript::parse("(money-mul $base 0.2)").is_err(), "a float literal is refused");
}

#[tokio::test]
async fn balancing_line_takes_the_difference() {
    let template = invoice();
    template.validate_complete().unwrap();
    let generated = generate(
        &template,
        &fill(&template, &[("base", "100"), ("rate", "0.2")]).unwrap(),
    )
    .await
    .unwrap();
    let rows = generated
        .rows
        .iter()
        .map(|row| {
            (
                row.line.account().to_string(),
                row.line.side(),
                row.line.amount(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        [
            ("518".to_string(), AccountSide::Debit, dec!(100)),
            ("343".to_string(), AccountSide::Debit, dec!(20)),
            ("321".to_string(), AccountSide::Credit, dec!(120)),
        ]
    );
    assert_eq!(
        generated.posting.total_debit(),
        generated.posting.total_credit()
    );
}

#[tokio::test]
async fn amounts_round_half_up_to_the_currency() {
    let template = invoice();
    let generated = generate(
        &template,
        &fill(&template, &[("base", "10.05"), ("rate", "0.2")]).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(generated.rows[1].line.amount(), dec!(2.01));
    assert_eq!(generated.rows[2].line.amount(), dec!(12.06));
}

#[tokio::test]
async fn conditional_and_zero_lines_are_left_out() {
    let mut template = invoice();
    template
        .inputs
        .push(input("advance", InputKind::Money, false));
    let mut advance = line(13, "314", AccountSide::Credit, Some("$advance"));
    advance.when = Some(InputKey::parse("advance").unwrap());
    template.lines.insert(2, advance);
    template.validate_complete().unwrap();

    let without = generate(
        &template,
        &fill(&template, &[("base", "100"), ("rate", "0")]).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        without
            .rows
            .iter()
            .map(|row| row.line_id)
            .collect::<Vec<_>>(),
        [10, 12]
    );

    let with = generate(
        &template,
        &fill(
            &template,
            &[("base", "100"), ("rate", "0.2"), ("advance", "50")],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(
        with.rows
            .iter()
            .map(|row| row.line.amount())
            .collect::<Vec<_>>(),
        [dec!(100), dec!(20), dec!(50), dec!(70)]
    );
}

#[tokio::test]
async fn rows_without_a_balancing_line_must_balance() {
    let mut template = invoice();
    template.inputs.push(input("total", InputKind::Money, true));
    template.lines[2] = line(12, "321", AccountSide::Credit, Some("$total"));
    let balanced = fill(
        &template,
        &[("base", "100"), ("rate", "0.2"), ("total", "120")],
    )
    .unwrap();
    assert!(generate(&template, &balanced).await.is_ok());
    let unbalanced = fill(
        &template,
        &[("base", "100"), ("rate", "0.2"), ("total", "119")],
    )
    .unwrap();
    assert_eq!(
        generate(&template, &unbalanced).await.unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn filled_values_are_parsed_by_input_kind() {
    let template = invoice();
    assert!(fill(&template, &[("base", "100"), ("rate", "0.2")]).is_ok());
    assert!(
        fill(&template, &[("base", "100")]).is_err(),
        "required input missing"
    );
    assert!(
        fill(&template, &[("base", " "), ("rate", "0.2")]).is_err(),
        "blank counts as missing"
    );
    assert!(
        fill(&template, &[("base", "1e3"), ("rate", "0.2")]).is_err(),
        "money must be a plain decimal"
    );
    assert!(
        fill(
            &template,
            &[("base", "100"), ("rate", "0.2"), ("other", "1")]
        )
        .is_err(),
        "unknown input"
    );
    let inputs = HashMap::from([
        ("base".to_string(), "100".to_string()),
        ("rate".to_string(), "0.2".to_string()),
    ]);
    assert!(
        Filled::parse(&template, "", "2026-10-06", &inputs).is_err(),
        "document required"
    );
    assert!(
        Filled::parse(&template, "FA001", "06.10.2026", &inputs).is_err(),
        "ISO date required"
    );
}

#[test]
fn row_values_come_from_inputs_and_constants() {
    let mut template = invoice();
    let firma = target().column(11).unwrap().clone();
    let obsah = target().column(7).unwrap().clone();
    template.inputs.push(InputDef {
        target_column: Some(firma.clone()),
        ..input("supplier", InputKind::Record, false)
    });
    template.values.push(ConstantValue {
        line: Some(11),
        column: obsah.clone(),
        value: "VAT".into(),
    });
    template.validate_complete().unwrap();

    template.values.push(ConstantValue {
        line: None,
        column: firma.clone(),
        value: "1".into(),
    });
    assert!(
        template.validate_structure().is_err(),
        "a column takes one value per row"
    );
    template.values.pop();

    template.values.push(ConstantValue {
        line: None,
        column: target().column(3).unwrap().clone(),
        value: "1".into(),
    });
    assert!(
        template.validate_structure().is_err(),
        "bound columns are filled by the template"
    );
    template.values.pop();

    template.values.push(ConstantValue {
        line: Some(99),
        column: obsah,
        value: "x".into(),
    });
    assert!(
        template.validate_structure().is_err(),
        "value for a line outside the template"
    );
}

#[test]
fn structure_and_completeness_rules() {
    let mut template = invoice();
    template.inputs.push(input("base", InputKind::Money, false));
    assert_eq!(
        template.validate_structure().unwrap_err().code(),
        Code::AlreadyExists
    );

    let mut template = invoice();
    template
        .lines
        .push(line(13, "395", AccountSide::Debit, Some("$missing")));
    assert!(template.validate_structure().is_err());

    let mut template = invoice();
    template.lines[0].account = LineAccount::Input(InputKey::parse("base").unwrap());
    assert!(
        template.validate_structure().is_err(),
        "account input must have the account kind"
    );

    let mut template = invoice();
    template
        .inputs
        .push(input("partner", InputKind::Record, false));
    assert!(
        template.validate_structure().is_err(),
        "record input needs a link column"
    );

    let mut template = invoice();
    template
        .lines
        .retain(|line| line.side == AccountSide::Debit);
    template.validate_structure().unwrap();
    assert!(
        template.validate_complete().is_err(),
        "both sides are required once active"
    );

    let mut template = invoice();
    template
        .lines
        .push(line(13, "395", AccountSide::Debit, None));
    assert!(
        template.validate_complete().is_err(),
        "only one balancing line"
    );

    assert!(InputKey::parse("9lives").is_err());
    assert!(InputKey::parse("vat_rate").is_ok());
}

fn typed_invoice() -> Template {
    let mut template = invoice();
    template.inputs.pop();
    template.lines[0].amount = LineAmount::input(InputKey::parse("base").unwrap()).unwrap();
    template.lines[1].amount =
        LineAmount::rate(InputKey::parse("base").unwrap(), dec!(0.2)).unwrap();
    template
}

#[tokio::test]
async fn simple_amount_kinds_match_their_scripts() {
    let template = typed_invoice();
    template.validate_complete().unwrap();
    let generated = generate(&template, &fill(&template, &[("base", "10.05")]).unwrap())
        .await
        .unwrap();
    let amounts = generated
        .rows
        .iter()
        .map(|row| row.line.amount())
        .collect::<Vec<_>>();
    assert_eq!(amounts, [dec!(10.05), dec!(2.01), dec!(12.06)]);
}

#[test]
fn simple_amount_kinds_need_a_money_input() {
    let mut template = typed_invoice();
    template.inputs.push(input("count", InputKind::Decimal, true));
    template.lines[0].amount = LineAmount::input(InputKey::parse("count").unwrap()).unwrap();
    assert_eq!(
        template.validate_structure().unwrap_err().code(),
        Code::InvalidArgument
    );

    let mut template = typed_invoice();
    template.lines[1].amount =
        LineAmount::rate(InputKey::parse("missing").unwrap(), dec!(0.2)).unwrap();
    assert!(
        template.validate_structure().is_err(),
        "the rate's input must be declared"
    );
}

#[test]
fn amount_kinds_name_their_fields() {
    for stored in AmountKind::STORED {
        assert_eq!(AmountKind::parse(stored).unwrap().as_str(), *stored);
    }
    assert!(AmountKind::parse("Input").is_err());
    assert_eq!(AmountKind::Rate.fields(), ["amount_input", "amount_rate"]);
    assert!(AmountKind::Rest.fields().is_empty());
}

mod review {
    use super::super::evaluate::Generated;
    use super::super::review::{Scope, Target, digest};
    use super::*;
    use uuid::Uuid;

    /// Everything one token is made of.
    struct Seen {
        actor: Uuid,
        schema_id: i64,
        template: Template,
        filled: Filled,
        generated: Generated,
        target: Target,
    }

    async fn seen(template: Template, inputs: &[(&str, &str)]) -> Seen {
        let filled = fill(&template, inputs).unwrap();
        let generated = generate(&template, &filled).await.unwrap();
        let accounts = (1..=generated.rows.len() as i64).collect();
        Seen {
            actor: Uuid::from_u128(1),
            schema_id: 3,
            template,
            filled,
            generated,
            target: Target { table_revision: 5, import_revision: 8, accounts },
        }
    }

    fn template() -> Template {
        let mut template = invoice();
        template.values.push(ConstantValue {
            line: None,
            column: target().column(7).unwrap().clone(),
            value: "Invoice".into(),
        });
        template
    }

    const INPUTS: &[(&str, &str)] = &[("base", "100"), ("rate", "0.2")];

    fn token(seen: &Seen) -> String {
        let scope = Scope { actor: seen.actor, schema_id: seen.schema_id, profile_name: "acme" };
        digest(&scope, &seen.template, &seen.target, &seen.filled, &seen.generated).into()
    }

    #[tokio::test]
    async fn the_same_posting_has_the_same_token_however_its_values_were_typed() {
        let reviewed = token(&seen(template(), INPUTS).await);
        assert_eq!(token(&seen(template(), INPUTS).await), reviewed);
        assert_eq!(token(&seen(template(), &[("rate", "0.2"), ("base", " 100.00 ")]).await), reviewed);
    }

    #[tokio::test]
    async fn every_part_of_a_review_changes_its_token() {
        let reviewed = token(&seen(template(), INPUTS).await);
        let changes: [(&str, fn(&mut Seen)); 22] = [
            ("actor", |seen| seen.actor = Uuid::from_u128(2)),
            ("profile", |seen| seen.schema_id = 4),
            ("template", |seen| seen.template.id = 2),
            ("template revision", |seen| seen.template.revision = 2),
            ("template name", |seen| seen.template.name = "Issued invoice".into()),
            ("input label", |seen| seen.template.inputs[0].label = "Total".into()),
            ("input requirement", |seen| seen.template.inputs[0].required = false),
            ("input kind", |seen| seen.template.inputs[1].kind = InputKind::Money),
            ("input removed", |seen| drop(seen.template.inputs.pop())),
            ("line account", |seen| {
                seen.template.lines[0].account = LineAccount::Fixed(AccountNumber::parse("501").unwrap());
            }),
            ("line side", |seen| seen.template.lines[0].side = AccountSide::Credit),
            ("line script", |seen| {
                seen.template.lines[0].amount = LineAmount::Script(AmountScript::parse("(money-mul $base 1)").unwrap());
            }),
            ("line condition", |seen| seen.template.lines[0].when = Some(InputKey::parse("base").unwrap())),
            ("line removed", |seen| drop(seen.template.lines.pop())),
            ("constant", |seen| seen.template.values[0].value = "Receipt".into()),
            ("constant of one line", |seen| seen.template.values[0].line = Some(10)),
            ("target table", |seen| seen.template.target.id = 2),
            ("target definition", |seen| seen.target.table_revision = 6),
            ("target script or rule", |seen| seen.target.import_revision = 9),
            ("account behind a number", |seen| seen.target.accounts[0] = 70),
            ("document", |seen| seen.filled.document = "FA002".into()),
            ("generated row", |seen| drop(seen.generated.rows.pop())),
        ];
        for (part, change) in changes {
            let mut changed = seen(template(), INPUTS).await;
            change(&mut changed);
            assert_ne!(token(&changed), reviewed, "{part}");
        }
        let other_amount = seen(template(), &[("base", "101"), ("rate", "0.2")]).await;
        assert_ne!(token(&other_amount), reviewed);
    }

    /// The hash of postings the released server saved. The token is newer than
    /// they are and never part of it.
    #[test]
    fn a_posted_operation_is_still_found_by_its_saved_hash() {
        let request = common::proto::kompress::posting_templates::ApplyPostingTemplateRequest {
            profile_name: "acme".into(),
            template_id: 7,
            document: "FA001".into(),
            date: "2026-10-06".into(),
            inputs: HashMap::from([("rate".into(), "0.20".into()), ("base".into(), "100".into())]),
            review_token: String::new(),
        };
        let hash = |request| data_encoding::HEXLOWER.encode(&super::super::apply::request_hash(request));
        assert_eq!(hash(&request), "194b347a084d4701bdc04715a29904e4bb097e8fdf61c930b5d4bb00c668bf44");
        let mut reviewed = request.clone();
        reviewed.review_token = "reviewed".into();
        assert_eq!(hash(&reviewed), hash(&request));
        reviewed.date = "2026-10-07".into();
        assert_ne!(hash(&reviewed), hash(&request));
    }
}
