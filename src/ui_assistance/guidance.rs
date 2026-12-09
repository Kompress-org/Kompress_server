use super::permission::PermissionContext;
use ui_guide::{help, protocol as g, types::*};

pub(super) fn tables(ctx: &PermissionContext) -> g::Tables {
    let tables = if ctx.visible {
        ctx.tables
            .iter()
            .map(|table| g::VisibleTable {
                name: UserText::new(&table.name),
                kind: table.kind,
            })
            .collect()
    } else {
        Vec::new()
    };
    let (tables, truncated) = g::fit_listing(tables);
    g::Tables { tables, truncated }
}

pub(super) fn help(ctx: &PermissionContext, query: &str) -> g::HelpResults {
    g::HelpResults {
        entries: help::search_help(query, |r| ctx.permits(r))
            .into_iter()
            .map(|entry| g::HelpEntry {
                id: entry.id.to_owned(),
                title_key: entry.title_key,
                text: entry.text.to_owned(),
            })
            .collect(),
    }
}

#[cfg(test)]
mod ui_guide_tests {
    use super::*;

    #[test]
    fn long_table_listings_fit_a_message() {
        let names: Vec<String> = (0..2000).map(|i| format!("{i:0>120}")).collect();
        let ctx = PermissionContext::for_tests(&names, true);

        let result = tables(&ctx);
        assert!(result.truncated);
        assert!(serde_json::to_vec(&result).unwrap().len() < g::MAX_MESSAGE_BYTES);

        let few = PermissionContext::for_tests(&["alpha".into(), "beta".into()], true);
        assert!(!tables(&few).truncated);
    }

    #[test]
    fn help_requirements_reference_real_modules() {
        fn check(requirement: &help::Requirement, known: &[&str]) {
            match requirement {
                help::Requirement::Module(id) => {
                    assert!(known.contains(id), "unknown help module requirement: {id}");
                }
                help::Requirement::AllOf(items) | help::Requirement::AnyOf(items) => {
                    for item in items {
                        check(item, known);
                    }
                }
                _ => {}
            }
        }
        let known = crate::capabilities::registry().ids();
        for entry in help::help() {
            check(&entry.requirement, &known);
        }
    }
}
