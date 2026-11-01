use super::permission::PermissionContext;
use ui_guide::{
    catalog::{
        self, Catalog, Destination, DestinationLabels, DestinationRef, Edge, Requirement, Step,
        StepKind,
    },
    protocol as g,
    types::*,
};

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
fn table_reference(name: &UserText) -> DestinationRef {
    DestinationRef {
        id: DestinationId::Table,
        table: Some(name.clone()),
    }
}
/// One node supports both clients; the page is payload-free TableForm.
fn add_table_destination(catalog: &mut Catalog, reference: &DestinationRef) {
    if let Ok(label_key) = FluentKey::new("nav-tables") {
        catalog.destinations.push(Destination {
            destination: reference.clone(),
            page: PageKind::TableForm,
            label_key,
            labels: DestinationLabels {
                en: "Table",
                sk: "Tabuľka",
                cs: "Tabulka",
            },
            clients: vec![ClientKind::Tui, ClientKind::Gui],
            // Table instances were already filtered with may_see_table_definition.
            requirement: Requirement::Authenticated,
        });
    }
}
fn add_table_edges(catalog: &mut Catalog, reference: &DestinationRef) {
    let edges: Vec<_> = catalog
        .destinations
        .iter()
        .filter(|d| {
            d.destination != *reference
                && d.destination.table.is_none()
                && d.clients.contains(&ClientKind::Tui)
                && catalog.edges.iter().any(|e| {
                    e.from == d.destination && e.client == ClientKind::Tui
                })
        })
        .map(|d| catalog::data::tui_open_table(&d.destination, reference))
        .collect();
    catalog.edges.extend(edges);
    catalog.edges.extend(catalog::data::tui_anywhere_edges(reference));
    let origin = catalog::data::reference(DestinationId::Tables);
    // client-gui2/src/pages/TablesPage.tsx:182.
    catalog.edges.push(Edge {
        from: origin.clone(),
        to: reference.clone(),
        client: ClientKind::Gui,
        step: StepKind::instruction(InstructionId::GuiOpenTable),
        instruction: None,
        then: None,
        requirement: Requirement::Authenticated,
    });
    // Reuse only already-verified outgoing shell navigation from the origin.
    let outgoing: Vec<_> = catalog
        .edges
        .iter()
        .filter(|edge| {
            edge.from == origin
                && edge.client == ClientKind::Gui
                && edge.to.id != DestinationId::Table
        })
        .cloned()
        .collect();
    for mut edge in outgoing {
        edge.from = reference.clone();
        catalog.edges.push(edge);
    }
}
/// The names worth a node: an ambiguous truncated identifier is left out.
fn table_names(ctx: &PermissionContext) -> impl Iterator<Item = UserText> + '_ {
    ctx.tables
        .iter()
        .map(|table| UserText::new(&table.name))
        .filter(|name| ctx.table(name).is_some())
}
/// Every table as a destination, after the pages. Searching needs no edges.
fn searchable_catalog(ctx: &PermissionContext) -> Catalog {
    let mut catalog = catalog::data::seed();
    for name in table_names(ctx) {
        add_table_destination(&mut catalog, &table_reference(&name));
    }
    catalog
}
/// Only the tables a route can touch: where it starts, where it ends, and one
/// stepping stone. Steps never name a table in between, so any one will do.
fn routable_catalog(
    ctx: &PermissionContext,
    from_table: Option<&UserText>,
    destination: &DestinationRef,
) -> Catalog {
    let mut catalog = catalog::data::seed();
    let stepping_stone = table_names(ctx).next();
    let mut names: Vec<&UserText> = Vec::new();
    for name in stepping_stone
        .iter()
        .chain(from_table)
        .chain(destination.table.as_ref())
    {
        if ctx.table(name).is_some() && !names.contains(&name) {
            names.push(name);
        }
    }
    for name in names {
        let reference = table_reference(name);
        add_table_destination(&mut catalog, &reference);
        add_table_edges(&mut catalog, &reference);
    }
    catalog
}
pub(super) fn find(ctx: &PermissionContext, query: &str, client: ClientKind) -> g::Destinations {
    let catalog = searchable_catalog(ctx);
    let matches = catalog
        .search(query, client, |r| ctx.permits(r))
        .into_iter()
        .map(|d| g::DestinationMatch {
            destination: d.destination.clone(),
            label_key: d.label_key.clone(),
            label: d.label(None).to_owned(),
        })
        .collect();
    let (destinations, truncated) = g::fit_listing(matches);
    g::Destinations {
        destinations,
        truncated,
    }
}
pub(super) fn route(
    ctx: &PermissionContext,
    page: PageKind,
    from_table: Option<&UserText>,
    destination: &DestinationRef,
    client: ClientKind,
) -> g::Route {
    if destination
        .table
        .as_ref()
        .is_some_and(|name| ctx.table(name).is_none())
    {
        return g::Route {
            reachable: false,
            steps: Vec::new(),
        };
    }
    route_on(
        routable_catalog(ctx, from_table, destination),
        ctx,
        page,
        from_table,
        destination,
        client,
    )
}
fn route_on(
    mut catalog: Catalog,
    ctx: &PermissionContext,
    page: PageKind,
    from_table: Option<&UserText>,
    destination: &DestinationRef,
    client: ClientKind,
) -> g::Route {
    // From one table straight to another, added only here since it is one edge per pair.
    if client == ClientKind::Tui && from_table.is_some() && destination.table.is_some() {
        let from = DestinationRef {
            id: DestinationId::Table,
            table: from_table.cloned(),
        };
        catalog.edges.push(catalog::data::tui_open_table(&from, destination));
    }
    let steps = catalog.route_from_page(page, from_table, destination, client, |r| ctx.permits(r));
    g::Route {
        reachable: steps.is_some(),
        steps: steps
            .unwrap_or_default()
            .into_iter()
            .map(|kind| Step {
                kind,
                keys: Vec::new(),
                open: None,
                typed: Vec::new(),
            })
            .collect(),
    }
}
fn contextual(requirement: &Requirement, table: Option<&UserText>) -> Requirement {
    match requirement {
        Requirement::AnyTable(action) => match table {
            Some(table) => Requirement::Table {
                table: table.clone(),
                action: *action,
            },
            None => requirement.clone(),
        },
        Requirement::AnyOf(items) => {
            Requirement::AnyOf(items.iter().map(|r| contextual(r, table)).collect())
        }
        Requirement::AllOf(items) => {
            Requirement::AllOf(items.iter().map(|r| contextual(r, table)).collect())
        }
        Requirement::StructuralRole
        | Requirement::Superadmin
        | Requirement::Authenticated
        | Requirement::Area(_)
        | Requirement::Journal(_)
        | Requirement::Table { .. }
        | Requirement::Module(_) => requirement.clone(),
    }
}
pub(super) fn how_to(
    ctx: &PermissionContext,
    id: WorkflowId,
    client: ClientKind,
    table: Option<&UserText>,
) -> g::WorkflowHelp {
    catalog::data::seed().how_to(id, client, |r| ctx.permits(&contextual(r, table)))
}
fn missing(ctx: &PermissionContext, requirement: &Requirement, reasons: &mut Vec<g::BlockReason>) {
    if ctx.permits(requirement) {
        return;
    }
    let mut reason = g::BlockReason {
        kind: BlockReasonKind::MissingPermission,
        precondition: None,
        module: None,
        required_permission: None,
        remediation: None,
    };
    let bare = |kind, table, area, action| g::Permission {
        resource: g::PermissionResource { kind, table, area },
        action,
        effect: PermissionEffect::Allow,
    };
    match requirement {
        Requirement::Area(area) => {
            reason.required_permission = Some(bare(
                ResourceKind::StructuralArea,
                None,
                Some(*area),
                PermissionAction::Manage,
            ))
        }
        Requirement::Journal(action) => {
            reason.required_permission = Some(bare(ResourceKind::Journal, None, None, *action))
        }
        Requirement::Table { table, action } => {
            // A table the caller cannot see stays unnamed: it is still a missing
            // permission, only without saying which table it concerns.
            reason.required_permission = Some(match ctx.table(table) {
                Some(_) => bare(ResourceKind::Table, Some(table.clone()), None, *action),
                None => bare(ResourceKind::Profile, None, None, *action),
            });
        }
        Requirement::AnyTable(action) => {
            reason.required_permission = Some(bare(ResourceKind::Profile, None, None, *action))
        }
        // An invisible profile must not answer about its modules.
        Requirement::Module(module) if ctx.visible => {
            reason.kind = BlockReasonKind::ModuleDisabled;
            reason.module = Some(*module);
        }
        Requirement::Module(_) => {
            reason.kind = BlockReasonKind::Precondition;
            reason.precondition = Some(PreconditionId::ProfileSelected);
        }
        Requirement::AnyOf(items) | Requirement::AllOf(items) => {
            for item in items {
                missing(ctx, item, reasons);
            }
            return;
        }
        Requirement::Authenticated => {
            reason.kind = BlockReasonKind::Precondition;
            reason.precondition = Some(PreconditionId::LoggedIn);
        }
        Requirement::StructuralRole | Requirement::Superadmin => {}
    }
    let remediation = match reason.kind {
        BlockReasonKind::ModuleDisabled => DestinationId::ProfileSettings,
        BlockReasonKind::MissingPermission => DestinationId::Permissions,
        BlockReasonKind::Precondition => DestinationId::Accounting,
    };
    let catalog = catalog::data::seed();
    reason.remediation = catalog
        .destinations
        .iter()
        .find(|d| d.destination.id == remediation && ctx.permits(&d.requirement))
        .map(|d| d.destination.clone());
    reasons.push(reason);
}
/// What can be said about a precondition from here. Most depend on state the
/// request does not name, such as which period a posting falls in.
fn precondition_is_met(
    ctx: &PermissionContext,
    id: PreconditionId,
    table: Option<&UserText>,
) -> Option<bool> {
    match id {
        // The request carried a session.
        PreconditionId::LoggedIn => Some(true),
        PreconditionId::ProfileSelected => Some(ctx.visible),
        PreconditionId::TableSelected => Some(table.is_some_and(|name| ctx.table(name).is_some())),
        _ => None,
    }
}
pub(super) fn blocked(
    ctx: &PermissionContext,
    target: &g::BlockTarget,
    client: ClientKind,
    table: Option<&UserText>,
) -> g::BlockExplanation {
    let mut reasons = Vec::new();
    let mut to_check = Vec::new();
    let catalog = catalog::data::seed();
    for workflow in &catalog.workflows {
        let variants: Vec<_> = workflow
            .variants
            .iter()
            .filter(|v| {
                v.client == client
                    && match target {
                        g::BlockTarget::Workflow(id) => workflow.id == *id,
                        g::BlockTarget::Action(id) => v
                            .steps
                            .iter()
                            .any(|s| matches!(s, StepKind::Action(action) if action == id)),
                    }
            })
            .collect();
        if variants.is_empty() {
            continue;
        }
        missing(ctx, &contextual(&workflow.requirement, table), &mut reasons);
        for blocker in &workflow.blockers {
            let mut blocker = blocker.clone();
            if blocker.remediation.as_ref().is_some_and(|reference| {
                !catalog
                    .destinations
                    .iter()
                    .any(|d| d.destination == *reference && ctx.permits(&d.requirement))
            }) {
                blocker.remediation = None;
            }
            reasons.push(blocker);
        }
        for id in variants.iter().flat_map(|v| v.preconditions.iter().copied()) {
            match precondition_is_met(ctx, id, table) {
                Some(true) => {}
                Some(false) => reasons.push(g::BlockReason {
                    kind: BlockReasonKind::Precondition,
                    precondition: Some(id),
                    module: None,
                    required_permission: None,
                    remediation: None,
                }),
                None => {
                    if !to_check.contains(&id) {
                        to_check.push(id);
                    }
                }
            }
        }
    }
    reasons.dedup_by(|a, b| {
        a.kind == b.kind
            && a.precondition == b.precondition
            && a.module == b.module
            && a.required_permission
                .as_ref()
                .map(|p| (&p.resource.kind, &p.resource.table, p.action))
                == b.required_permission
                    .as_ref()
                    .map(|p| (&p.resource.kind, &p.resource.table, p.action))
    });
    g::BlockExplanation { reasons, to_check }
}
pub(super) fn help(ctx: &PermissionContext, query: &str) -> g::HelpResults {
    let catalog = catalog::data::seed();
    g::HelpResults {
        entries: catalog::data::search_help(query, |r| ctx.permits(r))
            .into_iter()
            .map(|entry| {
                let destination = entry.destination.filter(|reference| {
                    catalog
                        .destinations
                        .iter()
                        .any(|d| d.destination == *reference && ctx.permits(&d.requirement))
                });
                g::HelpEntry {
                    id: entry.id,
                    title_key: entry.title_key,
                    text: entry.text.to_owned(),
                    destination,
                }
            })
            .collect(),
    }
}
#[cfg(test)]
mod ui_guide_tests {
    use super::*;

    fn names() -> Vec<String> {
        ["alpha", "beta", "gamma"].map(String::from).to_vec()
    }

    /// The route catalog holds only a few tables, so check it against one holding
    /// them all, for every page, destination and client.
    #[test]
    fn routes_match_a_catalog_of_every_table() {
        let names = names();
        for privileged in [true, false] {
            let ctx = PermissionContext::for_tests(&names, privileged);
            let mut full = searchable_catalog(&ctx);
            for name in table_names(&ctx) {
                add_table_edges(&mut full, &table_reference(&name));
            }
            let mut destinations: Vec<DestinationRef> = catalog::data::seed()
                .destinations
                .iter()
                .map(|d| d.destination.clone())
                .collect();
            destinations.extend(names.iter().map(|n| table_reference(&UserText::new(n))));
            let beta = UserText::new("beta");
            for client in [ClientKind::Tui, ClientKind::Gui] {
                for page in PageKind::ALL.iter().copied() {
                    for from_table in [None, Some(&beta)] {
                        for destination in &destinations {
                            let lean = route(&ctx, page, from_table, destination, client);
                            let whole =
                                route_on(full.clone(), &ctx, page, from_table, destination, client);
                            assert_eq!(
                                serde_json::to_string(&lean).unwrap(),
                                serde_json::to_string(&whole).unwrap(),
                                "{client:?} {page:?} {from_table:?} {destination:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    /// Only what is known to be false may read as a blocker, and only this client's steps count.
    #[test]
    fn blocked_separates_confirmed_from_unverifiable() {
        let names = names();
        let ctx = PermissionContext::for_tests(&names, true);
        let table = UserText::new("alpha");
        let catalog = catalog::data::seed();
        let mut saw_to_check = false;
        for workflow in &catalog.workflows {
            for client in [ClientKind::Tui, ClientKind::Gui] {
                let target = g::BlockTarget::Workflow(workflow.id);
                let answer = blocked(&ctx, &target, client, Some(&table));
                assert!(
                    answer.reasons.iter().all(|reason| reason.precondition.is_none()),
                    "{:?} {client:?}",
                    workflow.id
                );
                let declared: Vec<PreconditionId> = workflow
                    .variants
                    .iter()
                    .filter(|v| v.client == client)
                    .flat_map(|v| v.preconditions.iter().copied())
                    .collect();
                for id in &answer.to_check {
                    assert!(declared.contains(id), "{:?} {client:?} {id:?}", workflow.id);
                }
                assert!(!answer.to_check.contains(&PreconditionId::LoggedIn));
                saw_to_check |= !answer.to_check.is_empty();
                if declared.contains(&PreconditionId::TableSelected) {
                    let answer = blocked(&ctx, &target, client, None);
                    assert!(answer.reasons.iter().any(|reason| {
                        reason.precondition == Some(PreconditionId::TableSelected)
                    }));
                }
            }
        }
        assert!(saw_to_check);
    }

    #[test]
    fn long_listings_fit_a_message_and_keep_the_pages() {
        let names: Vec<String> = (0..2000).map(|i| format!("{i:0>120}")).collect();
        let ctx = PermissionContext::for_tests(&names, true);

        let tables = tables(&ctx);
        assert!(tables.truncated);
        assert!(serde_json::to_vec(&tables).unwrap().len() < g::MAX_MESSAGE_BYTES);

        for client in [ClientKind::Tui, ClientKind::Gui] {
            let found = find(&ctx, "", client);
            assert!(found.truncated);
            assert!(serde_json::to_vec(&found).unwrap().len() < g::MAX_MESSAGE_BYTES);
            let pages = catalog::data::seed()
                .destinations
                .iter()
                .filter(|d| d.clients.contains(&client))
                .count();
            assert!(
                found.destinations[..pages]
                    .iter()
                    .all(|d| d.destination.table.is_none())
            );
            assert!(found.destinations[pages..].iter().all(|d| d.destination.table.is_some()));
        }

        let few = PermissionContext::for_tests(&self::names(), true);
        assert!(!find(&few, "alpha", ClientKind::Tui).truncated);
        assert!(!super::tables(&few).truncated);
    }
}
