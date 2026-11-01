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
    g::Tables {
        tables: if ctx.visible {
            ctx.tables
                .iter()
                .map(|table| g::VisibleTable {
                    name: UserText::new(&table.name),
                    kind: table.kind,
                })
                .collect()
        } else {
            Vec::new()
        },
    }
}
pub(super) fn catalog(ctx: &PermissionContext) -> Catalog {
    let mut catalog = catalog::data::seed();
    for table in &ctx.tables {
        let name = UserText::new(&table.name);
        // Avoid an ambiguous truncated identifier.
        if ctx.table(&name).is_none() {
            continue;
        }
        let reference = DestinationRef {
            id: DestinationId::Table,
            table: Some(name.clone()),
        };
        // Table instances were already filtered with may_see_table_definition.
        let requirement = Requirement::Authenticated;
        for (client, page, origin) in [
            (ClientKind::Tui, PageKind::TableForm, DestinationId::Intro),
            (ClientKind::Gui, PageKind::TableForm, DestinationId::Tables),
        ] {
            // One node supports both clients; the page is payload-free TableForm.
            if client == ClientKind::Tui {
                if let Ok(label_key) = FluentKey::new("nav-tables") {
                    catalog.destinations.push(Destination {
                        destination: reference.clone(),
                        page,
                        label_key,
                        labels: DestinationLabels {
                            en: "Table",
                            sk: "Tabuľka",
                            cs: "Tabulka",
                        },
                        clients: vec![ClientKind::Tui, ClientKind::Gui],
                        requirement: requirement.clone(),
                    });
                }
            }
            if client == ClientKind::Tui {
                let edges: Vec<_> = catalog
                    .destinations
                    .iter()
                    .filter(|d| {
                        d.destination != reference
                            && d.destination.table.is_none()
                            && d.clients.contains(&ClientKind::Tui)
                            && catalog.edges.iter().any(|e| {
                                e.from == d.destination && e.client == ClientKind::Tui
                            })
                    })
                    .map(|d| catalog::data::tui_open_table(&d.destination, &reference))
                    .collect();
                catalog.edges.extend(edges);
                catalog.edges.extend(catalog::data::tui_anywhere_edges(&reference));
                continue;
            }
            // client-gui2/src/pages/TablesPage.tsx:182.
            catalog.edges.push(Edge {
                from: catalog::data::reference(origin),
                to: reference.clone(),
                client,
                step: StepKind::instruction(InstructionId::GuiOpenTable),
                instruction: None,
                then: None,
                requirement: requirement.clone(),
            });
            // Reuse only already-verified outgoing shell navigation from the origin.
            let outgoing: Vec<_> = catalog
                .edges
                .iter()
                .filter(|edge| {
                    edge.from == catalog::data::reference(origin)
                        && edge.client == client
                        && edge.to.id != DestinationId::Table
                })
                .cloned()
                .collect();
            for mut edge in outgoing {
                edge.from = reference.clone();
                catalog.edges.push(edge);
            }
        }
    }
    catalog
}
pub(super) fn find(ctx: &PermissionContext, query: &str, client: ClientKind) -> g::Destinations {
    let catalog = catalog(ctx);
    g::Destinations {
        destinations: catalog
            .search(query, client, |r| ctx.permits(r))
            .into_iter()
            .map(|d| g::DestinationMatch {
                destination: d.destination.clone(),
                label_key: d.label_key.clone(),
                label: d.label(None).to_owned(),
            })
            .collect(),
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
    let mut catalog = catalog(ctx);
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
        BlockReasonKind::PeriodClosedGeneric | BlockReasonKind::Precondition => {
            DestinationId::Accounting
        }
    };
    let catalog = catalog::data::seed();
    reason.remediation = catalog
        .destinations
        .iter()
        .find(|d| d.destination.id == remediation && ctx.permits(&d.requirement))
        .map(|d| d.destination.clone());
    reasons.push(reason);
}
pub(super) fn blocked(
    ctx: &PermissionContext,
    target: &g::BlockTarget,
    table: Option<&UserText>,
) -> g::BlockExplanation {
    let mut reasons = Vec::new();
    let catalog = catalog::data::seed();
    for workflow in catalog.workflows.iter().filter(|workflow| match target {
        g::BlockTarget::Workflow(id) => workflow.id == *id,
        g::BlockTarget::Action(id) => workflow.variants.iter().any(|v| {
            v.steps
                .iter()
                .any(|s| matches!(s, StepKind::Action(action) if action == id))
        }),
    }) {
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
        for id in workflow
            .variants
            .iter()
            .flat_map(|variant| &variant.preconditions)
        {
            reasons.push(g::BlockReason {
                kind: if *id == PreconditionId::PeriodOpen {
                    BlockReasonKind::PeriodClosedGeneric
                } else {
                    BlockReasonKind::Precondition
                },
                precondition: Some(*id),
                module: None,
                required_permission: None,
                remediation: None,
            });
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
    g::BlockExplanation { reasons }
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
