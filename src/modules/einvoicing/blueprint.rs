//! Formats, channels and invoice sources in profile blueprints and profile
//! copies. A blueprint carries the formats its channels use, so a preset is one
//! import, and an invoice source travels with the table it reads. Header
//! and credential values are secrets and never leave the server; an imported
//! channel lists them empty until someone fills them.

use std::collections::BTreeMap;

use common::proto::kompress::einvoicing as api;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::format::{Format, Severity};
use super::protocol::Protocol;
use super::source::{self, PortableSource};
use super::storage;
use crate::capabilities::TableContract;
use crate::capabilities::contracts::{
    BlueprintAction, BlueprintActionKind, BlueprintApplyResult, BlueprintImportContext,
    BlueprintImportPhase, BlueprintOperation, BlueprintPlanContext,
    BlueprintStep, ProfileBlueprint, ProfileCopyContext, ProfileCopyPhase,
};
use common::blueprint::{BlueprintSettings, TableDeclaration};

const FIELD: &str = "einvoicing";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableNamespace {
    #[serde(default)]
    pub prefix: String,
    pub uri: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableRule {
    pub path: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_values: Vec<String>,
    pub severity: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableFormat {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub root_element: String,
    #[serde(default)]
    pub namespaces: Vec<PortableNamespace>,
    #[serde(default)]
    pub rules: Vec<PortableRule>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub deadline_path: String,
    #[serde(default)]
    pub deadline_days: i32,
}

impl PortableFormat {
    fn from_format(format: &Format) -> Self {
        let proto = format.to_proto();
        Self {
            name: proto.name,
            description: proto.description,
            root_element: proto.root_element,
            namespaces: proto
                .namespaces
                .into_iter()
                .map(|namespace| PortableNamespace {
                    prefix: namespace.prefix,
                    uri: namespace.uri,
                })
                .collect(),
            rules: format
                .rules
                .iter()
                .map(|rule| PortableRule {
                    path: rule.path.clone(),
                    required: rule.required,
                    allowed_values: rule.allowed_values.clone(),
                    severity: rule.severity.as_str().to_string(),
                    message: rule.message.clone(),
                })
                .collect(),
            deadline_path: proto.deadline_path,
            deadline_days: proto.deadline_days,
        }
    }

    fn to_format(&self) -> Result<Format, Status> {
        Format::from_proto(&api::Format {
            name: self.name.clone(),
            description: self.description.clone(),
            root_element: self.root_element.clone(),
            namespaces: self
                .namespaces
                .iter()
                .map(|namespace| api::Namespace {
                    prefix: namespace.prefix.clone(),
                    uri: namespace.uri.clone(),
                })
                .collect(),
            rules: self
                .rules
                .iter()
                .map(|rule| {
                    Ok(api::Rule {
                        path: rule.path.clone(),
                        required: rule.required,
                        allowed_values: rule.allowed_values.clone(),
                        severity: Severity::parse(&rule.severity)?.to_proto() as i32,
                        message: rule.message.clone(),
                    })
                })
                .collect::<Result<_, Status>>()?,
            deadline_path: self.deadline_path.clone(),
            deadline_days: self.deadline_days,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PortableChannel {
    pub name: String,
    pub format: String,
    pub mapping: String,
    #[serde(default)]
    pub endpoint: String,
    /// Header names; their values are set on the server.
    #[serde(default)]
    pub headers: Vec<String>,
    pub protocol: Protocol,
    #[serde(default)]
    pub participant_id: String,
    #[serde(default)]
    pub disabled: bool,
}

impl PortableChannel {
    fn from_channel(channel: &storage::Channel) -> Self {
        Self {
            name: channel.name.clone(),
            format: channel.format.clone(),
            mapping: channel.mapping.clone(),
            endpoint: channel.endpoint.clone(),
            headers: channel.headers.keys().cloned().collect(),
            protocol: channel.protocol,
            participant_id: channel.participant_id.clone(),
            disabled: channel.disabled,
        }
    }

    fn same_as(&self, other: &Self) -> bool {
        self.name.eq_ignore_ascii_case(&other.name)
            && self.format.eq_ignore_ascii_case(&other.format)
            && self.mapping.eq_ignore_ascii_case(&other.mapping)
            && self.endpoint == other.endpoint
            && self.headers == other.headers
            && self.protocol == other.protocol
            && self.participant_id == other.participant_id
            && self.disabled == other.disabled
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Configuration {
    #[serde(default)]
    pub formats: Vec<PortableFormat>,
    #[serde(default)]
    pub channels: Vec<PortableChannel>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub invoice_sources: Vec<PortableSource>,
}

impl Configuration {
    fn is_empty(&self) -> bool {
        self.formats.is_empty() && self.channels.is_empty() && self.invoice_sources.is_empty()
    }
}

fn decode(settings: &BlueprintSettings) -> Result<Configuration, Status> {
    let Some(value) = settings.get(FIELD) else {
        return Ok(Configuration::default());
    };
    let configuration: Configuration = serde_json::from_value(value.clone())
        .map_err(|error| super::invalid_channel(error.to_string()))?;
    for format in &configuration.formats {
        format.to_format()?;
    }
    for source in &configuration.invoice_sources {
        source.to_proto()?;
    }
    Ok(configuration)
}

/// The profile's channels with the formats they use. Invoice sources are
/// captured apart, as they follow their tables.
async fn capture(connection: &mut PgConnection, schema_id: i64) -> Result<Configuration, Status> {
    let channels = storage::list_channels(&mut *connection, schema_id).await?;
    let mut formats: Vec<PortableFormat> = Vec::new();
    for channel in &channels {
        if formats
            .iter()
            .any(|format| format.name.eq_ignore_ascii_case(&channel.format))
        {
            continue;
        }
        let (_, format) = storage::load_format(&mut *connection, &channel.format).await?;
        formats.push(PortableFormat::from_format(&format));
    }
    Ok(Configuration {
        formats,
        channels: channels.iter().map(PortableChannel::from_channel).collect(),
        invoice_sources: Vec::new(),
    })
}

/// Saves a channel with these header and credential values.
async fn save_channel(
    connection: &mut PgConnection,
    schema_id: i64,
    channel: &PortableChannel,
    headers: BTreeMap<String, String>,
    credentials: BTreeMap<String, String>,
) -> Result<(), Status> {
    storage::save_channel(
        connection,
        schema_id,
        &api::Channel {
            profile_name: String::new(),
            name: channel.name.clone(),
            format: channel.format.clone(),
            mapping: channel.mapping.clone(),
            endpoint: channel.endpoint.clone(),
            headers: headers.into_iter().collect(),
            protocol: channel.protocol.to_proto() as i32,
            credentials: credentials.into_iter().collect(),
            participant_id: channel.participant_id.clone(),
            disabled: channel.disabled,
        },
    )
    .await
}

pub(crate) struct EinvoicingBlueprint;

impl ProfileBlueprint for EinvoicingBlueprint {
    type ImportOperation = EinvoicingOperation;

    fn fields(&self) -> &'static [&'static str] {
        &[FIELD]
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode(settings).map(|_| ())
    }

    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        if table.global {
            return Ok(Vec::new());
        }
        let ids = source::dependencies(tx, schema_id, &table.name).await?;
        Ok(ids.into_iter().map(|id| (id, "invoice source".to_owned())).collect())
    }

    fn validate_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableDeclaration],
        _created: &crate::capabilities::CreatedTables,
    ) -> Result<(), Status> {
        source::validate_tables(&decode(settings)?.invoice_sources, tables)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let mut configuration = capture(tx, schema_id).await?;
        configuration.invoice_sources = source::export(tx, schema_id, table_ids).await?;
        if configuration.is_empty() {
            return Ok(BlueprintSettings::new());
        }
        Ok(BlueprintSettings::from([(
            FIELD.into(),
            serde_json::to_value(configuration).map_err(crate::error::internal)?,
        )]))
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<EinvoicingOperation>>, Status> {
        let configuration = decode(settings)?;
        source::validate_tables(&configuration.invoice_sources, context.tables)?;
        let mut steps = Vec::new();
        for format in configuration.formats {
            let resource = format!("einvoicing/format/{}", format.name);
            let existing = match storage::load_format(&mut **tx, &format.name).await {
                Ok((_, existing)) => Some(PortableFormat::from_format(&existing)),
                Err(status) if status.code() == tonic::Code::NotFound => None,
                Err(status) => return Err(status),
            };
            let normalized = PortableFormat::from_format(&format.to_format()?);
            steps.push(match existing {
                Some(existing) if existing == normalized => BlueprintStep::Reuse {
                    resource,
                    detail: "The document format already matches".into(),
                },
                Some(_) => BlueprintStep::Conflict {
                    resource,
                    detail: "A different document format with this name exists".into(),
                },
                None => BlueprintStep::Execute(EinvoicingOperation::Format(format)),
            });
        }
        let current = match context.target_schema_id {
            Some(schema_id) => capture(tx, schema_id).await?.channels,
            None => Vec::new(),
        };
        for channel in configuration.channels {
            let resource = format!("einvoicing/channel/{}", channel.name);
            steps.push(
                match current
                    .iter()
                    .find(|existing| existing.name.eq_ignore_ascii_case(&channel.name))
                {
                    Some(existing) if existing.same_as(&channel) => BlueprintStep::Reuse {
                        resource,
                        detail: "The channel already matches".into(),
                    },
                    Some(_) => BlueprintStep::Conflict {
                        resource,
                        detail: "A different channel with this name exists".into(),
                    },
                    None => BlueprintStep::Execute(EinvoicingOperation::Channel(channel)),
                },
            );
        }
        let current = match context.target_schema_id {
            Some(schema_id) => source::capture(tx, schema_id).await?,
            None => Vec::new(),
        };
        for source in configuration.invoice_sources {
            let resource = format!("einvoicing/invoice-source/{}", source.table);
            steps.push(match current.iter().find(|existing| existing.is_for(&source.table)) {
                Some(existing) if existing.same_as(&source) => BlueprintStep::Reuse {
                    resource,
                    detail: "The invoice source already matches".into(),
                },
                Some(_) => BlueprintStep::Conflict {
                    resource,
                    detail: "A different invoice source for this table exists".into(),
                },
                None => BlueprintStep::Execute(EinvoicingOperation::InvoiceSource(source)),
            });
        }
        Ok(steps)
    }
}

#[derive(Serialize)]
pub(crate) enum EinvoicingOperation {
    Format(PortableFormat),
    Channel(PortableChannel),
    InvoiceSource(PortableSource),
}

impl BlueprintOperation for EinvoicingOperation {
    fn phase(&self) -> BlueprintImportPhase {
        match self {
            Self::Format(_) | Self::InvoiceSource(_) => BlueprintImportPhase::AfterTables,
            // After the XML mappings the channel sends.
            Self::Channel(_) => BlueprintImportPhase::AfterScripts,
        }
    }

    fn action(&self) -> BlueprintAction {
        match self {
            Self::Format(format) => BlueprintAction {
                differences: None,
                action: BlueprintActionKind::Create,
                resource: format!("einvoicing/format/{}", format.name),
                detail: format!(
                    "Create the document format with {} rules",
                    format.rules.len()
                ),
            },
            Self::Channel(channel) => BlueprintAction {
                differences: None,
                action: BlueprintActionKind::Create,
                resource: format!("einvoicing/channel/{}", channel.name),
                detail: {
                    let secrets = channel
                        .headers
                        .iter()
                        .map(String::as_str)
                        .chain(channel.protocol.credentials().iter().copied())
                        .collect::<Vec<_>>();
                    if secrets.is_empty() {
                        format!("Send mapping '{}' as '{}'", channel.mapping, channel.format)
                    } else {
                        format!(
                            "Send mapping '{}' as '{}'; set {} before sending",
                            channel.mapping,
                            channel.format,
                            secrets.join(", ")
                        )
                    }
                },
            },
            Self::InvoiceSource(source) => BlueprintAction {
                differences: None,
                action: BlueprintActionKind::Create,
                resource: format!("einvoicing/invoice-source/{}", source.table),
                detail: format!("Make invoices from the records of table '{}'", source.table),
            },
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        match self {
            Self::Format(format) => storage::save_format(tx, &format.to_format()?).await?,
            Self::Channel(channel) => {
                let headers = channel
                    .headers
                    .iter()
                    .map(|name| (name.clone(), String::new()))
                    .collect();
                save_channel(
                    tx,
                    context.target_schema_id,
                    channel,
                    headers,
                    BTreeMap::new(),
                )
                .await?
            }
            Self::InvoiceSource(source) => {
                source::apply(tx, context.target_schema_id, std::slice::from_ref(source)).await?
            }
        }
        Ok(BlueprintApplyResult::default())
    }
}

/// A copy in the same installation keeps the header values.
pub(super) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::AfterTables {
        let sources = source::capture(tx, context.source_schema_id).await?;
        source::apply(tx, context.target_schema_id, &sources).await?;
    }
    if phase != ProfileCopyPhase::AfterScripts {
        return Ok(());
    }
    for channel in storage::list_channels(tx, context.source_schema_id).await? {
        let mut target = PortableChannel::from_channel(&channel);
        let credentials = if channel.protocol == Protocol::Ipostar {
            target.disabled = true;
            Default::default()
        } else {
            channel.credentials.clone()
        };
        save_channel(
            tx,
            context.target_schema_id,
            &target,
            channel.headers.clone(),
            credentials,
        )
        .await?;
    }
    Ok(())
}

#[test]
#[ignore = "requires KOMPRESS_INVOICE_CASES from the desktop invoice fixture test"]
fn sk_invoice_standalone_tables_to_reviewed_xml() {
    use crate::modules::xml::tests::invoice_fixture::render_rows;
    use super::review::check_content;
    let directory = std::path::PathBuf::from(std::env::var_os("KOMPRESS_INVOICE_CASES").unwrap());
    let fixture: serde_json::Value = serde_json::from_slice(&std::fs::read(directory.join("cases.json")).unwrap()).unwrap();
    let blueprint = &fixture["blueprint"];
    let portable: PortableFormat = serde_json::from_value(blueprint["profile"]["einvoicing"]["formats"][0].clone()).unwrap();
    let format = portable.to_format().unwrap();
    let channel = storage::Channel {
        id: 1, name: "test".into(), format: format.name.clone(), mapping: "Peppol invoice".into(),
        table_id: 1, endpoint: String::new(), headers: Default::default(), protocol: Protocol::SapiSk,
        credentials: Default::default(), participant_id: "0245:2020123456".into(), disabled: true,
    };
    for (index, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
        let xml = render_rows(blueprint, &case["data"]);
        let (checked, _) = check_content(&channel, &format, &xml, jiff::civil::date(2026, 12, 10)).unwrap();
        if case["valid"] == true {
            assert!(checked.can_send(), "case {index}: {:?}", checked.issues);
            assert!(checked.requires_provider);
            std::fs::write(directory.join(format!("case-{index}.xml")), xml).unwrap();
        } else {
            let expected = case["expected"].as_str().expect("negative fixture requires a reason");
            assert!(!checked.can_send(), "invalid case {index} passed");
            assert!(checked.issues.iter().any(|issue| issue.severity == Severity::Error
                && (issue.path == expected || issue.message.contains(expected))),
                "case {index} expected {expected}: {:?}", checked.issues);
        }
    }
}
