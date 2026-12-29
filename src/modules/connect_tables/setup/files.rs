use std::collections::{HashMap, HashSet};

use common::proto::kompress::connect_tables::{self as api, ConnectionImportAction as Action};
use prost::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use tonic::{Code, Status};

use super::{
    blueprint::{omit_defaults, portable},
    catalog::{Catalog, Mode},
    enabled, invalid, problem, storage, validate,
};
use crate::error::internal;

const FORMAT: &str = "kompress-table-connections";
const VERSION: u32 = 1;
const MAX_FILE_BYTES: usize = 3 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct File {
    format: String,
    version: u32,
    table_connections: Vec<Value>,
}

fn file_error() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-connect-file")
}

fn selection_error() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-connect-selection")
}

fn check_size(json: &str) -> Result<(), Status> {
    if json.len() > MAX_FILE_BYTES {
        return Err(crate::i18n::status(Code::ResourceExhausted, "server-connect-file-size"));
    }
    Ok(())
}

pub(in crate::modules::connect_tables) async fn export(
    conn: &mut PgConnection,
    request: &api::ExportConnectionsRequest,
) -> Result<api::ConnectionsFile, Status> {
    let schema = enabled(conn, &request.profile).await?;
    let mut names: HashSet<_> = request.names.iter().map(String::as_str).collect();
    if names.is_empty() || names.len() != request.names.len() {
        return Err(selection_error());
    }
    let mut file = File {
        format: FORMAT.into(),
        version: VERSION,
        table_connections: Vec::new(),
    };
    for def in storage::read(conn, schema, None).await? {
        if names.remove(def.name.as_str()) {
            let mut value = serde_json::to_value(portable(def)?).map_err(internal)?;
            omit_defaults(&mut value);
            file.table_connections.push(value);
        }
    }
    if !names.is_empty() {
        return Err(selection_error());
    }
    let json = serde_json::to_string_pretty(&file).map_err(internal)?;
    check_size(&json)?;
    Ok(api::ConnectionsFile { json })
}

// Protobuf messages accept omitted fields. A misspelt or newer setting must
// not silently disappear when a connection is installed from a file.
fn check_fields(input: &Value, decoded: &Value) -> Result<(), Status> {
    match (input, decoded) {
        (Value::Object(given), Value::Object(known)) => {
            for (key, value) in given {
                let field = known.get(key).ok_or_else(|| problem("server-connect-field", key))?;
                check_fields(value, field)?;
            }
        }
        (Value::Array(given), Value::Array(known)) => {
            for (value, field) in given.iter().zip(known) {
                check_fields(value, field)?;
            }
        }
        _ => {}
    }
    Ok(())
}

async fn resolve(
    conn: &mut PgConnection,
    schema: i64,
    profile: &str,
    value: &Value,
    saved: Option<&api::Connection>,
) -> Result<api::Connection, Status> {
    let def: api::Connection = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    check_fields(value, &serde_json::to_value(&def).map_err(internal)?)?;
    let mut def = portable(def)?;
    def.profile = profile.into();
    let catalog = Catalog::resolve(conn, schema, &mut def, Mode::Existing).await?;
    validate::check(&def, &catalog)?;
    if let Some(saved) = saved {
        def.revision = saved.revision;
        if !saved.follow {
            storage::check_back_links(conn, saved, Some(&def)).await?;
        }
    }
    Ok(def)
}

struct Plan {
    schema: i64,
    report: api::ConnectionsImportPlan,
    writes: Vec<(Action, api::Connection)>,
}

async fn prepare(
    conn: &mut PgConnection,
    request: &api::ConnectionsImportRequest,
) -> Result<Plan, Status> {
    check_size(&request.json)?;
    let schema = enabled(conn, &request.profile).await?;
    let file: File = serde_json::from_str(&request.json).map_err(|_| file_error())?;
    if file.format != FORMAT || file.version != VERSION || file.table_connections.is_empty() {
        return Err(file_error());
    }
    let existing: HashMap<_, _> = storage::read(conn, schema, None)
        .await?
        .into_iter()
        .map(|def| (def.name.to_lowercase(), def))
        .collect();
    let mut names = HashSet::new();
    let mut items = Vec::new();
    let mut writes = Vec::new();
    let mut hash = Sha256::new();
    hash.update(request.encode_length_delimited_to_vec());
    hash.update(schema.to_be_bytes());
    for value in file.table_connections {
        let name = value["name"].as_str().ok_or_else(file_error)?;
        let key = name.to_lowercase();
        if name.is_empty() || name.trim() != name || !names.insert(key.clone()) {
            return Err(problem("server-connect-file-name", name));
        }
        let saved = existing.get(&key);
        let (action, detail) = match resolve(conn, schema, &request.profile, &value, saved).await {
            Ok(def) => {
                // Include resolved identities and the revision being replaced.
                hash.update(def.encode_length_delimited_to_vec());
                match saved {
                    Some(old) if old == &def => (Action::Unchanged, String::new()),
                    Some(old) => {
                        let warning = if old.follow && !storage::keeps_drafts(old, &def) {
                            crate::i18n::text("server-connect-detach")
                        } else {
                            String::new()
                        };
                        writes.push((Action::Replace, def));
                        (Action::Replace, warning)
                    }
                    None => {
                        writes.push((Action::Create, def));
                        (Action::Create, String::new())
                    }
                }
            }
            Err(error) if matches!(error.code(), Code::InvalidArgument | Code::FailedPrecondition) => {
                (Action::Invalid, error.message().to_owned())
            }
            Err(error) => return Err(error),
        };
        hash.update((action as i32).to_be_bytes());
        items.push(api::ConnectionImportItem { name: name.into(), action: action.into(), detail });
    }
    Ok(Plan {
        schema,
        report: api::ConnectionsImportPlan { items, digest: format!("{:x}", hash.finalize()) },
        writes,
    })
}

pub(in crate::modules::connect_tables) async fn plan(
    conn: &mut PgConnection,
    request: &api::ConnectionsImportRequest,
) -> Result<api::ConnectionsImportPlan, Status> {
    Ok(prepare(conn, request).await?.report)
}

pub(in crate::modules::connect_tables) async fn apply(
    conn: &mut PgConnection,
    request: &api::ApplyConnectionsImportRequest,
) -> Result<(), Status> {
    let source = request.source.as_ref().ok_or_else(file_error)?;
    let plan = prepare(conn, source).await?;
    if plan.report.digest != request.digest {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-connect-file-stale"));
    }
    let selected: HashMap<_, _> = request.create.iter().map(|name| (name.as_str(), Action::Create))
        .chain(request.replace.iter().map(|name| (name.as_str(), Action::Replace)))
        .collect();
    let writes: Vec<_> = plan.writes.into_iter()
        .filter(|(action, def)| selected.get(def.name.as_str()) == Some(action))
        .collect();
    if writes.is_empty() || writes.len() != request.create.len() + request.replace.len() {
        return Err(selection_error());
    }
    for (_, def) in writes {
        let saved = storage::revision(conn, plan.schema, &def.name, def.revision, "").await?;
        if let Some((id, old)) = &saved {
            storage::protect_links(conn, *id, old, Some(&def)).await?;
        }
        storage::save(conn, plan.schema, saved.map(|(id, _)| id), def).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
