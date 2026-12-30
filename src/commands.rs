use std::sync::Arc;

use sunrise_plugin_sdk::actor::MessageSink;
use sunrise_plugin_sdk::brigadier::ArgumentType;
use sunrise_plugin_sdk::command::{ArgSpec, CommandContext, CommandSpec};
use sunrise_plugin_sdk::config::ScopedConfigStore;
use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::manager::PluginContext;
use sunrise_plugin_sdk::plugin::CommandResult;
use sunrise_plugin_sdk::server::ServerContext;

use crate::PLUGIN_NAME;
use crate::model::BackupStatus;
use crate::service::{
    BackupService, DeleteOutcome, PinOutcome, RestoreResult, RollbackResult, UnpinOutcome,
};

pub const COMMAND_NAME: &str = "backup";
pub const ADMIN_PERMISSION: &str = "sunrise.backups.admin";
const USAGE: &str = "Usage: /backup <action:action> [argument:value] - actions: now, list, pin, unpin, delete, restore, rollback, status, reload";

pub fn register_commands(
    ctx: &mut PluginContext<'_>,
    service: Arc<BackupService>,
) -> SdkResult<()> {
    let spec = CommandSpec::new(COMMAND_NAME)
        .alias("backups")
        .permission(ADMIN_PERMISSION)
        .description("Manage scheduled server backups")
        .usage(USAGE)
        .arg(ArgSpec::optional("action").with_suggestions([
            "now", "list", "pin", "unpin", "delete", "restore", "rollback", "status", "reload",
        ]))
        .arg(ArgSpec::optional("argument").with_type(ArgumentType::GreedyString));
    ctx.register_command(
        spec,
        Box::new(move |command_ctx, server, sink| {
            handle_command(&service, command_ctx, server, sink)
        }),
    )?;
    Ok(())
}

fn handle_command(
    service: &Arc<BackupService>,
    command_ctx: &CommandContext<'_>,
    server: &mut dyn ServerContext,
    sink: &mut dyn MessageSink,
) -> CommandResult {
    if let Err(err) = service.poll_snapshots(server, PLUGIN_NAME) {
        sink.send_message(&format!("Warning: snapshot polling failed: {err}"));
    }
    let args = command_ctx.args;
    let action = args
        .first()
        .map(|value| value.to_ascii_lowercase())
        .unwrap_or_default();
    match action.as_str() {
        "" | "help" => {
            sink.send_message(USAGE);
            CommandResult::Ok(None)
        }
        "status" => {
            let status = service.status();
            sink.send_message(&format!(
                "Backups: {} stored, {} pinned, {} pending, max_backups={}, interval_ticks={}, scheduled={}, alerts={}, worlds={}",
                status.total_records,
                status.pinned_records,
                status.pending_records,
                status.config.max_backups,
                status.config.interval_ticks,
                status.scheduled,
                status.config.broadcast_alerts,
                if status.config.worlds.is_empty() {
                    "all".to_owned()
                } else {
                    status.config.worlds.join(",")
                }
            ));
            if let Some(latest) = status.latest {
                sink.send_message(&format!(
                    "Latest: {} ({}, {}, {} bytes, {}, worlds={})",
                    latest.id,
                    latest.label,
                    latest.status,
                    latest.size_bytes,
                    latest.created_at_ms,
                    latest.worlds.join(",")
                ));
            } else {
                sink.send_message("Latest: none");
            }
            CommandResult::Ok(None)
        }
        "list" => {
            let records = service.records();
            let pinned = service.pinned_ids();
            if records.is_empty() {
                sink.send_message("No backups stored.");
            } else {
                sink.send_message(&format!("Backups ({}):", records.len()));
                for record in records {
                    let marker = if pinned.contains(&record.id) {
                        " [pinned]"
                    } else {
                        ""
                    };
                    sink.send_message(&format!(
                        "{} {} {} {} bytes {} worlds={} archives={}{}",
                        record.id,
                        record.label,
                        record.status,
                        record.size_bytes,
                        record.created_at_ms,
                        record.worlds.join(","),
                        record.archives.len(),
                        marker
                    ));
                }
            }
            CommandResult::Ok(None)
        }
        "now" => {
            let label = if args.len() > 1 {
                let joined = args[1..].join(" ");
                Some(joined)
            } else {
                None
            };
            match service.trigger_backup(server, PLUGIN_NAME, label) {
                Ok(outcome) if outcome.record.status == BackupStatus::Completed => {
                    let mut message = format!(
                        "Created backup {} ({}), {} bytes, {} records tracked.",
                        outcome.record.id,
                        outcome.record.label,
                        outcome.record.size_bytes,
                        outcome.total_records
                    );
                    if !outcome.pruned.is_empty() {
                        let ids: Vec<&str> = outcome
                            .pruned
                            .iter()
                            .map(|record| record.id.as_str())
                            .collect();
                        message.push_str(&format!(" Pruned: {}.", ids.join(", ")));
                    }
                    sink.send_message(&message);
                    CommandResult::Ok(Some(outcome.record.id))
                }
                Ok(outcome) if outcome.record.status == BackupStatus::Pending => {
                    sink.send_message(&format!(
                        "Queued backup {} ({}) for {} world(s); {} records tracked.",
                        outcome.record.id,
                        outcome.record.label,
                        outcome.record.worlds.len(),
                        outcome.total_records
                    ));
                    CommandResult::Ok(Some(outcome.record.id))
                }
                Ok(outcome) => {
                    sink.send_message(&format!(
                        "Backup {} failed ({}); recorded with status {}.",
                        outcome.record.id,
                        outcome.record.error.as_deref().unwrap_or("failed"),
                        outcome.record.status
                    ));
                    CommandResult::Error(format!("backup {} failed", outcome.record.id))
                }
                Err(err) => {
                    sink.send_message(&format!("Backup failed: {err}"));
                    CommandResult::Error(err.to_string())
                }
            }
        }
        "pin" | "unpin" | "delete" => {
            let Some(id) = args.get(1).map(|value| value.trim()) else {
                sink.send_message(USAGE);
                return CommandResult::Usage(USAGE.to_owned());
            };
            if id.is_empty() {
                sink.send_message(USAGE);
                return CommandResult::Usage(USAGE.to_owned());
            }
            match action.as_str() {
                "pin" => {
                    match service.pin(&ScopedConfigStore::new(server.config(), PLUGIN_NAME), id) {
                        Ok(PinOutcome::Pinned) => {
                            sink.send_message(&format!("Pinned backup {id}."));
                            CommandResult::Ok(Some(id.to_owned()))
                        }
                        Ok(PinOutcome::AlreadyPinned) => {
                            sink.send_message(&format!("Backup {id} is already pinned."));
                            CommandResult::Ok(None)
                        }
                        Ok(PinOutcome::NotFound) => {
                            sink.send_message(&format!("Backup '{id}' not found."));
                            CommandResult::Error("not found".to_owned())
                        }
                        Err(err) => {
                            sink.send_message(&format!("Failed to pin backup {id}: {err}"));
                            CommandResult::Error(err.to_string())
                        }
                    }
                }
                "unpin" => {
                    match service.unpin(&ScopedConfigStore::new(server.config(), PLUGIN_NAME), id) {
                        Ok(UnpinOutcome::Unpinned) => {
                            sink.send_message(&format!("Unpinned backup {id}."));
                            CommandResult::Ok(Some(id.to_owned()))
                        }
                        Ok(UnpinOutcome::NotPinned) => {
                            sink.send_message(&format!("Backup {id} is not pinned."));
                            CommandResult::Ok(None)
                        }
                        Ok(UnpinOutcome::NotFound) => {
                            sink.send_message(&format!("Backup '{id}' not found."));
                            CommandResult::Error("not found".to_owned())
                        }
                        Err(err) => {
                            sink.send_message(&format!("Failed to unpin backup {id}: {err}"));
                            CommandResult::Error(err.to_string())
                        }
                    }
                }
                _ => match service.delete(server, id, PLUGIN_NAME) {
                    Ok(DeleteOutcome::Deleted(record)) => {
                        sink.send_message(&format!("Deleted backup {}.", record.id));
                        CommandResult::Ok(Some(record.id))
                    }
                    Ok(DeleteOutcome::Pinned) => {
                        sink.send_message(&format!(
                            "Backup {id} is pinned; unpin it before deleting."
                        ));
                        CommandResult::Denied("pinned".to_owned())
                    }
                    Ok(DeleteOutcome::NotFound) => {
                        sink.send_message(&format!("Backup '{id}' not found."));
                        CommandResult::Error("not found".to_owned())
                    }
                    Err(err) => {
                        sink.send_message(&format!("Failed to delete backup {id}: {err}"));
                        CommandResult::Error(err.to_string())
                    }
                },
            }
        }
        "restore" | "rollback" => {
            let Some(id) = args.get(1).map(|value| value.trim()) else {
                sink.send_message(USAGE);
                return CommandResult::Usage(USAGE.to_owned());
            };
            if id.is_empty() {
                sink.send_message(USAGE);
                return CommandResult::Usage(USAGE.to_owned());
            }
            if action == "restore" {
                match service.restore(server, id) {
                    Ok(RestoreResult::Restored(outcome)) => {
                        sink.send_message(&format!(
                            "Restored backup {} ({} world(s), {} file(s), {} bytes, {} excluded).",
                            outcome.backup_id,
                            outcome.worlds.len(),
                            outcome.files,
                            outcome.bytes,
                            outcome.skipped
                        ));
                        CommandResult::Ok(Some(outcome.backup_id))
                    }
                    Ok(RestoreResult::NotFound) => {
                        sink.send_message(&format!("Backup '{id}' not found."));
                        CommandResult::Error("not found".to_owned())
                    }
                    Ok(RestoreResult::NotCompleted) => {
                        sink.send_message(&format!(
                            "Backup {id} is not completed and cannot be restored."
                        ));
                        CommandResult::Error("not completed".to_owned())
                    }
                    Err(err) => {
                        sink.send_message(&format!("Failed to restore backup {id}: {err}"));
                        CommandResult::Error(err.to_string())
                    }
                }
            } else {
                match service.rollback(server, id) {
                    Ok(RollbackResult::RolledBack(worlds)) => {
                        sink.send_message(&format!(
                            "Rolled back backup {id} ({} world(s): {}).",
                            worlds.len(),
                            worlds.join(",")
                        ));
                        CommandResult::Ok(Some(id.to_owned()))
                    }
                    Ok(RollbackResult::NotFound) => {
                        sink.send_message(&format!("Backup '{id}' not found."));
                        CommandResult::Error("not found".to_owned())
                    }
                    Ok(RollbackResult::Unavailable) => {
                        sink.send_message(&format!("No rollback is available for backup {id}."));
                        CommandResult::Error("no rollback".to_owned())
                    }
                    Err(err) => {
                        sink.send_message(&format!("Failed to roll back backup {id}: {err}"));
                        CommandResult::Error(err.to_string())
                    }
                }
            }
        }
        "reload" => {
            let loaded = {
                let store = ScopedConfigStore::new(server.config(), PLUGIN_NAME);
                service.reload_config(&store)
            };
            match loaded {
                Ok(config) => {
                    if let Err(err) = service.reschedule(server, PLUGIN_NAME) {
                        sink.send_message(&format!(
                            "Reloaded configuration but failed to reschedule backups: {err}"
                        ));
                        return CommandResult::Error(err.to_string());
                    }
                    sink.send_message(&format!(
                        "Reloaded backup configuration (interval_ticks={}, max_backups={}, alerts={}).",
                        config.interval_ticks, config.max_backups, config.broadcast_alerts
                    ));
                    CommandResult::Ok(None)
                }
                Err(err) => {
                    sink.send_message(&format!("Failed to reload backup configuration: {err}"));
                    CommandResult::Error(err.to_string())
                }
            }
        }
        other => {
            sink.send_message(&format!("Unknown backup action '{other}'. {USAGE}"));
            CommandResult::Usage(USAGE.to_owned())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usage_lists_all_actions() {
        for action in [
            "now", "list", "pin", "unpin", "delete", "restore", "rollback", "status", "reload",
        ] {
            assert!(USAGE.contains(action));
        }
        assert!(USAGE.contains("<action:action>"));
        assert!(USAGE.contains("[argument:value]"));
    }
}
