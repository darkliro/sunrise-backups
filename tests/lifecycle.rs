use std::fs;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sunrise_backups::{
    ADMIN_PERMISSION, BackupConfig, BackupRecord, BackupService, SunriseBackupsPlugin,
};
use sunrise_plugin_sdk::actor::{CommandActor, VecMessageSink};
use sunrise_plugin_sdk::config::ConfigStore;
use sunrise_plugin_sdk::error::{SdkError, SdkResult};
use sunrise_plugin_sdk::identity::{PlayerId, PlayerRef};
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::{PluginManager, PluginState};
use sunrise_plugin_sdk::permission::{DenyAll, MapPermissionProvider, Tristate};
use sunrise_plugin_sdk::plugin::CommandResult;

fn temp_data_dir(label: &str) -> PathBuf {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    std::env::temp_dir().join(format!(
        "sunrise-backups-{label}-{}-{unique}",
        std::process::id()
    ))
}

fn dispatch_as(
    host: &mut LiveServerHost,
    actor: &CommandActor,
    line: &str,
) -> (SdkResult<CommandResult>, Vec<String>) {
    let dispatcher = std::mem::take(host.commands_mut());
    let mut sink = VecMessageSink::new();
    let result = dispatcher.dispatch(actor, host, line, &mut sink);
    *host.commands_mut() = dispatcher;
    (result, sink.messages().to_vec())
}

fn dispatch(host: &mut LiveServerHost, line: &str) -> (SdkResult<CommandResult>, Vec<String>) {
    dispatch_as(host, &CommandActor::console(), line)
}

#[test]
fn plugin_boots_serves_backup_commands_and_persists() -> SdkResult<()> {
    let data_dir = temp_data_dir("lifecycle");
    let plugin = SunriseBackupsPlugin::new();
    let service = plugin.service();
    let mut manager = PluginManager::new();
    manager.register(Box::new(plugin))?;

    let mut host = LiveServerHost::new();
    host.server_mut().set_data_dir(&data_dir);
    assert_eq!(
        manager.enable_all(&mut host)?,
        vec![sunrise_backups::PLUGIN_NAME]
    );
    assert_eq!(
        manager.state(sunrise_backups::PLUGIN_NAME),
        Some(&PluginState::Enabled)
    );
    assert!(host.services().contains::<BackupService>());
    assert_eq!(host.commands().command_count(), 1);

    let (result, messages) = dispatch(&mut host, "/backup status");
    assert!(result.is_ok());
    assert!(messages.join("\n").contains("0 stored"), "{messages:?}");

    let (result, messages) = dispatch(&mut host, "/backup now nightly seed");
    assert!(result.is_ok());
    assert!(
        messages
            .join("\n")
            .contains("Created backup bk-000001 (nightly seed)"),
        "{messages:?}"
    );
    assert!(host.server().broadcasts().len() >= 2);

    let (result, messages) = dispatch(&mut host, "/backups list");
    assert!(result.is_ok());
    assert!(messages.join("\n").contains("bk-000001"), "{messages:?}");
    {
        let store = sunrise_plugin_sdk::config::ScopedConfigStore::new(
            host.server().config(),
            sunrise_backups::PLUGIN_NAME,
        );
        assert!(store.exists("snapshots/bk-000001.json"));
    }

    let (result, _) = dispatch(&mut host, "/backup pin bk-000001");
    assert!(result.is_ok());
    let (result, messages) = dispatch(&mut host, "/backup delete bk-000001");
    assert!(matches!(result, Ok(CommandResult::Denied(_))));
    assert!(messages.join("\n").contains("pinned"), "{messages:?}");

    let (result, _) = dispatch(&mut host, "/backup unpin bk-000001");
    assert!(result.is_ok());
    let (result, messages) = dispatch(&mut host, "/backup delete bk-000001");
    assert!(result.is_ok());
    assert!(messages.join("\n").contains("Deleted backup bk-000001"));
    {
        let store = sunrise_plugin_sdk::config::ScopedConfigStore::new(
            host.server().config(),
            sunrise_backups::PLUGIN_NAME,
        );
        assert!(!store.exists("snapshots/bk-000001.json"));
    }

    let (result, _) = dispatch(&mut host, "/backup now persisted");
    assert!(result.is_ok());
    let records: Vec<BackupRecord> = service.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].label, "persisted");
    assert!(service.status().config == BackupConfig::default());

    let (result, messages) = dispatch(&mut host, "/backup reload");
    assert!(result.is_ok());
    assert!(
        messages
            .join("\n")
            .contains("Reloaded backup configuration"),
        "{messages:?}"
    );

    assert!(
        manager
            .disable_plugin(sunrise_backups::PLUGIN_NAME, &mut host)
            .is_ok()
    );
    assert_eq!(
        manager.state(sunrise_backups::PLUGIN_NAME),
        Some(&PluginState::Disabled)
    );
    let config_store = sunrise_plugin_sdk::config::ScopedConfigStore::new(
        host.server().config(),
        sunrise_backups::PLUGIN_NAME,
    );
    assert!(config_store.exists("config.json"));
    assert!(config_store.exists("manifest.json"));
    let _ = fs::remove_dir_all(&data_dir);
    Ok(())
}

#[test]
fn manifest_survives_disable_and_reenable() -> SdkResult<()> {
    let data_dir = temp_data_dir("persist");
    let mut host = LiveServerHost::new();
    host.server_mut().set_data_dir(&data_dir);

    let mut manager = PluginManager::new();
    manager.register(Box::new(SunriseBackupsPlugin::new()))?;
    manager.enable_all(&mut host)?;
    let (result, _) = dispatch(&mut host, "/backup now persisted");
    assert!(result.is_ok());
    manager.disable_plugin(sunrise_backups::PLUGIN_NAME, &mut host)?;

    let plugin = SunriseBackupsPlugin::new();
    let restored = plugin.service();
    let mut manager = PluginManager::new();
    manager.register(Box::new(plugin))?;
    manager.enable_all(&mut host)?;
    let records = restored.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].id, "bk-000001");
    assert_eq!(records[0].label, "persisted");
    let (result, messages) = dispatch(&mut host, "/backup list");
    assert!(result.is_ok());
    assert!(messages.join("\n").contains("persisted"), "{messages:?}");
    let store = sunrise_plugin_sdk::config::ScopedConfigStore::new(
        host.server().config(),
        sunrise_backups::PLUGIN_NAME,
    );
    assert!(
        records
            .iter()
            .all(|record| store.exists(&format!("snapshots/{}.json", record.id)))
    );

    manager.disable_plugin(sunrise_backups::PLUGIN_NAME, &mut host)?;
    let _ = fs::remove_dir_all(&data_dir);
    Ok(())
}

#[test]
fn scheduled_task_creates_and_rotates_backups() -> SdkResult<()> {
    let data_dir = temp_data_dir("scheduled");
    let plugin = SunriseBackupsPlugin::new();
    let service = plugin.service();
    let mut manager = PluginManager::new();
    manager.register(Box::new(plugin))?;

    let mut host = LiveServerHost::new();
    host.server_mut().set_data_dir(&data_dir);
    manager.enable_all(&mut host)?;

    let store = sunrise_plugin_sdk::config::ScopedConfigStore::new(
        host.server().config(),
        sunrise_backups::PLUGIN_NAME,
    );
    let config = BackupConfig {
        interval_ticks: 1_200,
        max_backups: 2,
        broadcast_alerts: false,
        worlds: vec!["world".to_owned()],
        backup_label_prefix: "auto-".to_owned(),
    };
    store.save_raw(
        "config.json",
        &serde_json::to_string(&config).unwrap_or_default(),
    )?;
    let (result, _) = dispatch(&mut host, "/backup reload");
    assert!(result.is_ok());

    host.advance_folia(3_600);
    host.folia_mut().advance_async(Duration::from_millis(1));
    host.advance_folia(1);
    let records = service.records();
    assert!(records.len() <= 2);
    assert!(!records.is_empty());
    assert!(
        records
            .iter()
            .all(|record| record.label.starts_with("auto-"))
    );
    assert!(records.iter().all(|record| !record.worlds.is_empty()));
    assert!(records.iter().all(|record| record.size_bytes > 0));

    let store = sunrise_plugin_sdk::config::ScopedConfigStore::new(
        host.server().config(),
        sunrise_backups::PLUGIN_NAME,
    );
    assert!(
        records
            .iter()
            .all(|record| store.exists(&format!("snapshots/{}.json", record.id)))
    );

    manager.disable_plugin(sunrise_backups::PLUGIN_NAME, &mut host)?;
    let _ = fs::remove_dir_all(&data_dir);
    Ok(())
}

#[test]
fn player_requires_backups_admin_permission() -> SdkResult<()> {
    let data_dir = temp_data_dir("permission");
    let plugin = SunriseBackupsPlugin::new();
    let service = plugin.service();
    let mut manager = PluginManager::new();
    manager.register(Box::new(plugin))?;
    let mut host = LiveServerHost::new();
    host.server_mut().set_data_dir(&data_dir);
    host.server_mut().set_permission_provider(Box::new(DenyAll));
    manager.enable_all(&mut host)?;

    let player_id = PlayerId::from_bytes([9; 16]);
    let actor = CommandActor::player(PlayerRef::new(player_id, "Steve"), None);
    let (result, messages) = dispatch_as(&mut host, &actor, "/backup now intruder");
    assert!(matches!(
        result,
        Err(SdkError::PermissionDenied { ref node }) if node == ADMIN_PERMISSION
    ));
    assert!(
        messages.join("\n").contains("sunrise.backups.admin"),
        "{messages:?}"
    );
    assert!(service.records().is_empty());

    let mut perms = MapPermissionProvider::new();
    perms.set(player_id, ADMIN_PERMISSION, Tristate::True);
    host.server_mut().set_permission_provider(Box::new(perms));
    let (result, messages) = dispatch_as(&mut host, &actor, "/backup now admin");
    assert!(result.is_ok());
    assert!(
        messages
            .join("\n")
            .contains("Created backup bk-000001 (admin)"),
        "{messages:?}"
    );
    assert_eq!(service.records().len(), 1);

    manager.disable_plugin(sunrise_backups::PLUGIN_NAME, &mut host)?;
    let _ = fs::remove_dir_all(&data_dir);
    Ok(())
}
