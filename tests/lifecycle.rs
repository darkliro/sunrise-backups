use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use sunrise_backups::{
    ADMIN_PERMISSION, BackupConfig, BackupRecord, BackupService, BackupStatus, SunriseBackupsPlugin,
};
use sunrise_plugin_sdk::actor::{CommandActor, VecMessageSink};
use sunrise_plugin_sdk::admin::{BanList, OperatorList, Whitelist};
use sunrise_plugin_sdk::capabilities::BatchHost;
use sunrise_plugin_sdk::chunk_world::ChunkWorldHost;
use sunrise_plugin_sdk::command::{
    CommandDispatcher, CommandHandler, CommandOwner, CommandSpec, TabCompleter,
};
use sunrise_plugin_sdk::component::Component;
use sunrise_plugin_sdk::config::{ConfigStore, ScopedConfigStore};
use sunrise_plugin_sdk::custom_entity::CustomEntityHost;
use sunrise_plugin_sdk::display::DisplayHost;
use sunrise_plugin_sdk::effect::EffectHost;
use sunrise_plugin_sdk::entity::EntityId;
use sunrise_plugin_sdk::error::{SdkError, SdkResult};
use sunrise_plugin_sdk::event::EventBus;
use sunrise_plugin_sdk::feedback::FeedbackSink;
use sunrise_plugin_sdk::folia::{
    AsyncScheduler, EntityScheduler, FoliaHost, FoliaSchedulerHandle, GlobalRegionScheduler,
    RegionScheduler, TestFoliaScheduler,
};
use sunrise_plugin_sdk::hologram::HologramHost;
use sunrise_plugin_sdk::identity::{PlayerId, PlayerRef, WorldId};
use sunrise_plugin_sdk::inventory_tx::InventoryTxHost;
use sunrise_plugin_sdk::lifecycle::PluginLogger;
use sunrise_plugin_sdk::live_host::LiveServerHost;
use sunrise_plugin_sdk::manager::{PluginManager, PluginState};
use sunrise_plugin_sdk::network::NetworkHost;
use sunrise_plugin_sdk::permission::{
    DenyAll, MapPermissionProvider, PermissionProvider, Tristate,
};
use sunrise_plugin_sdk::player::{OfflinePlayer, Player};
use sunrise_plugin_sdk::plugin::{CommandResult, ServiceRegistry};
use sunrise_plugin_sdk::recipe::RecipeRegistry;
use sunrise_plugin_sdk::scoreboard::Scoreboard;
use sunrise_plugin_sdk::server::{CommandHost, DynScheduler, PluginHost, ServerContext, TickPhase};
use sunrise_plugin_sdk::world::{ContainerWorld, World};
use sunrise_plugin_sdk::world_snapshot::{
    SnapshotArtifact, SnapshotFormat, SnapshotJobId, SnapshotOutcome, SnapshotOwner,
    SnapshotRequest, SnapshotResult, WorldSnapshotHost,
};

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

struct FakeSnapshotHost {
    next_job: u64,
    pending: VecDeque<(SnapshotJobId, SnapshotRequest)>,
    results: VecDeque<SnapshotResult>,
    cancelled: Vec<SnapshotJobId>,
    removed: Vec<SnapshotJobId>,
}

impl FakeSnapshotHost {
    fn new() -> Self {
        Self {
            next_job: 1,
            pending: VecDeque::new(),
            results: VecDeque::new(),
            cancelled: Vec::new(),
            removed: Vec::new(),
        }
    }

    fn complete_next(&mut self) -> Option<(String, u64)> {
        let (job, request) = self.pending.pop_front()?;
        let size = 128_u64;
        let checksum = "a".repeat(64);
        let artifact = SnapshotArtifact::new(
            job,
            request.world.clone(),
            format!("sunrise-backups/{}", request.path.display()),
            SnapshotFormat::TarGz,
            size,
        )
        .with_checksum(checksum);
        self.results.push_back(SnapshotResult::new(
            job,
            SnapshotOutcome::Completed(artifact),
        ));
        Some((request.world.as_str().to_owned(), job.0))
    }

    fn complete_all(&mut self) -> usize {
        let mut count = 0;
        while self.complete_next().is_some() {
            count += 1;
        }
        count
    }
}

impl WorldSnapshotHost for FakeSnapshotHost {
    fn snapshot_world(
        &mut self,
        _owner: &SnapshotOwner,
        request: SnapshotRequest,
    ) -> SdkResult<SnapshotJobId> {
        let job = SnapshotJobId::new(self.next_job);
        self.next_job = self.next_job.saturating_add(1);
        self.pending.push_back((job, request));
        Ok(job)
    }

    fn take_snapshot_results(&mut self, _owner: &SnapshotOwner) -> Vec<SnapshotResult> {
        self.results.drain(..).collect()
    }

    fn cancel_snapshot(&mut self, _owner: &SnapshotOwner, job: SnapshotJobId) -> SdkResult<bool> {
        self.cancelled.push(job);
        Ok(true)
    }

    fn remove_snapshot_archive(
        &mut self,
        _owner: &SnapshotOwner,
        job: SnapshotJobId,
    ) -> SdkResult<bool> {
        self.removed.push(job);
        Ok(true)
    }
}

struct TestHost {
    inner: LiveServerHost,
    snapshots: FakeSnapshotHost,
    folia: Option<TestFoliaScheduler>,
}

impl TestHost {
    fn new() -> Self {
        Self {
            inner: LiveServerHost::new(),
            snapshots: FakeSnapshotHost::new(),
            folia: Some(TestFoliaScheduler::new()),
        }
    }

    fn server(&self) -> &LiveServerHost {
        &self.inner
    }

    fn commands(&self) -> &CommandDispatcher {
        self.inner.commands()
    }

    fn server_mut(&mut self) -> &mut LiveServerHost {
        &mut self.inner
    }

    fn snapshots_mut(&mut self) -> &mut FakeSnapshotHost {
        &mut self.snapshots
    }

    fn advance_folia(&mut self, ticks: u64) {
        let Some(mut scheduler) = self.folia.take() else {
            return;
        };
        for _ in 0..ticks {
            scheduler.tick_with(self);
        }
        self.folia = Some(scheduler);
    }

    fn folia_mut(&mut self) -> &mut TestFoliaScheduler {
        match self.folia.as_mut() {
            Some(scheduler) => scheduler,
            None => panic!("test scheduler missing"),
        }
    }
}

impl CommandHost for TestHost {
    fn commands_mut(&mut self) -> &mut CommandDispatcher {
        CommandHost::commands_mut(&mut self.inner)
    }
}

impl FoliaHost for TestHost {
    fn cancel_plugin(&mut self, plugin: &str) -> usize {
        let cancelled = self.folia_mut().cancel_all_for_plugin(plugin);
        cancelled + FoliaHost::cancel_plugin(&mut self.inner, plugin)
    }
}

impl PluginHost for TestHost {
    fn cancel_plugin_tasks(&mut self, name: &str) -> usize {
        PluginHost::cancel_plugin_tasks(&mut self.inner, name)
    }

    fn revoke_plugin_generations(&mut self, name: &str) {
        PluginHost::revoke_plugin_generations(&mut self.inner, name);
    }
}

impl ServerContext for TestHost {
    fn with_world(&mut self, id: &WorldId, f: &mut dyn FnMut(&mut dyn World)) -> bool {
        ServerContext::with_world(&mut self.inner, id, f)
    }

    fn batch_host(&mut self) -> Option<&mut dyn BatchHost> {
        ServerContext::batch_host(&mut self.inner)
    }

    fn chunk_world_host(&mut self) -> Option<&mut dyn ChunkWorldHost> {
        ServerContext::chunk_world_host(&mut self.inner)
    }

    fn display_host(&mut self) -> Option<&mut dyn DisplayHost> {
        ServerContext::display_host(&mut self.inner)
    }

    fn inventory_tx_host(&mut self) -> Option<&mut dyn InventoryTxHost> {
        ServerContext::inventory_tx_host(&mut self.inner)
    }

    fn network_host(&mut self) -> Option<&mut dyn NetworkHost> {
        ServerContext::network_host(&mut self.inner)
    }

    fn custom_entity_host(&mut self) -> Option<&mut dyn CustomEntityHost> {
        ServerContext::custom_entity_host(&mut self.inner)
    }

    fn effect_host(&mut self) -> Option<&mut dyn EffectHost> {
        ServerContext::effect_host(&mut self.inner)
    }

    fn hologram_host(&mut self) -> Option<&mut dyn HologramHost> {
        ServerContext::hologram_host(&mut self.inner)
    }

    fn world_snapshot_host(&mut self) -> Option<&mut dyn WorldSnapshotHost> {
        Some(&mut self.snapshots)
    }

    fn player_by_entity(&self, id: EntityId) -> Option<PlayerId> {
        ServerContext::player_by_entity(&self.inner, id)
    }

    fn is_primary_thread(&self) -> bool {
        ServerContext::is_primary_thread(&self.inner)
    }

    fn tick_phase(&self) -> TickPhase {
        ServerContext::tick_phase(&self.inner)
    }

    fn with_container_world(
        &mut self,
        id: &WorldId,
        f: &mut dyn FnMut(&mut dyn ContainerWorld),
    ) -> bool {
        ServerContext::with_container_world(&mut self.inner, id, f)
    }

    fn world_ids(&self) -> Vec<WorldId> {
        ServerContext::world_ids(&self.inner)
    }

    fn online_players(&self) -> Vec<PlayerRef> {
        ServerContext::online_players(&self.inner)
    }

    fn with_player(&mut self, id: PlayerId, f: &mut dyn FnMut(&mut dyn Player)) -> bool {
        ServerContext::with_player(&mut self.inner, id, f)
    }

    fn player_by_name(&self, name: &str) -> Option<PlayerId> {
        ServerContext::player_by_name(&self.inner, name)
    }

    fn online_player_ids(&self) -> Vec<PlayerId> {
        ServerContext::online_player_ids(&self.inner)
    }

    fn offline_player(&self, id: PlayerId) -> Option<&dyn OfflinePlayer> {
        ServerContext::offline_player(&self.inner, id)
    }

    fn offline_player_by_name(&self, name: &str) -> Option<&dyn OfflinePlayer> {
        ServerContext::offline_player_by_name(&self.inner, name)
    }

    fn broadcast(&mut self, msg: &Component) {
        ServerContext::broadcast(&mut self.inner, msg);
    }

    fn send_plugin_message(
        &mut self,
        player: PlayerId,
        channel: &str,
        data: &[u8],
    ) -> SdkResult<()> {
        ServerContext::send_plugin_message(&mut self.inner, player, channel, data)
    }

    fn feedback_mut(&mut self) -> &mut dyn FeedbackSink {
        ServerContext::feedback_mut(&mut self.inner)
    }

    fn permissions(&self) -> &dyn PermissionProvider {
        ServerContext::permissions(&self.inner)
    }

    fn permissions_mut(&mut self) -> &mut dyn PermissionProvider {
        ServerContext::permissions_mut(&mut self.inner)
    }

    fn config(&self) -> &dyn ConfigStore {
        ServerContext::config(&self.inner)
    }

    fn logger(&self) -> &dyn PluginLogger {
        ServerContext::logger(&self.inner)
    }

    fn data_dir(&self) -> &Path {
        ServerContext::data_dir(&self.inner)
    }

    fn folia_handle(&self) -> FoliaSchedulerHandle {
        ServerContext::folia_handle(&self.inner)
    }

    fn scheduler_mut(&mut self) -> &mut dyn DynScheduler {
        ServerContext::scheduler_mut(&mut self.inner)
    }

    fn services(&self) -> &ServiceRegistry {
        ServerContext::services(&self.inner)
    }

    fn services_mut(&mut self) -> &mut ServiceRegistry {
        ServerContext::services_mut(&mut self.inner)
    }

    fn scoreboard(&self) -> &Scoreboard {
        ServerContext::scoreboard(&self.inner)
    }

    fn scoreboard_mut(&mut self) -> &mut Scoreboard {
        ServerContext::scoreboard_mut(&mut self.inner)
    }

    fn ban_list_mut(&mut self) -> &mut BanList {
        ServerContext::ban_list_mut(&mut self.inner)
    }

    fn whitelist_mut(&mut self) -> &mut Whitelist {
        ServerContext::whitelist_mut(&mut self.inner)
    }

    fn operators_mut(&mut self) -> &mut OperatorList {
        ServerContext::operators_mut(&mut self.inner)
    }

    fn register_command(
        &mut self,
        owner: CommandOwner<'_>,
        spec: CommandSpec,
        handler: CommandHandler,
    ) -> SdkResult<()> {
        ServerContext::register_command(&mut self.inner, owner, spec, handler)
    }

    fn register_command_with_completer(
        &mut self,
        owner: CommandOwner<'_>,
        spec: CommandSpec,
        handler: CommandHandler,
        completer: TabCompleter,
    ) -> SdkResult<()> {
        ServerContext::register_command_with_completer(
            &mut self.inner,
            owner,
            spec,
            handler,
            completer,
        )
    }

    fn recipes_mut(&mut self) -> &mut RecipeRegistry {
        ServerContext::recipes_mut(&mut self.inner)
    }

    fn event_bus(&self) -> &EventBus {
        ServerContext::event_bus(&self.inner)
    }

    fn event_bus_mut(&mut self) -> &mut EventBus {
        ServerContext::event_bus_mut(&mut self.inner)
    }

    fn global_scheduler_mut(&mut self) -> &mut dyn GlobalRegionScheduler {
        self.folia_mut()
    }

    fn region_scheduler_mut(&mut self) -> &mut dyn RegionScheduler {
        self.folia_mut()
    }

    fn entity_scheduler_mut(&mut self) -> &mut dyn EntityScheduler {
        self.folia_mut()
    }

    fn async_scheduler_mut(&mut self) -> &mut dyn AsyncScheduler {
        self.folia_mut()
    }

    fn dispatch_depth(&self) -> usize {
        ServerContext::dispatch_depth(&self.inner)
    }

    fn enter_dispatch(&mut self) -> SdkResult<()> {
        ServerContext::enter_dispatch(&mut self.inner)
    }

    fn exit_dispatch(&mut self) {
        ServerContext::exit_dispatch(&mut self.inner);
    }
}

fn dispatch_as(
    host: &mut TestHost,
    actor: &CommandActor,
    line: &str,
) -> (SdkResult<CommandResult>, Vec<String>) {
    let dispatcher = std::mem::take(CommandHost::commands_mut(host));
    let mut sink = VecMessageSink::new();
    let result = dispatcher.dispatch(actor, host, line, &mut sink);
    *CommandHost::commands_mut(host) = dispatcher;
    (result, sink.messages().to_vec())
}

fn dispatch(host: &mut TestHost, line: &str) -> (SdkResult<CommandResult>, Vec<String>) {
    dispatch_as(host, &CommandActor::console(), line)
}

#[test]
fn plugin_boots_serves_backup_commands_and_persists() -> SdkResult<()> {
    let data_dir = temp_data_dir("lifecycle");
    let plugin = SunriseBackupsPlugin::new();
    let service = plugin.service();
    let mut manager = PluginManager::new();
    manager.register(Box::new(plugin))?;

    let mut host = TestHost::new();
    host.server_mut().server_mut().set_data_dir(&data_dir);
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
            .contains("Queued backup bk-000001 (nightly seed)"),
        "{messages:?}"
    );
    assert!(host.server().server().broadcasts().len() >= 2);
    assert_eq!(host.snapshots_mut().complete_all(), 1);

    let (result, messages) = dispatch(&mut host, "/backup status");
    assert!(result.is_ok());
    assert!(
        messages.join("\n").contains("Latest: bk-000001"),
        "{messages:?}"
    );
    let (result, messages) = dispatch(&mut host, "/backups list");
    assert!(result.is_ok());
    assert!(messages.join("\n").contains("bk-000001"), "{messages:?}");
    assert!(messages.join("\n").contains("completed"), "{messages:?}");
    {
        let store = ScopedConfigStore::new(
            host.server().server().config(),
            sunrise_backups::PLUGIN_NAME,
        );
        assert!(store.exists("manifest.json"));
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
    assert!(!host.snapshots().removed.is_empty());

    let (result, _) = dispatch(&mut host, "/backup now persisted");
    assert!(result.is_ok());
    assert_eq!(host.snapshots_mut().complete_all(), 1);
    let (result, _) = dispatch(&mut host, "/backup status");
    assert!(result.is_ok());
    let records: Vec<BackupRecord> = service.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].label, "persisted");
    assert_eq!(records[0].status, BackupStatus::Completed);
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
    let config_store = ScopedConfigStore::new(
        host.server().server().config(),
        sunrise_backups::PLUGIN_NAME,
    );
    assert!(config_store.exists("config.json"));
    assert!(config_store.exists("manifest.json"));
    let _ = fs::remove_dir_all(&data_dir);
    Ok(())
}

impl TestHost {
    fn snapshots(&self) -> &FakeSnapshotHost {
        &self.snapshots
    }
}

#[test]
fn manifest_survives_disable_and_reenable() -> SdkResult<()> {
    let data_dir = temp_data_dir("persist");
    let mut host = TestHost::new();
    host.server_mut().server_mut().set_data_dir(&data_dir);

    let mut manager = PluginManager::new();
    manager.register(Box::new(SunriseBackupsPlugin::new()))?;
    manager.enable_all(&mut host)?;
    let (result, _) = dispatch(&mut host, "/backup now persisted");
    assert!(result.is_ok());
    assert_eq!(host.snapshots_mut().complete_all(), 1);
    let (result, _) = dispatch(&mut host, "/backup status");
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

    manager.disable_plugin(sunrise_backups::PLUGIN_NAME, &mut host)?;
    let _ = fs::remove_dir_all(&data_dir);
    Ok(())
}

#[test]
fn scheduled_task_queues_backups_and_polling_completes_them() -> SdkResult<()> {
    let data_dir = temp_data_dir("scheduled");
    let plugin = SunriseBackupsPlugin::new();
    let service = plugin.service();
    let mut manager = PluginManager::new();
    manager.register(Box::new(plugin))?;

    let mut host = TestHost::new();
    host.server_mut().server_mut().set_data_dir(&data_dir);
    manager.enable_all(&mut host)?;

    let store = ScopedConfigStore::new(
        host.server().server().config(),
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
    host.folia_mut()
        .advance_async(std::time::Duration::from_millis(1));
    host.advance_folia(1);
    let queued = host.snapshots_mut().complete_all();
    assert!(
        queued >= 1,
        "scheduled task should queue at least one snapshot"
    );
    host.advance_folia(20);
    let records = service.records();
    assert!(!records.is_empty());
    assert!(records.len() <= 2);
    assert!(
        records
            .iter()
            .all(|record| record.label.starts_with("auto-"))
    );
    assert!(
        records
            .iter()
            .all(|record| record.status == BackupStatus::Completed)
    );
    assert!(records.iter().all(|record| record.size_bytes > 0));
    assert!(records.iter().all(|record| !record.archives.is_empty()));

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
    let mut host = TestHost::new();
    host.server_mut().server_mut().set_data_dir(&data_dir);
    host.server_mut()
        .server_mut()
        .set_permission_provider(Box::new(DenyAll));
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
    host.server_mut()
        .server_mut()
        .set_permission_provider(Box::new(perms));
    let (result, messages) = dispatch_as(&mut host, &actor, "/backup now admin");
    assert!(result.is_ok());
    assert!(
        messages
            .join("\n")
            .contains("Queued backup bk-000001 (admin)"),
        "{messages:?}"
    );
    assert_eq!(service.records().len(), 1);

    manager.disable_plugin(sunrise_backups::PLUGIN_NAME, &mut host)?;
    let _ = fs::remove_dir_all(&data_dir);
    Ok(())
}

#[test]
fn admin_panel_descriptor_is_available_through_service() -> SdkResult<()> {
    let data_dir = temp_data_dir("panel");
    let plugin = SunriseBackupsPlugin::new();
    let service = plugin.service();
    let mut manager = PluginManager::new();
    manager.register(Box::new(plugin))?;
    let mut host = TestHost::new();
    host.server_mut().server_mut().set_data_dir(&data_dir);
    manager.enable_all(&mut host)?;
    let (result, _) = dispatch(&mut host, "/backup now panel");
    assert!(result.is_ok());
    assert_eq!(host.snapshots_mut().complete_all(), 1);
    let (result, _) = dispatch(&mut host, "/backup status");
    assert!(result.is_ok());
    let panel = service.panel_descriptor();
    assert_eq!(panel.id, sunrise_backups::PANEL_ID);
    assert!(panel.widgets.len() >= 5);
    let actions = BackupService::panel_actions();
    assert!(actions.iter().any(|action| action.action == "refresh"));
    manager.disable_plugin(sunrise_backups::PLUGIN_NAME, &mut host)?;
    let _ = fs::remove_dir_all(&data_dir);
    Ok(())
}
