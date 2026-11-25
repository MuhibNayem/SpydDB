//! Main SpydStudio application state and layout orchestrator.

pub mod dashboard;
pub mod inspector;
pub mod modals;
pub mod sidebar;
pub mod workspace;

use std::fs::File;
use std::io::Write as _;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use egui::{Context, FontId, Key, Modifiers, RichText};

use crate::app::dashboard::{DashboardAction, TelemetryHistory, TelemetryTab, render_dashboard};
use crate::app::inspector::render_inspector;
use crate::app::modals::{
    ModalAction, render_collection_wizard, render_command_palette, render_connection_modal,
};
use crate::app::sidebar::{SidebarAction, render_sidebar};
use crate::app::workspace::{HistoryEntry, QueryTab, WorkspaceAction, render_workspace};
use crate::backend::{
    BackendCommand, BackendEvent, BackendHandle, ExplainMode, SchemaSnapshot, TelemetrySnapshot,
};
use crate::format::{ExportKind, export_results};
use crate::profile::{
    ConnectionProfile, Environment, ProfileStore, default_profiles_path, default_sandbox_dir,
};
use crate::snippets::CollectionDraft;
use crate::theme::{Palette, ThemeMode, apply_theme, pill_badge};

/// Primary view mode in the center canvas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewMode {
    Workbench,
    Telemetry,
}

/// Top-level SpydStudio desktop application.
pub struct StudioApp {
    theme: ThemeMode,
    view_mode: ViewMode,
    backend: BackendHandle,

    // Connection state
    profiles: Vec<ConnectionProfile>,
    selected_profile_idx: usize,
    active_profile: Option<ConnectionProfile>,
    is_embedded: bool,
    server_info: String,
    last_rtt_ms: Option<f64>,
    last_ping: Instant,

    // Schema & Telemetry
    schema: SchemaSnapshot,
    sidebar_filter: String,
    telemetry: TelemetrySnapshot,
    telemetry_history: TelemetryHistory,
    telemetry_tab: TelemetryTab,
    auto_refresh_telemetry: bool,
    telemetry_poll_secs: u64,
    last_telemetry_poll: Instant,

    // Query Workbench
    tabs: Vec<QueryTab>,
    active_tab: usize,
    next_tab_id: u64,
    history: Vec<HistoryEntry>,
    show_inspector: bool,

    // Modals & Toasts
    show_conn_modal: bool,
    show_collection_wizard: bool,
    collection_draft: CollectionDraft,
    show_command_palette: bool,
    palette_query: String,
    toast: Option<(String, bool, Instant)>,

    // Optional demo bootstrap & screenshot capture on launch
    pending_demo_seed: bool,
    screenshot_path: Option<PathBuf>,
    screenshot_requested: bool,
    frames_after_ready: u32,
}

impl StudioApp {
    /// Initialize SpydStudio, optionally opening the Local Sandbox with demo data immediately.
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        auto_demo: bool,
        start_telemetry: bool,
        screenshot_path: Option<PathBuf>,
    ) -> Self {
        let theme = ThemeMode::Dark;
        apply_theme(&cc.egui_ctx, theme);

        let store = ProfileStore::load_from(&default_profiles_path());
        let backend = BackendHandle::spawn(Some(cc.egui_ctx.clone()));

        let app = Self {
            theme,
            view_mode: if start_telemetry {
                ViewMode::Telemetry
            } else {
                ViewMode::Workbench
            },
            backend,
            profiles: store.profiles,
            selected_profile_idx: 0,
            active_profile: None,
            is_embedded: false,
            server_info: String::new(),
            last_rtt_ms: None,
            last_ping: Instant::now(),

            schema: SchemaSnapshot::default(),
            sidebar_filter: String::new(),
            telemetry: TelemetrySnapshot::default(),
            telemetry_history: TelemetryHistory::default(),
            telemetry_tab: TelemetryTab::Overview,
            auto_refresh_telemetry: true,
            telemetry_poll_secs: 2,
            last_telemetry_poll: Instant::now(),

            tabs: vec![
                QueryTab::new(
                    1,
                    "Multi-Model Datacenters",
                    "-- SpydQL Multi-Model Workbench (GeoPoint + Vector Embeddings)\n-- Click any cell to inspect Geo Mini-Map or Vector Sparkline ->\n\ndatacenters | sort id | take 50",
                ),
                QueryTab::new(
                    2,
                    "Customers (Relational)",
                    "customers | where balance >= 10000 | sort balance desc",
                ),
            ],
            active_tab: 0,
            next_tab_id: 3,
            history: Vec::new(),
            show_inspector: true,

            show_conn_modal: !auto_demo,
            show_collection_wizard: false,
            collection_draft: CollectionDraft::default(),
            show_command_palette: false,
            palette_query: String::new(),
            toast: None,
            pending_demo_seed: auto_demo,
            screenshot_path,
            screenshot_requested: false,
            frames_after_ready: 0,
        };

        if auto_demo {
            let sandbox = ConnectionProfile::new_embedded(
                "Local Sandbox (Embedded)",
                default_sandbox_dir(),
            );
            app.backend.send(BackendCommand::Connect(sandbox));
        }

        app
    }

    fn push_toast(&mut self, msg: impl Into<String>, is_error: bool) {
        self.toast = Some((msg.into(), is_error, Instant::now()));
    }

    fn open_new_tab(&mut self, title: impl Into<String>, sql: impl Into<String>) -> usize {
        let id = self.next_tab_id;
        self.next_tab_id += 1;
        self.tabs.push(QueryTab::new(id, title, sql));
        self.active_tab = self.tabs.len() - 1;
        self.view_mode = ViewMode::Workbench;
        self.active_tab
    }

    fn run_tab(&mut self, tab_idx: usize, explain_mode: ExplainMode) {
        let Some(tab) = self.tabs.get_mut(tab_idx) else {
            return;
        };
        if tab.sql.trim().is_empty() || self.active_profile.is_none() {
            return;
        }
        let mut parsed_params = Vec::with_capacity(tab.params.len());
        for (i, p) in tab.params.iter().enumerate() {
            match p.to_value() {
                Ok(val) => parsed_params.push(val),
                Err(err) => {
                    self.push_toast(format!("Parameter ${}: {err}", i + 1), true);
                    return;
                }
            }
        }
        tab.is_running = true;
        tab.error = None;
        self.backend.send(BackendCommand::ExecuteQuery {
            tab_id: tab.id,
            sql: tab.sql.clone(),
            parameters: parsed_params,
            explain_mode,
        });
    }

    fn process_backend_events(&mut self) {
        for evt in self.backend.drain_events() {
            match evt {
                BackendEvent::Connected {
                    profile,
                    is_embedded,
                    server_info,
                } => {
                    self.push_toast(format!("Connected to {}", profile.name), false);
                    self.active_profile = Some(profile);
                    self.is_embedded = is_embedded;
                    self.server_info = server_info;
                    self.backend.send(BackendCommand::Ping);
                    if self.pending_demo_seed {
                        self.pending_demo_seed = false;
                        self.backend.send(BackendCommand::SeedDemoData);
                    }
                }
                BackendEvent::Disconnected => {
                    self.active_profile = None;
                    self.server_info.clear();
                    self.last_rtt_ms = None;
                    self.schema = SchemaSnapshot::default();
                    self.push_toast("Disconnected.", false);
                }
                BackendEvent::ConnectionError(err) => {
                    self.push_toast(err, true);
                }
                BackendEvent::QueryResult(res) => {
                    let row_count = res.rows.len();
                    let elapsed = res.elapsed_ms;
                    let sql_copy = res.sql.clone();
                    if let Some(tab) = self.tabs.iter_mut().find(|t| t.id == res.tab_id) {
                        tab.apply_result(
                            res.explain_mode,
                            res.columns,
                            res.rows,
                            res.affected,
                            res.message,
                            res.elapsed_ms,
                        );
                        // Highlight the rich GeoPoint/Vector column if present for instant inspection
                        if let Some(col_idx) = tab
                            .columns
                            .iter()
                            .position(|c| c.name == "location" || c.name == "profile")
                            && !tab.rows.is_empty()
                        {
                            tab.selection = Some(crate::app::inspector::CellSelection {
                                row_idx: 0,
                                col_idx,
                            });
                        }
                    }
                    self.history.push(HistoryEntry {
                        timestamp: chrono::Utc::now().format("%H:%M:%S").to_string(),
                        sql: sql_copy.clone(),
                        elapsed_ms: elapsed,
                        row_count,
                        error: None,
                    });
                    // Auto-refresh schema after DDL statements
                    let lower = sql_copy.trim_start().to_ascii_lowercase();
                    if lower.starts_with("create ")
                        || lower.starts_with("drop ")
                        || lower.starts_with("alter ")
                    {
                        self.backend.send(BackendCommand::RefreshSchema);
                    }
                }
                BackendEvent::QueryError {
                    tab_id,
                    sql,
                    error,
                    elapsed_ms,
                } => {
                    if let Some(tab) = self.tabs.iter_mut().find(|t| t.id == tab_id) {
                        tab.apply_error(error.clone(), elapsed_ms);
                    }
                    self.history.push(HistoryEntry {
                        timestamp: chrono::Utc::now().format("%H:%M:%S").to_string(),
                        sql,
                        elapsed_ms,
                        row_count: 0,
                        error: Some(error),
                    });
                }
                BackendEvent::SchemaUpdated(schema) => {
                    let should_run_initial =
                        !schema.collections.is_empty() && self.history.is_empty();
                    self.schema = *schema;
                    if should_run_initial && !self.tabs.is_empty() {
                        self.run_tab(0, ExplainMode::None);
                    }
                }
                BackendEvent::TelemetryUpdated(snap) => {
                    self.telemetry_history.push(&snap);
                    self.telemetry = *snap;
                }
                BackendEvent::PingResult { rtt_ms } => {
                    self.last_rtt_ms = Some(rtt_ms);
                }
                BackendEvent::OperationOk(msg) => {
                    self.push_toast(msg, false);
                }
                BackendEvent::OperationError(err) => {
                    self.push_toast(err, true);
                }
            }
        }
    }

    fn handle_shortcuts(&mut self, ctx: &Context) {
        let mut run_normal = false;
        let mut run_analyze = false;
        let mut new_tab = false;
        let mut toggle_palette = false;

        ctx.input_mut(|i| {
            if i.consume_key(Modifiers::COMMAND, Key::K) {
                toggle_palette = true;
            }
            if i.consume_key(Modifiers::COMMAND, Key::T) {
                new_tab = true;
            }
            if i.consume_key(Modifiers::COMMAND | Modifiers::SHIFT, Key::Enter) {
                run_analyze = true;
            } else if i.consume_key(Modifiers::COMMAND, Key::Enter) {
                run_normal = true;
            }
        });

        if toggle_palette {
            self.show_command_palette = !self.show_command_palette;
            self.palette_query.clear();
        }
        if new_tab {
            let n = self.next_tab_id;
            self.open_new_tab(format!("Query {n}"), "");
        }
        if run_analyze {
            self.run_tab(self.active_tab, ExplainMode::ExplainAnalyze);
        } else if run_normal {
            self.run_tab(self.active_tab, ExplainMode::None);
        }
    }

    fn export_tab(&mut self, tab_idx: usize, kind: ExportKind) {
        let Some(tab) = self.tabs.get(tab_idx) else {
            return;
        };
        let ext = match kind {
            ExportKind::Csv => "csv",
            ExportKind::Json => "json",
            ExportKind::Ndjson => "ndjson",
        };
        if let Some(path) = crate::file_dialog::save_file(
            "Export SpydDB Results",
            &format!("spyddb_export.{ext}"),
        ) {
            match File::create(&path)
                .map_err(|e| e.to_string())
                .and_then(|mut f| export_results(&mut f, &tab.columns, &tab.rows, kind))
            {
                Ok(()) => self.push_toast(format!("Exported to {}", path.display()), false),
                Err(err) => self.push_toast(format!("Export failed: {err}"), true),
            }
        }
    }
}

impl eframe::App for StudioApp {
    fn update(&mut self, ctx: &Context, _frame: &mut eframe::Frame) {
        self.process_backend_events();
        self.handle_shortcuts(ctx);

        // Automated GPU framebuffer screenshot capture when invoked with --screenshot <path.ppm>
        if let Some(path) = self.screenshot_path.clone() {
            let captured = ctx.input(|i| {
                i.events.iter().find_map(|e| match e {
                    egui::Event::Screenshot { image, .. } => Some(image.clone()),
                    _ => None,
                })
            });
            if let Some(img) = captured {
                if let Ok(mut file) = File::create(&path) {
                    let [w, h] = img.size;
                    let _ = write!(file, "P6\n{w} {h}\n255\n");
                    let mut rgb = Vec::with_capacity(w * h * 3);
                    for px in &img.pixels {
                        rgb.push(px.r());
                        rgb.push(px.g());
                        rgb.push(px.b());
                    }
                    let _ = file.write_all(&rgb);
                }
                ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                return;
            }
            let ready = !self.schema.collections.is_empty()
                && (self.view_mode == ViewMode::Telemetry
                    || self.tabs.first().map(|t| !t.rows.is_empty()).unwrap_or(false));
            if ready {
                self.frames_after_ready += 1;
                if self.frames_after_ready >= 8 && !self.screenshot_requested {
                    self.screenshot_requested = true;
                    ctx.send_viewport_cmd(egui::ViewportCommand::Screenshot(
                        egui::UserData::default(),
                    ));
                }
                ctx.request_repaint();
            } else {
                ctx.request_repaint_after(Duration::from_millis(50));
            }
        }

        // Periodic telemetry polling when Telemetry Dashboard is visible
        if self.active_profile.is_some()
            && self.view_mode == ViewMode::Telemetry
            && self.auto_refresh_telemetry
            && self.last_telemetry_poll.elapsed() >= Duration::from_secs(self.telemetry_poll_secs)
        {
            self.last_telemetry_poll = Instant::now();
            self.backend.send(BackendCommand::RefreshTelemetry);
            ctx.request_repaint_after(Duration::from_secs(self.telemetry_poll_secs));
        }

        // Periodic lightweight heartbeat ping every 15s
        if self.active_profile.is_some() && self.last_ping.elapsed() >= Duration::from_secs(15) {
            self.last_ping = Instant::now();
            self.backend.send(BackendCommand::Ping);
        }

        let palette = Palette::for_mode(self.theme);
        let connected = self.active_profile.is_some();

        // ====================================================================
        // TOP HEADER BAR
        // ====================================================================
        egui::TopBottomPanel::top("top_header")
            .exact_height(46.0)
            .show(ctx, |ui| {
                ui.horizontal_centered(|ui| {
                    ui.label(
                        RichText::new("⚡ SpydStudio")
                            .size(15.5)
                            .strong()
                            .color(palette.accent),
                    );
                    ui.separator();

                    ui.selectable_value(&mut self.view_mode, ViewMode::Workbench, "⌘ Workbench");
                    if ui
                        .selectable_value(&mut self.view_mode, ViewMode::Telemetry, "Telemetry")
                        .clicked()
                        && connected
                    {
                        self.backend.send(BackendCommand::RefreshTelemetry);
                    }

                    ui.separator();

                    if ui.button("Connections").clicked() {
                        self.show_conn_modal = true;
                    }
                    if !connected && ui.button("Sandbox").clicked() {
                        self.pending_demo_seed = true;
                        let sandbox = ConnectionProfile::new_embedded(
                            "Local Sandbox",
                            default_sandbox_dir(),
                        );
                        self.backend.send(BackendCommand::Connect(sandbox));
                    }
                    if connected && ui.button("Disconnect").clicked() {
                        self.backend.send(BackendCommand::Disconnect);
                    }

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let theme_icon = match self.theme {
                            ThemeMode::Dark => "☀ Light",
                            ThemeMode::Light => "🌙 Dark",
                        };
                        if ui.button(theme_icon).clicked() {
                            self.theme = match self.theme {
                                ThemeMode::Dark => ThemeMode::Light,
                                ThemeMode::Light => ThemeMode::Dark,
                            };
                            apply_theme(ctx, self.theme);
                        }

                        if self.view_mode == ViewMode::Workbench {
                            ui.toggle_value(&mut self.show_inspector, "Inspector");
                        }

                        if ui
                            .button("⌘K")
                            .on_hover_text("Command Palette (Ctrl+K)")
                            .clicked()
                        {
                            self.show_command_palette = true;
                            self.palette_query.clear();
                        }

                        if let Some(prof) = &self.active_profile {
                            let env_color = match prof.environment {
                                Environment::Local => palette.teal,
                                Environment::Development => palette.accent,
                                Environment::Staging => palette.warning,
                                Environment::Production => palette.danger,
                            };
                            let short_name: String = prof.name.chars().take(18).collect();
                            pill_badge(
                                ui,
                                &format!("● {} • {}", prof.environment.label(), short_name),
                                env_color,
                            );
                        } else {
                            pill_badge(ui, "○ Disconnected", palette.text_muted);
                        }
                    });
                });
            });

        // ====================================================================
        // BOTTOM STATUS BAR
        // ====================================================================
        egui::TopBottomPanel::bottom("bottom_status")
            .exact_height(26.0)
            .show(ctx, |ui| {
                ui.horizontal_centered(|ui| {
                    if let Some((msg, is_err, ts)) = &self.toast {
                        if ts.elapsed() < Duration::from_secs(6) {
                            ui.label(
                                RichText::new(msg)
                                    .size(11.5)
                                    .color(if *is_err {
                                        palette.danger
                                    } else {
                                        palette.success
                                    }),
                            );
                        } else {
                            self.toast = None;
                        }
                    } else if connected {
                        ui.label(
                            RichText::new(&self.server_info)
                                .font(FontId::monospace(11.0))
                                .color(palette.text_secondary),
                        );
                    } else {
                        ui.label(
                            RichText::new("SpydDB Native Linux Client")
                                .size(11.0)
                                .color(palette.text_muted),
                        );
                    }

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if let Some(rtt) = self.last_rtt_ms {
                            ui.label(
                                RichText::new(format!("RTT {rtt:.2} ms"))
                                    .font(FontId::monospace(11.0))
                                    .color(palette.teal),
                            );
                            ui.separator();
                        }
                        ui.label(
                            RichText::new(format!(
                                "{} collections • {} indexes",
                                self.schema.collections.len(),
                                self.schema.indexes.len()
                            ))
                            .size(11.0)
                            .color(palette.text_muted),
                        );
                    });
                });
            });

        // ====================================================================
        // LEFT OBJECT EXPLORER SIDEBAR
        // ====================================================================
        let sidebar_action = egui::SidePanel::left("object_explorer")
            .default_width(265.0)
            .min_width(210.0)
            .max_width(420.0)
            .resizable(true)
            .show(ctx, |ui| {
                render_sidebar(
                    ui,
                    &palette,
                    connected,
                    &self.schema,
                    &mut self.sidebar_filter,
                )
            })
            .inner;

        if let Some(act) = sidebar_action {
            match act {
                SidebarAction::RefreshSchema => {
                    self.backend.send(BackendCommand::RefreshSchema);
                }
                SidebarAction::OpenNewCollectionWizard => {
                    self.show_collection_wizard = true;
                }
                SidebarAction::SeedDemoData => {
                    self.backend.send(BackendCommand::SeedDemoData);
                }
                SidebarAction::RunQueryInNewTab { title, sql } => {
                    let idx = self.open_new_tab(title, sql);
                    self.run_tab(idx, ExplainMode::None);
                }
                SidebarAction::InsertTextIntoEditor(text) => {
                    if let Some(tab) = self.tabs.get_mut(self.active_tab) {
                        if !tab.sql.is_empty() && !tab.sql.ends_with([' ', '\n']) {
                            tab.sql.push(' ');
                        }
                        tab.sql.push_str(&text);
                    }
                }
            }
        }

        // ====================================================================
        // RIGHT CELL & ROW INSPECTOR (when in Workbench mode)
        // ====================================================================
        if self.view_mode == ViewMode::Workbench && self.show_inspector {
            egui::SidePanel::right("cell_inspector")
                .default_width(300.0)
                .min_width(240.0)
                .max_width(480.0)
                .resizable(true)
                .show(ctx, |ui| {
                    if let Some(tab) = self.tabs.get(self.active_tab) {
                        render_inspector(ui, &palette, &tab.columns, &tab.rows, tab.selection);
                    }
                });
        }

        // ====================================================================
        // CENTER CANVAS (Query Workbench OR Live Telemetry Dashboard)
        // ====================================================================
        egui::CentralPanel::default().show(ctx, |ui| match self.view_mode {
            ViewMode::Workbench => {
                let ws_action = render_workspace(
                    ui,
                    &palette,
                    connected,
                    &mut self.tabs,
                    self.active_tab,
                    &self.history,
                );
                if let Some(act) = ws_action {
                    match act {
                        WorkspaceAction::NewTab => {
                            let n = self.next_tab_id;
                            self.open_new_tab(format!("Query {n}"), "");
                        }
                        WorkspaceAction::CloseTab(idx) => {
                            if self.tabs.len() > 1 {
                                self.tabs.remove(idx);
                                self.active_tab =
                                    self.active_tab.min(self.tabs.len().saturating_sub(1));
                            }
                        }
                        WorkspaceAction::SelectTab(idx) => {
                            self.active_tab = idx;
                        }
                        WorkspaceAction::RunTab {
                            tab_idx,
                            explain_mode,
                        } => {
                            self.run_tab(tab_idx, explain_mode);
                        }
                        WorkspaceAction::CancelRunning => {
                            self.backend.request_cancel();
                            self.push_toast("Cancellation requested…", false);
                        }
                        WorkspaceAction::Export { tab_idx, kind } => {
                            self.export_tab(tab_idx, kind);
                        }
                    }
                }
            }
            ViewMode::Telemetry => {
                let dash_action = render_dashboard(
                    ui,
                    &palette,
                    connected,
                    self.is_embedded,
                    &self.telemetry,
                    &self.telemetry_history,
                    &mut self.telemetry_tab,
                    &mut self.auto_refresh_telemetry,
                    &mut self.telemetry_poll_secs,
                );
                if let Some(act) = dash_action {
                    match act {
                        DashboardAction::RefreshNow => {
                            self.backend.send(BackendCommand::RefreshTelemetry);
                        }
                        DashboardAction::Checkpoint => {
                            self.backend.send(BackendCommand::Checkpoint);
                        }
                        DashboardAction::BackupPrompt => {
                            if let Some(dest) = crate::file_dialog::pick_folder("Select Backup Destination") {
                                self.backend.send(BackendCommand::BackupTo(dest));
                            }
                        }
                    }
                }
            }
        });

        // ====================================================================
        // MODALS
        // ====================================================================
        let mut modal_action = render_connection_modal(
            ctx,
            &palette,
            &mut self.show_conn_modal,
            &mut self.profiles,
            &mut self.selected_profile_idx,
        );

        if modal_action.is_none() {
            modal_action = render_collection_wizard(
                ctx,
                &palette,
                &mut self.show_collection_wizard,
                &mut self.collection_draft,
            );
        }

        if modal_action.is_none() {
            modal_action = render_command_palette(
                ctx,
                &palette,
                &mut self.show_command_palette,
                &mut self.palette_query,
                &self.schema,
            );
        }

        if let Some(act) = modal_action {
            match act {
                ModalAction::ConnectProfile(prof) => {
                    self.backend.send(BackendCommand::Connect(prof));
                }
                ModalAction::SaveProfiles => {
                    let store = ProfileStore {
                        version: 1,
                        profiles: self.profiles.clone(),
                    };
                    match store.save_to(&default_profiles_path()) {
                        Ok(()) => self.push_toast("Profiles saved.", false),
                        Err(err) => self.push_toast(err, true),
                    }
                }
                ModalAction::ExecuteDdl(ddl) => {
                    let idx = self.open_new_tab("Create Collection", ddl);
                    self.run_tab(idx, ExplainMode::None);
                }
                ModalAction::RunQueryInNewTab { title, sql } => {
                    let idx = self.open_new_tab(title, sql);
                    self.run_tab(idx, ExplainMode::None);
                }
                ModalAction::OpenDashboard => {
                    self.view_mode = ViewMode::Telemetry;
                    if connected {
                        self.backend.send(BackendCommand::RefreshTelemetry);
                    }
                }
                ModalAction::SeedDemoData => {
                    self.backend.send(BackendCommand::SeedDemoData);
                }
            }
        }
    }
}
