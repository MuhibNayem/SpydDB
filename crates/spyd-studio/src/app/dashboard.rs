//! Live Engine Telemetry, Active Queries, Hot/Cold Page Access, Streaming & Storage Ops Dashboard.

use egui::{FontId, RichText, ScrollArea, Ui};

use crate::backend::{ReportTable, TelemetrySnapshot};
use crate::format::{format_bytes, format_cell_compact};
use crate::theme::{Palette, draw_meter_bar, kpi_card, pill_badge};

/// Sub-tab inside the Live Telemetry Dashboard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelemetryTab {
    Overview,
    ActiveQueries,
    PageAccess,
    Streaming,
    Collations,
    StorageOps,
}

/// Rolling time-series history for dashboard sparklines.
#[derive(Debug, Default)]
pub struct TelemetryHistory {
    pub hit_ratios: Vec<f64>,
    pub memtable_kb: Vec<f64>,
    pub wal_lsns: Vec<f64>,
    pub active_queries: Vec<f64>,
}

impl TelemetryHistory {
    const MAX_POINTS: usize = 48;

    pub fn push(&mut self, snap: &TelemetrySnapshot) {
        let total = snap.pool_hits + snap.pool_misses;
        let hit_pct = if total > 0 {
            (snap.pool_hits as f64 / total as f64) * 100.0
        } else {
            100.0
        };
        push_capped(&mut self.hit_ratios, hit_pct, Self::MAX_POINTS);
        push_capped(
            &mut self.memtable_kb,
            snap.memtable_bytes as f64 / 1024.0,
            Self::MAX_POINTS,
        );
        push_capped(
            &mut self.wal_lsns,
            snap.wal_last_lsn as f64,
            Self::MAX_POINTS,
        );
        push_capped(
            &mut self.active_queries,
            snap.active_queries.rows.len() as f64,
            Self::MAX_POINTS,
        );
    }
}

fn push_capped(vec: &mut Vec<f64>, val: f64, max_len: usize) {
    vec.push(val);
    if vec.len() > max_len {
        vec.remove(0);
    }
}

/// Actions triggered from the Telemetry Dashboard.
#[derive(Debug, Clone)]
pub enum DashboardAction {
    RefreshNow,
    Checkpoint,
    BackupPrompt,
}

/// Render the Live Engine Telemetry Dashboard.
#[allow(clippy::too_many_arguments)]
pub fn render_dashboard(
    ui: &mut Ui,
    palette: &Palette,
    connected: bool,
    is_embedded: bool,
    snap: &TelemetrySnapshot,
    history: &TelemetryHistory,
    active_tab: &mut TelemetryTab,
    auto_refresh: &mut bool,
    refresh_secs: &mut u64,
) -> Option<DashboardAction> {
    let mut action = None;

    if !connected {
        ui.centered_and_justified(|ui| {
            ui.label(
                RichText::new("Connect to a SpydDB store or server to view live engine telemetry.")
                    .size(14.0)
                    .color(palette.text_secondary),
            );
        });
        return None;
    }

    // Top controls bar
    ui.horizontal(|ui| {
        ui.label(
            RichText::new("LIVE ENGINE TELEMETRY")
                .size(12.0)
                .strong()
                .color(palette.text_primary),
        );
        if !snap.captured_at.is_empty() {
            pill_badge(ui, &format!("Updated {}", snap.captured_at), palette.teal);
        }

        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if ui.button("↻ Refresh").clicked() {
                action = Some(DashboardAction::RefreshNow);
            }
            ui.checkbox(auto_refresh, "Auto-poll");
            egui::ComboBox::from_id_salt("poll_interval")
                .width(68.0)
                .selected_text(format!("{refresh_secs}s"))
                .show_ui(ui, |ui| {
                    ui.selectable_value(refresh_secs, 1, "1s");
                    ui.selectable_value(refresh_secs, 2, "2s");
                    ui.selectable_value(refresh_secs, 5, "5s");
                    ui.selectable_value(refresh_secs, 10, "10s");
                });
        });
    });

    ui.add_space(8.0);

    // KPI Cards row
    let total_bp = snap.pool_hits + snap.pool_misses;
    let hit_pct = if total_bp > 0 {
        (snap.pool_hits as f64 / total_bp as f64) * 100.0
    } else {
        100.0
    };

    ui.columns(4, |cols| {
        kpi_card(
            &mut cols[0],
            palette,
            "Buffer Pool Hit Ratio",
            &format!("{hit_pct:.1}%"),
            &format!(
                "{} hits • {} misses • {} res",
                snap.pool_hits, snap.pool_misses, snap.resident_pages
            ),
            palette.success,
            &history.hit_ratios,
        );
        kpi_card(
            &mut cols[1],
            palette,
            "Write-Ahead Log (WAL)",
            &format!("LSN {}", snap.wal_last_lsn),
            &format!("{} active segments", snap.wal_segments),
            palette.accent,
            &history.wal_lsns,
        );
        kpi_card(
            &mut cols[2],
            palette,
            "Memtable & Flush",
            &format_bytes(snap.memtable_bytes),
            &format!(
                "{} frozen • {} flushed",
                snap.frozen_memtables, snap.flushed_pages
            ),
            palette.purple,
            &history.memtable_kb,
        );
        kpi_card(
            &mut cols[3],
            palette,
            "Storage Pages",
            &format!("{} alloc", snap.allocated_pages),
            &format!(
                "{} free • {} active",
                snap.free_pages,
                snap.active_queries.rows.len()
            ),
            palette.warning,
            &history.active_queries,
        );
    });

    ui.add_space(10.0);

    // Sub-tabs
    ui.horizontal(|ui| {
        ui.selectable_value(active_tab, TelemetryTab::Overview, "Overview & Metrics");
        ui.selectable_value(
            active_tab,
            TelemetryTab::ActiveQueries,
            format!("Active Queries ({})", snap.active_queries.rows.len()),
        );
        ui.selectable_value(
            active_tab,
            TelemetryTab::PageAccess,
            format!("Hot/Cold Pages ({})", snap.page_access.rows.len()),
        );
        ui.selectable_value(active_tab, TelemetryTab::Streaming, "Streaming & ILM");
        ui.selectable_value(active_tab, TelemetryTab::Collations, "Collations");
        ui.selectable_value(active_tab, TelemetryTab::StorageOps, "Storage Ops");
    });
    ui.separator();

    ScrollArea::both()
        .auto_shrink([false, false])
        .show(ui, |ui| match active_tab {
            TelemetryTab::Overview => {
                // Storage utilization bar
                let used_pages = snap.allocated_pages.saturating_sub(snap.free_pages);
                let used_ratio = if snap.allocated_pages > 0 {
                    used_pages as f32 / snap.allocated_pages as f32
                } else {
                    0.0
                };
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!(
                            "Row-Store Page Utilization: {used_pages} / {} pages ({:.1}%)",
                            snap.allocated_pages,
                            used_ratio * 100.0
                        ))
                        .color(palette.text_secondary),
                    );
                });
                draw_meter_bar(ui, palette, used_ratio, palette.accent, 8.0);
                ui.add_space(12.0);

                egui::Grid::new("all_metrics_grid")
                    .num_columns(2)
                    .striped(true)
                    .spacing([24.0, 6.0])
                    .show(ui, |ui| {
                        ui.label(RichText::new("Metric").strong().color(palette.text_muted));
                        ui.label(RichText::new("Value").strong().color(palette.text_muted));
                        ui.end_row();
                        for (k, v) in &snap.all_metrics {
                            ui.label(
                                RichText::new(k)
                                    .font(FontId::monospace(12.0))
                                    .color(palette.text_primary),
                            );
                            ui.label(
                                RichText::new(v.to_string())
                                    .font(FontId::monospace(12.0))
                                    .color(palette.accent),
                            );
                            ui.end_row();
                        }
                    });
            }
            TelemetryTab::ActiveQueries => {
                render_report_table(
                    ui,
                    palette,
                    "active_queries_tbl",
                    &snap.active_queries,
                    "No currently running queries.",
                );
            }
            TelemetryTab::PageAccess => {
                render_report_table(
                    ui,
                    palette,
                    "page_access_tbl",
                    &snap.page_access,
                    "No tracked page access statistics yet.",
                );
            }
            TelemetryTab::Streaming => {
                ui.label(RichText::new("Change Streams").strong().color(palette.accent));
                render_report_table(
                    ui,
                    palette,
                    "change_streams_tbl",
                    &snap.change_streams,
                    "No change streams configured.",
                );
                ui.add_space(10.0);

                ui.label(RichText::new("Data Streams (ILM)").strong().color(palette.purple));
                render_report_table(
                    ui,
                    palette,
                    "data_streams_tbl",
                    &snap.data_streams,
                    "No ILM data streams configured.",
                );
                ui.add_space(10.0);

                ui.label(RichText::new("Scheduled Transforms").strong().color(palette.teal));
                render_report_table(
                    ui,
                    palette,
                    "transforms_tbl",
                    &snap.transforms,
                    "No transforms configured.",
                );
                ui.add_space(10.0);

                ui.label(RichText::new("Ingestion Pipelines").strong().color(palette.warning));
                render_report_table(
                    ui,
                    palette,
                    "pipelines_tbl",
                    &snap.pipelines,
                    "No ingestion pipelines configured.",
                );
                ui.add_space(10.0);

                ui.label(RichText::new("Windowed Stream Jobs").strong().color(palette.success));
                render_report_table(
                    ui,
                    palette,
                    "stream_jobs_tbl",
                    &snap.stream_jobs,
                    "No stream jobs configured.",
                );
            }
            TelemetryTab::Collations => {
                render_report_table(
                    ui,
                    palette,
                    "collations_tbl",
                    &snap.collations,
                    "No collations reported.",
                );
            }
            TelemetryTab::StorageOps => {
                if !is_embedded {
                    ui.label(
                        RichText::new(
                            "Direct Checkpoint and Online Backup operations are available on Embedded local stores.",
                        )
                        .color(palette.text_secondary),
                    );
                } else {
                    ui.label(
                        RichText::new("Durability & Backup Controls")
                            .strong()
                            .size(14.0)
                            .color(palette.text_primary),
                    );
                    ui.add_space(6.0);
                    ui.label(
                        RichText::new(
                            "Trigger a crash-safe staging checkpoint or take a consistent online live backup without blocking readers.",
                        )
                        .color(palette.text_secondary),
                    );
                    ui.add_space(10.0);
                    ui.horizontal(|ui| {
                        if ui.button("💾 Run Durable Checkpoint").clicked() {
                            action = Some(DashboardAction::Checkpoint);
                        }
                        if ui.button("📦 Online Live Backup…").clicked() {
                            action = Some(DashboardAction::BackupPrompt);
                        }
                    });
                }
            }
        });

    action
}

fn render_report_table(
    ui: &mut Ui,
    palette: &Palette,
    id: &str,
    table: &ReportTable,
    empty_msg: &str,
) {
    if table.rows.is_empty() {
        ui.label(RichText::new(empty_msg).color(palette.text_muted).italics());
        return;
    }

    egui::Grid::new(id)
        .num_columns(table.columns.len().max(1))
        .striped(true)
        .spacing([18.0, 5.0])
        .show(ui, |ui| {
            for col in &table.columns {
                ui.label(
                    RichText::new(&col.name)
                        .font(FontId::monospace(11.5))
                        .strong()
                        .color(palette.text_secondary),
                );
            }
            ui.end_row();

            for row in &table.rows {
                for cell in row {
                    let text = format_cell_compact(cell, 96);
                    if text == "hot" {
                        pill_badge(ui, "HOT", palette.danger);
                    } else if text == "cold" {
                        pill_badge(ui, "COLD", palette.accent);
                    } else {
                        ui.label(
                            RichText::new(text)
                                .font(FontId::monospace(11.5))
                                .color(palette.text_primary),
                        );
                    }
                }
                ui.end_row();
            }
        });
}
