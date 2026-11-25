//! Center Query Workbench: multi-tab compiler-highlighted SpydQL editor,
//! typed parameter drawer, virtualized data grid, JSON view, and Visual Plan Explorer.

use egui::{Color32, FontId, RichText, ScrollArea, Stroke, Ui};
use spyd_core::types::datum::Value;
use spyd_wire::Column;

use crate::app::inspector::CellSelection;
use crate::backend::ExplainMode;
use crate::format::{
    ExportKind, ParamType, QueryParam, ValueKind, compare_values, export_results,
    format_cell_compact, value_kind,
};
use crate::highlight::{LiveDiagnostic, check_syntax, highlight_spydql};
use crate::plan_viz::{OperatorKind, PlanNode, parse_plan_lines};
use crate::snippets::SNIPPETS;
use crate::theme::{Palette, pill_badge};

/// Result sub-view inside a Query Tab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultViewMode {
    Grid,
    Json,
    Plan,
    Messages,
}

/// Column sort state in the virtualized result grid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortState {
    pub col_idx: usize,
    pub ascending: bool,
}

/// One entry in the query execution history.
#[derive(Debug, Clone)]
pub struct HistoryEntry {
    pub timestamp: String,
    pub sql: String,
    pub elapsed_ms: f64,
    pub row_count: usize,
    pub error: Option<String>,
}

/// State for one Query Workbench tab.
#[derive(Debug, Clone)]
pub struct QueryTab {
    pub id: u64,
    pub title: String,
    pub sql: String,
    pub last_checked_sql: String,
    pub diagnostic: Option<LiveDiagnostic>,
    pub show_params: bool,
    pub params: Vec<QueryParam>,
    pub is_running: bool,

    // Last result
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    pub affected: u64,
    pub message: Option<String>,
    pub error: Option<String>,
    pub elapsed_ms: Option<f64>,
    pub plan_nodes: Vec<PlanNode>,

    // Grid interaction
    pub view_mode: ResultViewMode,
    pub row_filter: String,
    pub sort: Option<SortState>,
    pub selection: Option<CellSelection>,
}

impl QueryTab {
    pub fn new(id: u64, title: impl Into<String>, sql: impl Into<String>) -> Self {
        let sql_str = sql.into();
        let diag = check_syntax(&sql_str);
        Self {
            id,
            title: title.into(),
            last_checked_sql: sql_str.clone(),
            sql: sql_str,
            diagnostic: diag,
            show_params: false,
            params: Vec::new(),
            is_running: false,
            columns: Vec::new(),
            rows: Vec::new(),
            affected: 0,
            message: None,
            error: None,
            elapsed_ms: None,
            plan_nodes: Vec::new(),
            view_mode: ResultViewMode::Grid,
            row_filter: String::new(),
            sort: None,
            selection: None,
        }
    }

    pub fn update_diagnostic_if_needed(&mut self) {
        if self.sql != self.last_checked_sql {
            self.diagnostic = check_syntax(&self.sql);
            self.last_checked_sql = self.sql.clone();
        }
    }

    pub fn apply_result(
        &mut self,
        explain_mode: ExplainMode,
        columns: Vec<Column>,
        rows: Vec<Vec<Value>>,
        affected: u64,
        message: Option<String>,
        elapsed_ms: f64,
    ) {
        self.is_running = false;
        self.error = None;
        self.affected = affected;
        self.message = message;
        self.elapsed_ms = Some(elapsed_ms);
        self.sort = None;

        // Detect explain output either by explicit explain_mode or single `plan` column.
        let is_plan = explain_mode != ExplainMode::None
            || (columns.len() == 1
                && columns[0].name.eq_ignore_ascii_case("plan"));
        if is_plan {
            let lines: Vec<String> = rows
                .iter()
                .filter_map(|r| r.first())
                .map(|v| format_cell_compact(v, 512))
                .collect();
            self.plan_nodes = parse_plan_lines(&lines);
            self.view_mode = ResultViewMode::Plan;
        } else {
            self.plan_nodes.clear();
            self.view_mode = if rows.is_empty() && self.message.is_some() {
                ResultViewMode::Messages
            } else {
                ResultViewMode::Grid
            };
        }

        self.selection = if !rows.is_empty() && !columns.is_empty() {
            Some(CellSelection {
                row_idx: 0,
                col_idx: 0,
            })
        } else {
            None
        };
        self.columns = columns;
        self.rows = rows;
    }

    pub fn apply_error(&mut self, error: String, elapsed_ms: f64) {
        self.is_running = false;
        self.error = Some(error);
        self.elapsed_ms = Some(elapsed_ms);
        self.view_mode = ResultViewMode::Messages;
    }
}

/// Actions emitted by the Query Workbench.
#[derive(Debug, Clone)]
pub enum WorkspaceAction {
    NewTab,
    CloseTab(usize),
    SelectTab(usize),
    RunTab {
        tab_idx: usize,
        explain_mode: ExplainMode,
    },
    CancelRunning,
    Export {
        tab_idx: usize,
        kind: ExportKind,
    },
}

/// Render the multi-tab Query Workbench.
#[allow(clippy::too_many_arguments)]
pub fn render_workspace(
    ui: &mut Ui,
    palette: &Palette,
    connected: bool,
    tabs: &mut [QueryTab],
    active_idx: usize,
    history: &[HistoryEntry],
) -> Option<WorkspaceAction> {
    let mut action = None;

    // Tab strip
    ui.horizontal(|ui| {
        for (idx, tab) in tabs.iter().enumerate() {
            let selected = idx == active_idx;
            let fill = if selected {
                palette.bg_elevated
            } else {
                palette.bg_panel
            };
            let stroke = if selected {
                Stroke::new(1.0_f32, palette.accent)
            } else {
                Stroke::new(1.0_f32, palette.border_subtle)
            };

            egui::Frame::new()
                .fill(fill)
                .stroke(stroke)
                .corner_radius(egui::CornerRadius::same(6))
                .inner_margin(egui::Margin::symmetric(8, 4))
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        let prefix = if tab.is_running { "⏳ " } else { "" };
                        let lbl = ui.selectable_label(
                            selected,
                            RichText::new(format!("{prefix}{}", tab.title))
                                .size(12.0)
                                .color(if selected {
                                    palette.text_primary
                                } else {
                                    palette.text_secondary
                                }),
                        );
                        if lbl.clicked() {
                            action = Some(WorkspaceAction::SelectTab(idx));
                        }
                        if tabs.len() > 1
                            && ui
                                .small_button(RichText::new("×").color(palette.text_muted))
                                .clicked()
                        {
                            action = Some(WorkspaceAction::CloseTab(idx));
                        }
                    });
                });
        }

        if ui
            .button("+")
            .on_hover_text("New query tab (Ctrl+T)")
            .clicked()
        {
            action = Some(WorkspaceAction::NewTab);
        }
    });

    ui.add_space(4.0);

    let Some(tab) = tabs.get_mut(active_idx) else {
        return action;
    };

    // Action toolbar
    ui.horizontal_wrapped(|ui| {
        let can_run = connected && !tab.is_running && !tab.sql.trim().is_empty();
        if ui
            .add_enabled(
                can_run,
                egui::Button::new(
                    RichText::new("▶ Run")
                        .strong()
                        .color(if can_run { palette.success } else { palette.text_muted }),
                ),
            )
            .on_hover_text("Execute SpydQL statement (Ctrl+Enter)")
            .clicked()
        {
            action = Some(WorkspaceAction::RunTab {
                tab_idx: active_idx,
                explain_mode: ExplainMode::None,
            });
        }

        if ui
            .add_enabled(can_run, egui::Button::new("Explain"))
            .on_hover_text("Show physical query plan and cost estimate")
            .clicked()
        {
            action = Some(WorkspaceAction::RunTab {
                tab_idx: active_idx,
                explain_mode: ExplainMode::Explain,
            });
        }

        if ui
            .add_enabled(can_run, egui::Button::new("⚡ Explain Analyze"))
            .on_hover_text("Execute and measure physical operator rows & timings (Ctrl+Shift+Enter)")
            .clicked()
        {
            action = Some(WorkspaceAction::RunTab {
                tab_idx: active_idx,
                explain_mode: ExplainMode::ExplainAnalyze,
            });
        }

        if tab.is_running
            && ui
                .button(RichText::new("⏹ Cancel").color(palette.danger))
                .clicked()
        {
            action = Some(WorkspaceAction::CancelRunning);
        }

        ui.separator();

        let param_label = if tab.params.is_empty() {
            "Params ($n)".to_owned()
        } else {
            format!("Params ({})", tab.params.len())
        };
        if ui.selectable_label(tab.show_params, param_label).clicked() {
            tab.show_params = !tab.show_params;
        }

        // Snippets dropdown
        ui.menu_button("Snippets ▾", |ui| {
            ui.set_min_width(280.0);
            ScrollArea::vertical().max_height(320.0).show(ui, |ui| {
                for snip in SNIPPETS {
                    ui.horizontal(|ui| {
                        pill_badge(ui, snip.category, palette.accent);
                        if ui
                            .button(snip.title)
                            .on_hover_text(snip.description)
                            .clicked()
                        {
                            tab.sql = snip.query.to_owned();
                            tab.title = snip.title.to_owned();
                            ui.close_menu();
                        }
                    });
                }
            });
        });

        // Export dropdown
        let has_rows = !tab.columns.is_empty() && !tab.rows.is_empty();
        ui.add_enabled_ui(has_rows, |ui| {
            ui.menu_button("Export ▾", |ui| {
                if ui.button("Export CSV…").clicked() {
                    action = Some(WorkspaceAction::Export {
                        tab_idx: active_idx,
                        kind: ExportKind::Csv,
                    });
                    ui.close_menu();
                }
                if ui.button("Export JSON…").clicked() {
                    action = Some(WorkspaceAction::Export {
                        tab_idx: active_idx,
                        kind: ExportKind::Json,
                    });
                    ui.close_menu();
                }
                if ui.button("Export NDJSON…").clicked() {
                    action = Some(WorkspaceAction::Export {
                        tab_idx: active_idx,
                        kind: ExportKind::Ndjson,
                    });
                    ui.close_menu();
                }
            });
        });
    });

    ui.add_space(4.0);

    // Compiler-exact syntax-highlighted SpydQL Editor
    let palette_copy = *palette;
    let mut layouter = move |ui: &Ui, text: &str, wrap_width: f32| {
        let job = highlight_spydql(text, &palette_copy, wrap_width);
        ui.fonts(|f| f.layout_job(job))
    };

    egui::Frame::new()
        .fill(palette.bg_canvas)
        .stroke(Stroke::new(1.0_f32, palette.border))
        .corner_radius(egui::CornerRadius::same(8))
        .inner_margin(egui::Margin::same(8))
        .show(ui, |ui| {
            ScrollArea::vertical()
                .id_salt(format!("editor_scroll_{}", tab.id))
                .max_height(180.0)
                .show(ui, |ui| {
                    ui.add(
                        egui::TextEdit::multiline(&mut tab.sql)
                            .id_source(format!("spydql_editor_{}", tab.id))
                            .hint_text("Write SpydQL… e.g. customers | where balance > 5000 | sort balance desc | take 50")
                            .desired_width(f32::INFINITY)
                            .desired_rows(6)
                            .lock_focus(true)
                            .frame(false)
                            .layouter(&mut layouter),
                    );
                });
        });

    tab.update_diagnostic_if_needed();

    // Live syntax diagnostic strip
    ui.horizontal(|ui| {
        if let Some(diag) = &tab.diagnostic {
            if diag.is_ok {
                ui.label(
                    RichText::new("● Valid SpydQL")
                        .size(11.0)
                        .color(palette.success),
                );
            } else {
                ui.label(
                    RichText::new(format!("! {}", diag.message))
                        .size(11.0)
                        .color(palette.warning),
                );
            }
        } else {
            ui.label(
                RichText::new("Ready • Ctrl+Enter to execute • Ctrl+K for Command Palette")
                    .size(11.0)
                    .color(palette.text_muted),
            );
        }

        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if let Some(ms) = tab.elapsed_ms {
                pill_badge(ui, &format!("{ms:.2} ms"), palette.accent);
                if tab.error.is_none() {
                    pill_badge(
                        ui,
                        &format!("{} rows", tab.rows.len()),
                        palette.success,
                    );
                }
            }
        });
    });

    // Optional Parameter Binding Drawer
    if tab.show_params {
        ui.add_space(4.0);
        egui::Frame::new()
            .fill(palette.bg_elevated)
            .stroke(Stroke::new(1.0_f32, palette.border))
            .corner_radius(egui::CornerRadius::same(6))
            .inner_margin(egui::Margin::same(8))
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new("BOUND PARAMETERS")
                            .size(11.0)
                            .strong()
                            .color(palette.purple),
                    );
                    if ui.small_button("+ Add Parameter").clicked() {
                        tab.params.push(QueryParam::default());
                    }
                });
                let mut remove_idx = None;
                for (i, param) in tab.params.iter_mut().enumerate() {
                    ui.horizontal(|ui| {
                        ui.label(
                            RichText::new(format!("${}", i + 1))
                                .font(FontId::monospace(12.0))
                                .color(palette.syn_param),
                        );
                        egui::ComboBox::from_id_salt(format!("param_ty_{}_{i}", tab.id))
                            .width(96.0)
                            .selected_text(param.kind.label())
                            .show_ui(ui, |ui| {
                                for ty in ParamType::ALL {
                                    ui.selectable_value(&mut param.kind, ty, ty.label());
                                }
                            });
                        if param.kind != ParamType::Null {
                            ui.add(
                                egui::TextEdit::singleline(&mut param.raw)
                                    .hint_text("value…")
                                    .desired_width(220.0),
                            );
                        }
                        if ui.small_button("×").clicked() {
                            remove_idx = Some(i);
                        }
                    });
                }
                if let Some(i) = remove_idx {
                    tab.params.remove(i);
                }
            });
    }

    ui.add_space(6.0);

    // Result view mode tabs + quick filter
    ui.horizontal(|ui| {
        ui.selectable_value(
            &mut tab.view_mode,
            ResultViewMode::Grid,
            format!("Grid ({})", tab.rows.len()),
        );
        ui.selectable_value(&mut tab.view_mode, ResultViewMode::Json, "JSON");
        ui.selectable_value(
            &mut tab.view_mode,
            ResultViewMode::Plan,
            format!("Plan ({})", tab.plan_nodes.len()),
        );
        ui.selectable_value(
            &mut tab.view_mode,
            ResultViewMode::Messages,
            if tab.error.is_some() {
                "Messages (Error)"
            } else {
                "Messages & History"
            },
        );

        if tab.view_mode == ResultViewMode::Grid && !tab.rows.is_empty() {
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                ui.add(
                    egui::TextEdit::singleline(&mut tab.row_filter)
                        .hint_text("Quick filter rows…")
                        .desired_width(180.0),
                );
            });
        }
    });
    ui.separator();

    // Result Pane content
    match tab.view_mode {
        ResultViewMode::Grid => render_virtualized_grid(ui, palette, tab),
        ResultViewMode::Json => render_json_view(ui, palette, tab),
        ResultViewMode::Plan => render_plan_view(ui, palette, tab),
        ResultViewMode::Messages => render_messages_and_history(ui, palette, tab, history),
    }

    action
}

fn render_virtualized_grid(ui: &mut Ui, palette: &Palette, tab: &mut QueryTab) {
    if let Some(err) = &tab.error {
        egui::Frame::new()
            .fill(Color32::from_rgba_unmultiplied(251, 113, 133, 22))
            .stroke(Stroke::new(1.0_f32, palette.danger))
            .corner_radius(egui::CornerRadius::same(6))
            .inner_margin(egui::Margin::same(10))
            .show(ui, |ui| {
                ui.label(
                    RichText::new(format!("✖ Query Error: {err}"))
                        .font(FontId::monospace(12.0))
                        .color(palette.danger),
                );
            });
        return;
    }

    if tab.columns.is_empty() {
        ui.add_space(24.0);
        ui.vertical_centered(|ui| {
            if let Some(msg) = &tab.message {
                ui.label(RichText::new(msg).color(palette.success).strong());
            } else if tab.affected > 0 {
                ui.label(
                    RichText::new(format!("✓ {} row(s) affected.", tab.affected))
                        .color(palette.success)
                        .strong(),
                );
            } else {
                ui.label(
                    RichText::new("Run a SpydQL query to see results here.")
                        .color(palette.text_muted),
                );
            }
        });
        return;
    }

    // Build filtered + sorted index projection without cloning rows.
    let needle = tab.row_filter.trim().to_ascii_lowercase();
    let mut visible_indices: Vec<usize> = (0..tab.rows.len())
        .filter(|&r_idx| {
            if needle.is_empty() {
                return true;
            }
            tab.rows[r_idx].iter().any(|val| {
                format_cell_compact(val, 128)
                    .to_ascii_lowercase()
                    .contains(&needle)
            })
        })
        .collect();

    if let Some(sort) = tab.sort {
        visible_indices.sort_by(|&a, &b| {
            let va = tab.rows[a].get(sort.col_idx).unwrap_or(&Value::Null);
            let vb = tab.rows[b].get(sort.col_idx).unwrap_or(&Value::Null);
            let ord = compare_values(va, vb);
            if sort.ascending { ord } else { ord.reverse() }
        });
    }

    let col_width = 165.0_f32;
    let row_height = 24.0_f32;
    let row_num_width = 48.0_f32;

    ScrollArea::horizontal()
        .id_salt(format!("grid_hscroll_{}", tab.id))
        .auto_shrink([false, false])
        .show(ui, |ui| {
            // Sticky Header Row
            egui::Frame::new()
                .fill(palette.bg_elevated)
                .stroke(Stroke::new(1.0_f32, palette.border))
                .inner_margin(egui::Margin::symmetric(4, 4))
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.add_sized(
                            [row_num_width, 20.0],
                            egui::Label::new(
                                RichText::new("#")
                                    .font(FontId::monospace(11.0))
                                    .color(palette.text_muted),
                            ),
                        );
                        for (c_idx, col) in tab.columns.iter().enumerate() {
                            let sort_glyph = match tab.sort {
                                Some(s) if s.col_idx == c_idx && s.ascending => " ▲",
                                Some(s) if s.col_idx == c_idx => " ▼",
                                _ => "",
                            };
                            let header_btn = ui.add_sized(
                                [col_width, 20.0],
                                egui::Button::new(
                                    RichText::new(format!("{}{sort_glyph}", col.name))
                                        .font(FontId::monospace(11.5))
                                        .strong()
                                        .color(palette.text_primary),
                                )
                                .frame(false),
                            );
                            if header_btn
                                .on_hover_text(format!("Type: {}\nClick to sort", col.data_type))
                                .clicked()
                            {
                                tab.sort = match tab.sort {
                                    Some(s) if s.col_idx == c_idx => Some(SortState {
                                        col_idx: c_idx,
                                        ascending: !s.ascending,
                                    }),
                                    _ => Some(SortState {
                                        col_idx: c_idx,
                                        ascending: true,
                                    }),
                                };
                            }
                        }
                    });
                });

            // Virtualized Body Rows (constant-time rendering even at 100k+ rows)
            ScrollArea::vertical()
                .id_salt(format!("grid_vscroll_{}", tab.id))
                .auto_shrink([false, false])
                .show_rows(ui, row_height, visible_indices.len(), |ui, row_range| {
                    for display_pos in row_range {
                        let real_row_idx = visible_indices[display_pos];
                        let row = &tab.rows[real_row_idx];
                        let is_even = display_pos % 2 == 0;
                        let bg = if is_even {
                            palette.bg_canvas
                        } else {
                            palette.bg_panel
                        };

                        egui::Frame::new()
                            .fill(bg)
                            .inner_margin(egui::Margin::symmetric(4, 2))
                            .show(ui, |ui| {
                                ui.horizontal(|ui| {
                                    ui.add_sized(
                                        [row_num_width, row_height - 4.0],
                                        egui::Label::new(
                                            RichText::new((real_row_idx + 1).to_string())
                                                .font(FontId::monospace(11.0))
                                                .color(palette.text_muted),
                                        ),
                                    );
                                    for (c_idx, val) in row.iter().enumerate() {
                                        let is_selected = tab.selection
                                            == Some(CellSelection {
                                                row_idx: real_row_idx,
                                                col_idx: c_idx,
                                            });
                                        let text = format_cell_compact(val, 28);
                                        let color = color_for_value(val, palette);
                                        let mut rich = RichText::new(text)
                                            .font(FontId::monospace(11.5))
                                            .color(color);
                                        if matches!(val, Value::Null) {
                                            rich = rich.italics();
                                        }
                                        let cell = ui.add_sized(
                                            [col_width, row_height - 4.0],
                                            egui::SelectableLabel::new(is_selected, rich),
                                        );
                                        if cell.clicked() {
                                            tab.selection = Some(CellSelection {
                                                row_idx: real_row_idx,
                                                col_idx: c_idx,
                                            });
                                        }
                                    }
                                });
                            });
                    }
                });
        });
}

fn color_for_value(val: &Value, p: &Palette) -> Color32 {
    match value_kind(val) {
        ValueKind::Null => p.text_muted,
        ValueKind::Bool => p.warning,
        ValueKind::Number => p.accent,
        ValueKind::Text => p.text_primary,
        ValueKind::Temporal => p.teal,
        ValueKind::Json => p.success,
        ValueKind::Vector => p.purple,
        ValueKind::Geo => p.teal,
        ValueKind::Binary => p.text_secondary,
        ValueKind::Network => p.accent,
        ValueKind::Complex => p.purple,
    }
}

fn render_json_view(ui: &mut Ui, palette: &Palette, tab: &QueryTab) {
    if tab.rows.is_empty() {
        ui.label(RichText::new("No rows to render as JSON.").color(palette.text_muted));
        return;
    }
    let mut buf = Vec::new();
    let preview_rows = &tab.rows[..tab.rows.len().min(500)];
    let mut text = match export_results(&mut buf, &tab.columns, preview_rows, ExportKind::Json) {
        Ok(()) => String::from_utf8_lossy(&buf).into_owned(),
        Err(err) => err,
    };

    ui.horizontal(|ui| {
        if ui.small_button("Copy JSON").clicked() {
            ui.ctx().copy_text(text.clone());
        }
        if tab.rows.len() > 500 {
            ui.label(
                RichText::new(format!(
                    "Showing first 500 of {} rows (use Export JSON for full set)",
                    tab.rows.len()
                ))
                .size(11.0)
                .color(palette.text_muted),
            );
        }
    });

    ScrollArea::vertical()
        .auto_shrink([false, false])
        .show(ui, |ui| {
            ui.add(
                egui::TextEdit::multiline(&mut text)
                    .font(FontId::monospace(12.0))
                    .desired_width(f32::INFINITY),
            );
        });
}

fn render_plan_view(ui: &mut Ui, palette: &Palette, tab: &QueryTab) {
    if tab.plan_nodes.is_empty() {
        ui.add_space(20.0);
        ui.vertical_centered(|ui| {
            ui.label(
                RichText::new("Click 'Explain' or 'Explain Analyze' to inspect the physical execution plan.")
                    .color(palette.text_muted),
            );
        });
        return;
    }

    ScrollArea::vertical()
        .auto_shrink([false, false])
        .show(ui, |ui| {
            for node in &tab.plan_nodes {
                let badge_color = match node.kind {
                    OperatorKind::IndexScan => palette.success,
                    OperatorKind::Columnar => palette.purple,
                    OperatorKind::Join => palette.warning,
                    OperatorKind::Estimate => palette.teal,
                    OperatorKind::Filter | OperatorKind::Sort | OperatorKind::Window => {
                        palette.accent
                    }
                    OperatorKind::Scan => palette.danger,
                    _ => palette.text_secondary,
                };

                ui.horizontal(|ui| {
                    ui.add_space((node.depth as f32) * 20.0);
                    egui::Frame::new()
                        .fill(palette.bg_elevated)
                        .stroke(Stroke::new(1.0_f32, palette.border))
                        .corner_radius(egui::CornerRadius::same(6))
                        .inner_margin(egui::Margin::symmetric(10, 6))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                pill_badge(ui, node.kind.label(), badge_color);
                                ui.label(
                                    RichText::new(&node.headline)
                                        .font(FontId::monospace(12.0))
                                        .color(palette.text_primary),
                                );
                            });
                        });
                });
                ui.add_space(4.0);
            }
        });
}

fn render_messages_and_history(
    ui: &mut Ui,
    palette: &Palette,
    tab: &mut QueryTab,
    history: &[HistoryEntry],
) {
    ScrollArea::vertical()
        .auto_shrink([false, false])
        .show(ui, |ui| {
            if let Some(err) = &tab.error {
                ui.label(
                    RichText::new(format!("✖ Error: {err}"))
                        .font(FontId::monospace(12.0))
                        .color(palette.danger),
                );
            } else if let Some(msg) = &tab.message {
                ui.label(
                    RichText::new(format!("✓ {msg}"))
                        .font(FontId::monospace(12.0))
                        .color(palette.success),
                );
            } else if let Some(ms) = tab.elapsed_ms {
                ui.label(
                    RichText::new(format!(
                        "✓ Statement completed in {ms:.2} ms ({} rows returned, {} affected).",
                        tab.rows.len(),
                        tab.affected
                    ))
                    .font(FontId::monospace(12.0))
                    .color(palette.success),
                );
            }

            ui.add_space(12.0);
            ui.separator();
            ui.label(
                RichText::new("RECENT QUERY HISTORY")
                    .size(11.0)
                    .strong()
                    .color(palette.text_muted),
            );
            ui.add_space(4.0);

            for entry in history.iter().rev().take(40) {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(&entry.timestamp)
                            .font(FontId::monospace(10.5))
                            .color(palette.text_muted),
                    );
                    if entry.error.is_some() {
                        pill_badge(ui, "ERR", palette.danger);
                    } else {
                        pill_badge(ui, &format!("{:.1}ms", entry.elapsed_ms), palette.success);
                    }
                    let preview = entry.sql.replace('\n', " ");
                    if ui
                        .selectable_label(
                            false,
                            RichText::new(preview)
                                .font(FontId::monospace(11.5))
                                .color(palette.text_primary),
                        )
                        .on_hover_text("Click to load into active editor")
                        .clicked()
                    {
                        tab.sql = entry.sql.clone();
                    }
                });
            }
        });
}
