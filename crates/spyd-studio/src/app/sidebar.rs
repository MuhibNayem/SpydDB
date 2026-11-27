//! Left Object Explorer sidebar: schemas, collections, fields, indexes, views, and catalog stats.

use egui::{Color32, FontId, RichText, ScrollArea, Ui};

use crate::backend::SchemaSnapshot;
use crate::theme::{Palette, pill_badge};

/// Actions triggered by clicking items in the Object Explorer.
#[derive(Debug, Clone)]
pub enum SidebarAction {
    RefreshSchema,
    OpenNewCollectionWizard,
    SeedDemoData,
    RunQueryInNewTab { title: String, sql: String },
    InsertTextIntoEditor(String),
}

/// Render the Object Explorer sidebar and return any user action.
pub fn render_sidebar(
    ui: &mut Ui,
    palette: &Palette,
    connected: bool,
    schema: &SchemaSnapshot,
    filter: &mut String,
) -> Option<SidebarAction> {
    let mut action = None;

    ui.horizontal(|ui| {
        ui.label(
            RichText::new("EXPLORER")
                .size(11.0)
                .strong()
                .color(palette.text_muted),
        );
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            if connected {
                if ui
                    .small_button("↻")
                    .on_hover_text("Refresh schema & catalog")
                    .clicked()
                {
                    action = Some(SidebarAction::RefreshSchema);
                }
                if ui
                    .small_button("+")
                    .on_hover_text("Create new collection (Wizard)")
                    .clicked()
                {
                    action = Some(SidebarAction::OpenNewCollectionWizard);
                }
            }
        });
    });

    ui.add_space(4.0);

    if !connected {
        ui.add_space(16.0);
        ui.vertical_centered(|ui| {
            ui.label(
                RichText::new("No active connection")
                    .color(palette.text_secondary)
                    .strong(),
            );
            ui.add_space(4.0);
            ui.label(
                RichText::new("Open the Connection Manager or launch the Local Sandbox to explore collections.")
                    .size(11.5)
                    .color(palette.text_muted),
            );
        });
        return action;
    }

    // Filter input
    ui.add(
        egui::TextEdit::singleline(filter)
            .hint_text("Filter collections, indexes…")
            .desired_width(f32::INFINITY),
    );
    ui.add_space(6.0);

    let needle = filter.trim().to_ascii_lowercase();

    ScrollArea::vertical()
        .auto_shrink([false, false])
        .show(ui, |ui| {
            // Collections
            let matching_cols: Vec<_> = schema
                .collections
                .iter()
                .filter(|c| {
                    needle.is_empty()
                        || c.name.to_ascii_lowercase().contains(&needle)
                        || c.schema.to_ascii_lowercase().contains(&needle)
                })
                .collect();

            egui::CollapsingHeader::new(
                RichText::new(format!("Collections ({})", matching_cols.len()))
                    .strong()
                    .color(palette.text_primary),
            )
            .default_open(true)
            .show(ui, |ui| {
                if matching_cols.is_empty() {
                    ui.label(
                        RichText::new("No collections yet.")
                            .size(11.5)
                            .color(palette.text_muted),
                    );
                    if ui.button("✨ Seed Demo Multi-Model DB").clicked() {
                        action = Some(SidebarAction::SeedDemoData);
                    }
                }

                for col in matching_cols {
                    let qualified = if col.schema == "public" {
                        col.name.clone()
                    } else {
                        format!("{}.{}", col.schema, col.name)
                    };

                    let header_id = ui.make_persistent_id(format!("col_{qualified}"));
                    egui::collapsing_header::CollapsingState::load_with_default_open(
                        ui.ctx(),
                        header_id,
                        false,
                    )
                    .show_header(ui, |ui| {
                        ui.horizontal(|ui| {
                            let label = ui.selectable_label(
                                false,
                                RichText::new(&qualified)
                                    .font(FontId::monospace(12.5))
                                    .color(palette.text_primary),
                            );
                            if label.double_clicked() {
                                action = Some(SidebarAction::RunQueryInNewTab {
                                    title: format!("Browse: {}", col.name),
                                    sql: format!("{qualified} | take 200"),
                                });
                            }
                            label.context_menu(|ui| {
                                if ui.button("Browse Top 200 Rows").clicked() {
                                    action = Some(SidebarAction::RunQueryInNewTab {
                                        title: format!("Browse: {}", col.name),
                                        sql: format!("{qualified} | take 200"),
                                    });
                                    ui.close_menu();
                                }
                                if ui.button("Count Rows").clicked() {
                                    action = Some(SidebarAction::RunQueryInNewTab {
                                        title: format!("Count: {}", col.name),
                                        sql: format!("{qualified} | count"),
                                    });
                                    ui.close_menu();
                                }
                                if ui.button("Collection Stats").clicked() {
                                    action = Some(SidebarAction::RunQueryInNewTab {
                                        title: format!("Stats: {}", col.name),
                                        sql: format!("system | stats collection {}", col.name),
                                    });
                                    ui.close_menu();
                                }
                                if ui.button("Explain Full Scan").clicked() {
                                    action = Some(SidebarAction::RunQueryInNewTab {
                                        title: format!("Plan: {}", col.name),
                                        sql: format!("explain analyze {qualified} | take 100"),
                                    });
                                    ui.close_menu();
                                }
                                ui.separator();
                                if ui.button("Insert Name into Editor").clicked() {
                                    action = Some(SidebarAction::InsertTextIntoEditor(
                                        qualified.clone(),
                                    ));
                                    ui.close_menu();
                                }
                            });

                            if col.is_columnar {
                                pill_badge(ui, "COL", palette.purple);
                            }
                            ui.label(
                                RichText::new(format!("{}f", col.field_count))
                                    .size(10.5)
                                    .color(palette.text_muted),
                            );
                        });
                    })
                    .body(|ui| {
                        ui.horizontal(|ui| {
                            if ui.small_button("Browse").clicked() {
                                action = Some(SidebarAction::RunQueryInNewTab {
                                    title: format!("Browse: {}", col.name),
                                    sql: format!("{qualified} | take 200"),
                                });
                            }
                            if ui.small_button("Stats").clicked() {
                                action = Some(SidebarAction::RunQueryInNewTab {
                                    title: format!("Stats: {}", col.name),
                                    sql: format!("system | stats collection {}", col.name),
                                });
                            }
                        });

                        if !col.fields.is_empty() {
                            for field in &col.fields {
                                ui.horizontal(|ui| {
                                    let name_color = if field.is_primary {
                                        palette.warning
                                    } else {
                                        palette.text_secondary
                                    };
                                    let resp = ui.selectable_label(
                                        false,
                                        RichText::new(&field.name)
                                            .font(FontId::monospace(11.5))
                                            .color(name_color),
                                    );
                                    if resp.clicked() {
                                        action = Some(SidebarAction::InsertTextIntoEditor(
                                            field.name.clone(),
                                        ));
                                    }
                                    ui.label(
                                        RichText::new(&field.data_type)
                                            .font(FontId::monospace(10.5))
                                            .color(palette.text_muted),
                                    );
                                    if field.is_primary {
                                        pill_badge(ui, "PK", palette.warning);
                                    }
                                    if field.encrypted {
                                        pill_badge(ui, "ENC", palette.danger);
                                    }
                                });
                            }
                        } else {
                            ui.label(
                                RichText::new("Fields introspected on query")
                                    .size(10.5)
                                    .italics()
                                    .color(palette.text_muted),
                            );
                        }
                    });
                }
            });

            ui.add_space(6.0);

            // Indexes
            let matching_indexes: Vec<_> = schema
                .indexes
                .iter()
                .filter(|i| {
                    needle.is_empty()
                        || i.name.to_ascii_lowercase().contains(&needle)
                        || i.collection.to_ascii_lowercase().contains(&needle)
                        || i.kind.to_ascii_lowercase().contains(&needle)
                })
                .collect();

            egui::CollapsingHeader::new(
                RichText::new(format!("Indexes ({})", matching_indexes.len()))
                    .strong()
                    .color(palette.text_primary),
            )
            .default_open(false)
            .show(ui, |ui| {
                for idx in matching_indexes {
                    ui.horizontal(|ui| {
                        let kind_color = match idx.kind.to_ascii_lowercase().as_str() {
                            "hnsw" => palette.purple,
                            "rtree" => palette.teal,
                            "fulltext" => palette.warning,
                            "blind" => palette.danger,
                            _ => palette.accent,
                        };
                        pill_badge(ui, &idx.kind.to_uppercase(), kind_color);
                        ui.label(
                            RichText::new(format!("{}.{}", idx.collection, idx.name))
                                .font(FontId::monospace(11.0))
                                .color(palette.text_secondary),
                        );
                    });
                }
            });

            // Views
            if !schema.views.is_empty() {
                ui.add_space(4.0);
                egui::CollapsingHeader::new(
                    RichText::new(format!("Views ({})", schema.views.len()))
                        .strong()
                        .color(palette.text_primary),
                )
                .default_open(false)
                .show(ui, |ui| {
                    for view in &schema.views {
                        if ui
                            .selectable_label(
                                false,
                                RichText::new(&view.name)
                                    .font(FontId::monospace(11.5))
                                    .color(palette.teal),
                            )
                            .clicked()
                        {
                            action = Some(SidebarAction::RunQueryInNewTab {
                                title: format!("View: {}", view.name),
                                sql: format!("{} | take 200", view.name),
                            });
                        }
                    }
                });
            }

            // Catalog & Security quick summary
            ui.add_space(6.0);
            egui::CollapsingHeader::new(
                RichText::new("Catalog & Security")
                    .strong()
                    .color(palette.text_primary),
            )
            .default_open(false)
            .show(ui, |ui| {
                for (k, v) in &schema.catalog_metrics {
                    metric_row(ui, palette, k, *v, palette.accent);
                }
                for (k, v) in &schema.security_metrics {
                    metric_row(ui, palette, k, *v, palette.success);
                }
            });
        });

    action
}

fn metric_row(ui: &mut Ui, palette: &Palette, key: &str, value: u64, color: Color32) {
    ui.horizontal(|ui| {
        ui.label(RichText::new(key).size(11.0).color(palette.text_secondary));
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            ui.label(
                RichText::new(value.to_string())
                    .font(FontId::monospace(11.0))
                    .color(color),
            );
        });
    });
}
