//! Right-hand Cell & Row Inspector for deep multi-model data inspection.
//!
//! Renders pretty JSON, Vector embedding sparklines + L2 norm, GeoPoint mini-maps,
//! binary hex dumps, and full row key-value cards.

use egui::{FontId, RichText, ScrollArea, Ui, Vec2};
use spyd_core::types::datum::Value;
use spyd_wire::Column;

use crate::format::{format_cell_compact, format_cell_pretty, value_type_badge};
use crate::theme::{Palette, draw_geo_minimap, draw_sparkline, pill_badge};

/// Currently selected cell coordinates inside the active tab's result set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CellSelection {
    pub row_idx: usize,
    pub col_idx: usize,
}

/// Render the right-hand Inspector drawer.
pub fn render_inspector(
    ui: &mut Ui,
    palette: &Palette,
    columns: &[Column],
    rows: &[Vec<Value>],
    selection: Option<CellSelection>,
) {
    ui.horizontal(|ui| {
        ui.label(
            RichText::new("INSPECTOR")
                .size(11.0)
                .strong()
                .color(palette.text_muted),
        );
    });
    ui.separator();

    let Some(sel) = selection else {
        ui.add_space(20.0);
        ui.vertical_centered(|ui| {
            ui.label(
                RichText::new("Select any cell in the result grid")
                    .color(palette.text_secondary),
            );
            ui.add_space(4.0);
            ui.label(
                RichText::new("Inspect JSON documents, vector embeddings, geo coordinates, hex bytes, and full row records.")
                    .size(11.5)
                    .color(palette.text_muted),
            );
        });
        return;
    };

    let Some(row) = rows.get(sel.row_idx) else {
        return;
    };
    let Some(val) = row.get(sel.col_idx) else {
        return;
    };
    let col_name = columns
        .get(sel.col_idx)
        .map(|c| c.name.as_str())
        .unwrap_or("column");

    ScrollArea::vertical()
        .auto_shrink([false, false])
        .show(ui, |ui| {
            // Header
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new(col_name)
                        .font(FontId::monospace(13.0))
                        .strong()
                        .color(palette.text_primary),
                );
                pill_badge(ui, value_type_badge(val), palette.accent);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.small_button("Copy").clicked() {
                        ui.ctx().copy_text(format_cell_pretty(val));
                    }
                });
            });

            ui.label(
                RichText::new(format!(
                    "Row #{} • Column #{}",
                    sel.row_idx + 1,
                    sel.col_idx + 1
                ))
                .size(11.0)
                .color(palette.text_muted),
            );
            ui.add_space(8.0);

            // Specialized visualizers for SpydDB multi-model types
            match val {
                Value::Vector(vec) => {
                    let f64_vals: Vec<f64> = vec.iter().map(|v| f64::from(*v)).collect();
                    let norm: f64 = f64_vals.iter().map(|v| v * v).sum::<f64>().sqrt();
                    ui.horizontal(|ui| {
                        pill_badge(ui, &format!("{} dims", vec.len()), palette.purple);
                        pill_badge(ui, &format!("‖v‖₂ = {norm:.4}"), palette.teal);
                    });
                    ui.add_space(6.0);
                    draw_sparkline(
                        ui,
                        &f64_vals,
                        Vec2::new(ui.available_width().max(180.0), 72.0),
                        palette.purple,
                        palette.bg_canvas,
                        palette.border,
                    );
                    ui.add_space(6.0);
                }
                Value::GeoPoint { lat, lng } => {
                    draw_geo_minimap(
                        ui,
                        palette,
                        *lat,
                        *lng,
                        Vec2::new(ui.available_width().max(180.0), 120.0),
                    );
                    ui.add_space(6.0);
                }
                _ => {}
            }

            // Formatted value box
            let mut pretty = format_cell_pretty(val);
            egui::Frame::new()
                .fill(palette.bg_canvas)
                .stroke(egui::Stroke::new(1.0_f32, palette.border))
                .corner_radius(egui::CornerRadius::same(6))
                .inner_margin(egui::Margin::same(8))
                .show(ui, |ui| {
                    ui.add(
                        egui::TextEdit::multiline(&mut pretty)
                            .font(FontId::monospace(12.0))
                            .desired_width(f32::INFINITY)
                            .desired_rows(8)
                            .interactive(true),
                    );
                });

            ui.add_space(12.0);
            ui.separator();
            ui.add_space(6.0);

            // Complete Row Record Card
            ui.label(
                RichText::new(format!("FULL ROW #{}", sel.row_idx + 1))
                    .size(11.0)
                    .strong()
                    .color(palette.text_muted),
            );
            ui.add_space(6.0);

            egui::Grid::new("row_inspector_kv")
                .num_columns(2)
                .spacing([10.0, 6.0])
                .striped(true)
                .show(ui, |ui| {
                    for (idx, col) in columns.iter().enumerate() {
                        ui.label(
                            RichText::new(&col.name)
                                .font(FontId::monospace(11.5))
                                .color(if idx == sel.col_idx {
                                    palette.accent
                                } else {
                                    palette.text_secondary
                                }),
                        );
                        let cell_text = row
                            .get(idx)
                            .map(|v| format_cell_compact(v, 48))
                            .unwrap_or_else(|| "NULL".to_owned());
                        ui.label(
                            RichText::new(cell_text)
                                .font(FontId::monospace(11.5))
                                .color(palette.text_primary),
                        );
                        ui.end_row();
                    }
                });
        });
}
