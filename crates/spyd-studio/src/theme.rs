//! Studio color system, typography, and custom visual primitives.

use egui::{Color32, CornerRadius, FontId, Pos2, Rect, Stroke, StrokeKind, Ui, Vec2, Visuals};

/// Theme mode for SpydStudio.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThemeMode {
    Dark,
    Light,
}

/// Semantic color palette used across all Studio panels.
#[derive(Debug, Clone, Copy)]
pub struct Palette {
    pub bg_canvas: Color32,
    pub bg_panel: Color32,
    pub bg_elevated: Color32,
    pub bg_hover: Color32,
    pub bg_selected: Color32,
    pub border: Color32,
    pub border_subtle: Color32,

    pub text_primary: Color32,
    pub text_secondary: Color32,
    pub text_muted: Color32,

    pub accent: Color32,
    pub accent_soft: Color32,
    pub success: Color32,
    pub warning: Color32,
    pub danger: Color32,
    pub purple: Color32,
    pub teal: Color32,

    // Syntax highlighting colors
    pub syn_keyword: Color32,
    pub syn_pipe: Color32,
    pub syn_string: Color32,
    pub syn_number: Color32,
    pub syn_param: Color32,
    pub syn_comment: Color32,
    pub syn_ident: Color32,
    pub syn_operator: Color32,
}

impl Palette {
    pub const DARK: Palette = Palette {
        bg_canvas: Color32::from_rgb(13, 17, 23),
        bg_panel: Color32::from_rgb(19, 25, 34),
        bg_elevated: Color32::from_rgb(26, 34, 48),
        bg_hover: Color32::from_rgb(33, 43, 60),
        bg_selected: Color32::from_rgb(25, 52, 82),
        border: Color32::from_rgb(44, 56, 76),
        border_subtle: Color32::from_rgb(30, 39, 54),

        text_primary: Color32::from_rgb(235, 241, 248),
        text_secondary: Color32::from_rgb(166, 180, 200),
        text_muted: Color32::from_rgb(108, 124, 148),

        accent: Color32::from_rgb(56, 189, 248),
        accent_soft: Color32::from_rgba_premultiplied(56, 189, 248, 28),
        success: Color32::from_rgb(52, 211, 153),
        warning: Color32::from_rgb(251, 191, 36),
        danger: Color32::from_rgb(251, 113, 133),
        purple: Color32::from_rgb(192, 132, 252),
        teal: Color32::from_rgb(45, 212, 191),

        syn_keyword: Color32::from_rgb(125, 211, 252),
        syn_pipe: Color32::from_rgb(244, 114, 182),
        syn_string: Color32::from_rgb(134, 239, 172),
        syn_number: Color32::from_rgb(253, 186, 116),
        syn_param: Color32::from_rgb(216, 180, 254),
        syn_comment: Color32::from_rgb(100, 116, 139),
        syn_ident: Color32::from_rgb(226, 232, 240),
        syn_operator: Color32::from_rgb(148, 163, 184),
    };

    pub const LIGHT: Palette = Palette {
        bg_canvas: Color32::from_rgb(246, 248, 252),
        bg_panel: Color32::from_rgb(255, 255, 255),
        bg_elevated: Color32::from_rgb(239, 243, 249),
        bg_hover: Color32::from_rgb(228, 235, 245),
        bg_selected: Color32::from_rgb(219, 234, 254),
        border: Color32::from_rgb(203, 213, 225),
        border_subtle: Color32::from_rgb(226, 232, 240),

        text_primary: Color32::from_rgb(15, 23, 42),
        text_secondary: Color32::from_rgb(51, 65, 85),
        text_muted: Color32::from_rgb(100, 116, 139),

        accent: Color32::from_rgb(2, 132, 199),
        accent_soft: Color32::from_rgba_premultiplied(2, 132, 199, 24),
        success: Color32::from_rgb(5, 150, 105),
        warning: Color32::from_rgb(217, 119, 6),
        danger: Color32::from_rgb(225, 29, 72),
        purple: Color32::from_rgb(126, 34, 206),
        teal: Color32::from_rgb(13, 148, 136),

        syn_keyword: Color32::from_rgb(3, 105, 161),
        syn_pipe: Color32::from_rgb(190, 24, 93),
        syn_string: Color32::from_rgb(21, 128, 61),
        syn_number: Color32::from_rgb(180, 83, 9),
        syn_param: Color32::from_rgb(126, 34, 206),
        syn_comment: Color32::from_rgb(100, 116, 139),
        syn_ident: Color32::from_rgb(15, 23, 42),
        syn_operator: Color32::from_rgb(71, 85, 105),
    };

    pub fn for_mode(mode: ThemeMode) -> Palette {
        match mode {
            ThemeMode::Dark => Palette::DARK,
            ThemeMode::Light => Palette::LIGHT,
        }
    }
}

/// Apply the Studio theme to an egui context.
pub fn apply_theme(ctx: &egui::Context, mode: ThemeMode) {
    let p = Palette::for_mode(mode);
    let mut visuals = match mode {
        ThemeMode::Dark => Visuals::dark(),
        ThemeMode::Light => Visuals::light(),
    };

    visuals.panel_fill = p.bg_panel;
    visuals.window_fill = p.bg_panel;
    visuals.extreme_bg_color = p.bg_canvas;
    visuals.faint_bg_color = p.bg_elevated;
    visuals.code_bg_color = p.bg_canvas;
    visuals.window_stroke = Stroke::new(1.0_f32, p.border);
    visuals.window_corner_radius = CornerRadius::same(10);

    visuals.selection.bg_fill = p.bg_selected;
    visuals.selection.stroke = Stroke::new(1.0_f32, p.accent);

    visuals.widgets.noninteractive.bg_fill = p.bg_panel;
    visuals.widgets.noninteractive.fg_stroke = Stroke::new(1.0_f32, p.text_primary);
    visuals.widgets.noninteractive.bg_stroke = Stroke::new(1.0_f32, p.border_subtle);

    visuals.widgets.inactive.bg_fill = p.bg_elevated;
    visuals.widgets.inactive.weak_bg_fill = p.bg_elevated;
    visuals.widgets.inactive.fg_stroke = Stroke::new(1.0_f32, p.text_primary);
    visuals.widgets.inactive.bg_stroke = Stroke::new(1.0_f32, p.border);
    visuals.widgets.inactive.corner_radius = CornerRadius::same(6);

    visuals.widgets.hovered.bg_fill = p.bg_hover;
    visuals.widgets.hovered.weak_bg_fill = p.bg_hover;
    visuals.widgets.hovered.fg_stroke = Stroke::new(1.0_f32, p.text_primary);
    visuals.widgets.hovered.bg_stroke = Stroke::new(1.0_f32, p.accent);
    visuals.widgets.hovered.corner_radius = CornerRadius::same(6);

    visuals.widgets.active.bg_fill = p.bg_selected;
    visuals.widgets.active.fg_stroke = Stroke::new(1.0_f32, p.text_primary);
    visuals.widgets.active.bg_stroke = Stroke::new(1.2_f32, p.accent);
    visuals.widgets.active.corner_radius = CornerRadius::same(6);

    ctx.set_visuals(visuals);

    let mut style = (*ctx.style()).clone();
    style.spacing.item_spacing = Vec2::new(8.0, 6.0);
    style.spacing.button_padding = Vec2::new(10.0, 5.0);
    style.spacing.indent = 16.0;
    style.spacing.scroll.bar_width = 8.0;
    ctx.set_style(style);
}

/// Draw a compact rounded badge with text and tinted background.
pub fn pill_badge(ui: &mut Ui, text: &str, color: Color32) {
    let bg = Color32::from_rgba_unmultiplied(color.r(), color.g(), color.b(), 28);
    let border = Color32::from_rgba_unmultiplied(color.r(), color.g(), color.b(), 90);
    egui::Frame::new()
        .fill(bg)
        .stroke(Stroke::new(1.0_f32, border))
        .corner_radius(CornerRadius::same(4))
        .inner_margin(egui::Margin::symmetric(6, 2))
        .show(ui, |ui| {
            ui.label(
                egui::RichText::new(text)
                    .font(FontId::monospace(10.5))
                    .color(color),
            );
        });
}

/// Draw a clean antialiased sparkline chart for live telemetry or vectors.
pub fn draw_sparkline(
    ui: &mut Ui,
    values: &[f64],
    size: Vec2,
    line_color: Color32,
    bg_color: Color32,
    border_color: Color32,
) {
    let (rect, _response) = ui.allocate_exact_size(size, egui::Sense::hover());
    let painter = ui.painter_at(rect);

    painter.rect_filled(rect, CornerRadius::same(6), bg_color);
    painter.rect_stroke(
        rect,
        CornerRadius::same(6),
        Stroke::new(1.0_f32, border_color),
        StrokeKind::Inside,
    );

    if values.is_empty() {
        return;
    }

    let min = values.iter().copied().fold(f64::INFINITY, f64::min);
    let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let span = (max - min).abs().max(1e-9);

    let inner = rect.shrink2(Vec2::new(6.0, 6.0));
    if values.len() == 1 {
        let y = inner.center().y;
        painter.line_segment(
            [Pos2::new(inner.left(), y), Pos2::new(inner.right(), y)],
            Stroke::new(1.6_f32, line_color),
        );
        return;
    }

    let step_x = inner.width() / (values.len() - 1) as f32;
    let mut points = Vec::with_capacity(values.len());
    for (idx, val) in values.iter().enumerate() {
        let norm = ((*val - min) / span) as f32;
        let x = inner.left() + idx as f32 * step_x;
        let y = inner.bottom() - norm * inner.height();
        points.push(Pos2::new(x, y));
    }

    // Subtle baseline
    let baseline =
        Color32::from_rgba_unmultiplied(line_color.r(), line_color.g(), line_color.b(), 35);
    painter.line_segment(
        [
            Pos2::new(inner.left(), inner.bottom()),
            Pos2::new(inner.right(), inner.bottom()),
        ],
        Stroke::new(1.0_f32, baseline),
    );

    painter.add(egui::Shape::line(
        points.clone(),
        Stroke::new(1.8_f32, line_color),
    ));
    if let Some(&last) = points.last() {
        painter.circle_filled(last, 2.8, line_color);
    }
}

/// Draw a KPI metric card with title, value, subtitle, and optional sparkline.
pub fn kpi_card(
    ui: &mut Ui,
    palette: &Palette,
    title: &str,
    value: &str,
    subtitle: &str,
    accent: Color32,
    history: &[f64],
) {
    let card_width = ui.available_width().max(150.0);
    egui::Frame::new()
        .fill(palette.bg_elevated)
        .stroke(Stroke::new(1.0_f32, palette.border))
        .corner_radius(CornerRadius::same(8))
        .inner_margin(egui::Margin::same(12))
        .show(ui, |ui| {
            ui.set_width((card_width - 24.0).max(120.0));
            ui.label(
                egui::RichText::new(title)
                    .size(11.5)
                    .color(palette.text_secondary),
            );
            ui.add_space(4.0);
            ui.label(egui::RichText::new(value).size(21.0).strong().color(accent));
            ui.add_space(2.0);
            ui.label(
                egui::RichText::new(subtitle)
                    .size(10.5)
                    .color(palette.text_muted),
            );
            if !history.is_empty() {
                ui.add_space(6.0);
                draw_sparkline(
                    ui,
                    history,
                    Vec2::new((card_width - 28.0).max(110.0), 34.0),
                    accent,
                    palette.bg_canvas,
                    palette.border_subtle,
                );
            }
        });
}

/// Draw a small WGS-84 world-bounds mini-map highlighting a GeoPoint.
pub fn draw_geo_minimap(ui: &mut Ui, palette: &Palette, lat: f64, lng: f64, size: Vec2) {
    let (rect, _resp) = ui.allocate_exact_size(size, egui::Sense::hover());
    let painter = ui.painter_at(rect);

    painter.rect_filled(rect, CornerRadius::same(6), palette.bg_canvas);
    painter.rect_stroke(
        rect,
        CornerRadius::same(6),
        Stroke::new(1.0_f32, palette.border),
        StrokeKind::Inside,
    );

    // Equator and prime meridian grid
    let mid_x = rect.center().x;
    let mid_y = rect.center().y;
    let grid = Stroke::new(1.0_f32, palette.border_subtle);
    painter.line_segment(
        [
            Pos2::new(rect.left(), mid_y),
            Pos2::new(rect.right(), mid_y),
        ],
        grid,
    );
    painter.line_segment(
        [
            Pos2::new(mid_x, rect.top()),
            Pos2::new(mid_x, rect.bottom()),
        ],
        grid,
    );

    // Plot point
    let nx = ((lng.clamp(-180.0, 180.0) + 180.0) / 360.0) as f32;
    let ny = (1.0 - (lat.clamp(-90.0, 90.0) + 90.0) / 180.0) as f32;
    let pt = Pos2::new(
        rect.left() + nx * rect.width(),
        rect.top() + ny * rect.height(),
    );

    let halo = Color32::from_rgba_unmultiplied(
        palette.accent.r(),
        palette.accent.g(),
        palette.accent.b(),
        60,
    );
    painter.circle_filled(pt, 9.0, halo);
    painter.circle_filled(pt, 4.0, palette.accent);

    // Coordinate label
    painter.text(
        Pos2::new(rect.left() + 6.0, rect.bottom() - 6.0),
        egui::Align2::LEFT_BOTTOM,
        format!("{lat:.4}°, {lng:.4}°"),
        FontId::monospace(10.0),
        palette.text_secondary,
    );
}

/// Draw a horizontal utilization bar (e.g. buffer pool hit rate or page usage).
pub fn draw_meter_bar(ui: &mut Ui, palette: &Palette, fraction: f32, color: Color32, height: f32) {
    let width = ui.available_width().max(80.0);
    let (rect, _) = ui.allocate_exact_size(Vec2::new(width, height), egui::Sense::hover());
    let painter = ui.painter_at(rect);
    painter.rect_filled(rect, CornerRadius::same(3), palette.bg_canvas);
    let fill_w = (rect.width() * fraction.clamp(0.0, 1.0)).max(0.0);
    let fill_rect = Rect::from_min_size(rect.min, Vec2::new(fill_w, rect.height()));
    painter.rect_filled(fill_rect, CornerRadius::same(3), color);
}
