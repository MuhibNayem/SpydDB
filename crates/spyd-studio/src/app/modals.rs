//! Modal dialogs: Connection Manager, Collection Creator Wizard, and Command Palette (Ctrl+K).

use std::path::PathBuf;

use egui::{Context, FontId, RichText, ScrollArea, Stroke, Window};

use crate::backend::SchemaSnapshot;
use crate::profile::{ConnectionProfile, ConnectionTarget, Environment, WireAuth};
use crate::snippets::{COMMON_TYPES, CollectionDraft, FieldDraft, SNIPPETS};
use crate::theme::{Palette, pill_badge};

/// Actions returned from modals.
#[derive(Debug, Clone)]
pub enum ModalAction {
    ConnectProfile(ConnectionProfile),
    SaveProfiles,
    ExecuteDdl(String),
    RunQueryInNewTab { title: String, sql: String },
    OpenDashboard,
    SeedDemoData,
}

/// Render the Connection Manager modal.
pub fn render_connection_modal(
    ctx: &Context,
    palette: &Palette,
    open: &mut bool,
    profiles: &mut Vec<ConnectionProfile>,
    selected_idx: &mut usize,
) -> Option<ModalAction> {
    if !*open {
        return None;
    }

    let mut action = None;
    let mut keep_open = *open;

    Window::new("Connection Manager")
        .open(&mut keep_open)
        .resizable(true)
        .default_width(720.0)
        .default_height(460.0)
        .show(ctx, |ui| {
            ui.columns(2, |cols| {
                // Left: Saved profiles list
                cols[0].horizontal(|ui| {
                    ui.label(
                        RichText::new("SAVED PROFILES")
                            .size(11.0)
                            .strong()
                            .color(palette.text_muted),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.small_button("+ SpydWire").clicked() {
                            profiles.push(ConnectionProfile::new_spydwire(
                                "New SpydWire Server",
                                "127.0.0.1",
                                5433,
                            ));
                            *selected_idx = profiles.len() - 1;
                            action = Some(ModalAction::SaveProfiles);
                        }
                        if ui.small_button("+ Embedded").clicked() {
                            profiles.push(ConnectionProfile::new_embedded(
                                "New Embedded Store",
                                crate::profile::default_sandbox_dir(),
                            ));
                            *selected_idx = profiles.len() - 1;
                            action = Some(ModalAction::SaveProfiles);
                        }
                    });
                });
                cols[0].separator();

                ScrollArea::vertical()
                    .max_height(340.0)
                    .show(&mut cols[0], |ui| {
                        let mut remove_idx = None;
                        for (idx, prof) in profiles.iter().enumerate() {
                            let is_sel = idx == *selected_idx;
                            egui::Frame::new()
                                .fill(if is_sel {
                                    palette.bg_selected
                                } else {
                                    palette.bg_elevated
                                })
                                .stroke(Stroke::new(
                                    1.0_f32,
                                    if is_sel {
                                        palette.accent
                                    } else {
                                        palette.border_subtle
                                    },
                                ))
                                .corner_radius(egui::CornerRadius::same(6))
                                .inner_margin(egui::Margin::same(8))
                                .show(ui, |ui| {
                                    ui.horizontal(|ui| {
                                        let env_color = match prof.environment {
                                            Environment::Local => palette.teal,
                                            Environment::Development => palette.accent,
                                            Environment::Staging => palette.warning,
                                            Environment::Production => palette.danger,
                                        };
                                        pill_badge(ui, prof.environment.label(), env_color);
                                        if ui
                                            .selectable_label(
                                                is_sel,
                                                RichText::new(&prof.name).strong(),
                                            )
                                            .clicked()
                                        {
                                            *selected_idx = idx;
                                        }
                                        ui.with_layout(
                                            egui::Layout::right_to_left(egui::Align::Center),
                                            |ui| {
                                                if profiles.len() > 1
                                                    && ui.small_button("🗑").clicked()
                                                {
                                                    remove_idx = Some(idx);
                                                }
                                            },
                                        );
                                    });
                                    ui.label(
                                        RichText::new(prof.summary())
                                            .font(FontId::monospace(10.5))
                                            .color(palette.text_muted),
                                    );
                                });
                            ui.add_space(4.0);
                        }
                        if let Some(i) = remove_idx {
                            profiles.remove(i);
                            *selected_idx = (*selected_idx).min(profiles.len().saturating_sub(1));
                            action = Some(ModalAction::SaveProfiles);
                        }
                    });

                // Right: Selected profile editor
                if let Some(prof) = profiles.get_mut(*selected_idx) {
                    cols[1].label(
                        RichText::new("PROFILE CONFIGURATION")
                            .size(11.0)
                            .strong()
                            .color(palette.text_muted),
                    );
                    cols[1].separator();

                    cols[1].horizontal(|ui| {
                        ui.label("Name:");
                        ui.text_edit_singleline(&mut prof.name);
                    });

                    cols[1].horizontal(|ui| {
                        ui.label("Environment:");
                        egui::ComboBox::from_id_salt("prof_env")
                            .selected_text(prof.environment.label())
                            .show_ui(ui, |ui| {
                                ui.selectable_value(
                                    &mut prof.environment,
                                    Environment::Local,
                                    "LOCAL",
                                );
                                ui.selectable_value(
                                    &mut prof.environment,
                                    Environment::Development,
                                    "DEV",
                                );
                                ui.selectable_value(
                                    &mut prof.environment,
                                    Environment::Staging,
                                    "STAGE",
                                );
                                ui.selectable_value(
                                    &mut prof.environment,
                                    Environment::Production,
                                    "PROD",
                                );
                            });
                    });

                    cols[1].add_space(6.0);

                    match &mut prof.target {
                        ConnectionTarget::Embedded {
                            data_dir,
                            read_only,
                            encryption_key_path,
                        } => {
                            let mut path_str = data_dir.display().to_string();
                            cols[1].label("Data Directory:");
                            cols[1].horizontal(|ui| {
                                if ui.text_edit_singleline(&mut path_str).changed() {
                                    *data_dir = PathBuf::from(&path_str);
                                }
                                if ui.button("Browse…").clicked()
                                    && let Some(dir) = crate::file_dialog::pick_folder(
                                        "Select SpydDB Data Directory",
                                    )
                                {
                                    *data_dir = dir;
                                }
                            });
                            cols[1].checkbox(read_only, "Open in read-only mode (shared lock)");

                            let mut key_str = encryption_key_path
                                .as_ref()
                                .map(|p| p.display().to_string())
                                .unwrap_or_default();
                            cols[1].label("Storage Encryption Key (optional):");
                            if cols[1].text_edit_singleline(&mut key_str).changed() {
                                *encryption_key_path = if key_str.trim().is_empty() {
                                    None
                                } else {
                                    Some(PathBuf::from(key_str.trim()))
                                };
                            }
                        }
                        ConnectionTarget::SpydWire {
                            host,
                            port,
                            auth,
                            tls_ca_path,
                            tls_server_name,
                            timeout_secs,
                        } => {
                            cols[1].horizontal(|ui| {
                                ui.label("Host:");
                                ui.add(egui::TextEdit::singleline(host).desired_width(170.0));
                                ui.label("Port:");
                                ui.add(egui::DragValue::new(port).range(1..=65535));
                            });

                            let is_token = matches!(auth, WireAuth::Token { .. });
                            cols[1].horizontal(|ui| {
                                ui.label("Auth:");
                                if ui.selectable_label(is_token, "Bearer Token").clicked()
                                    && !is_token
                                {
                                    *auth = WireAuth::Token {
                                        token: "$SPYD_TOKEN".to_owned(),
                                    };
                                }
                                if ui.selectable_label(!is_token, "User + Password").clicked()
                                    && is_token
                                {
                                    *auth = WireAuth::Password {
                                        user: "admin".to_owned(),
                                        password: String::new(),
                                    };
                                }
                            });

                            match auth {
                                WireAuth::Token { token } => {
                                    cols[1].label("Token (or $ENV_VAR):");
                                    let hide_secret = !token.starts_with('$');
                                    cols[1].add(
                                        egui::TextEdit::singleline(token).password(hide_secret),
                                    );
                                }
                                WireAuth::Password { user, password } => {
                                    cols[1].horizontal(|ui| {
                                        ui.label("User:");
                                        ui.text_edit_singleline(user);
                                    });
                                    cols[1].horizontal(|ui| {
                                        ui.label("Pass:");
                                        ui.add(egui::TextEdit::singleline(password).password(true));
                                    });
                                }
                            }

                            cols[1].add_space(6.0);
                            let mut ca_str = tls_ca_path
                                .as_ref()
                                .map(|p| p.display().to_string())
                                .unwrap_or_default();
                            cols[1].label("TLS CA Certificate (PEM, optional):");
                            cols[1].horizontal(|ui| {
                                if ui.text_edit_singleline(&mut ca_str).changed() {
                                    *tls_ca_path = if ca_str.trim().is_empty() {
                                        None
                                    } else {
                                        Some(PathBuf::from(ca_str.trim()))
                                    };
                                }
                                if ui.button("…").clicked()
                                    && let Some(file) =
                                        crate::file_dialog::pick_file("Select TLS CA Certificate")
                                {
                                    *tls_ca_path = Some(file);
                                }
                            });

                            let mut sni_str = tls_server_name.clone().unwrap_or_default();
                            cols[1].label("TLS Server Name (SNI):");
                            if cols[1].text_edit_singleline(&mut sni_str).changed() {
                                *tls_server_name = if sni_str.trim().is_empty() {
                                    None
                                } else {
                                    Some(sni_str.trim().to_owned())
                                };
                            }

                            cols[1].horizontal(|ui| {
                                ui.label("Timeout (s):");
                                ui.add(egui::DragValue::new(timeout_secs).range(1..=300));
                            });
                        }
                    }

                    cols[1].add_space(12.0);
                    if let Err(err) = prof.validate() {
                        cols[1].label(
                            RichText::new(format!("⚠ {err}"))
                                .color(palette.warning)
                                .size(11.5),
                        );
                    }

                    cols[1].horizontal(|ui| {
                        if ui.button("Save Profiles").clicked() {
                            action = Some(ModalAction::SaveProfiles);
                        }
                        if ui
                            .add_enabled(
                                prof.validate().is_ok(),
                                egui::Button::new(
                                    RichText::new("⚡ Connect").strong().color(palette.success),
                                ),
                            )
                            .clicked()
                        {
                            action = Some(ModalAction::ConnectProfile(prof.clone()));
                        }
                    });
                }
            });
        });

    *open = keep_open;
    if matches!(action, Some(ModalAction::ConnectProfile(_))) {
        *open = false;
    }
    action
}

/// Render the Visual Collection Creator Wizard with live SpydQL DDL preview.
pub fn render_collection_wizard(
    ctx: &Context,
    palette: &Palette,
    open: &mut bool,
    draft: &mut CollectionDraft,
) -> Option<ModalAction> {
    if !*open {
        return None;
    }

    let mut action = None;
    let mut keep_open = *open;

    Window::new("Create Collection Wizard")
        .open(&mut keep_open)
        .resizable(true)
        .default_width(660.0)
        .show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.label("Schema:");
                ui.add(egui::TextEdit::singleline(&mut draft.schema).desired_width(110.0));
                ui.label("Collection:");
                ui.add(egui::TextEdit::singleline(&mut draft.name).desired_width(180.0));
                ui.checkbox(&mut draft.columnar, "Columnar Store");
                ui.checkbox(&mut draft.schemaless, "Schemaless JSON");
            });

            ui.separator();
            ui.horizontal(|ui| {
                ui.label(
                    RichText::new("FIELDS")
                        .size(11.0)
                        .strong()
                        .color(palette.text_muted),
                );
                if ui.small_button("+ Add Field").clicked() {
                    draft.fields.push(FieldDraft::default());
                }
            });

            let mut remove_idx = None;
            let can_remove = draft.fields.len() > 1;
            ScrollArea::vertical().max_height(200.0).show(ui, |ui| {
                for (idx, field) in draft.fields.iter_mut().enumerate() {
                    ui.horizontal(|ui| {
                        ui.add(
                            egui::TextEdit::singleline(&mut field.name)
                                .hint_text("field_name")
                                .desired_width(130.0),
                        );
                        egui::ComboBox::from_id_salt(format!("wiz_ty_{idx}"))
                            .width(120.0)
                            .selected_text(&field.data_type)
                            .show_ui(ui, |ui| {
                                for ty in COMMON_TYPES {
                                    ui.selectable_value(
                                        &mut field.data_type,
                                        (*ty).to_owned(),
                                        *ty,
                                    );
                                }
                            });
                        ui.checkbox(&mut field.primary, "PK");
                        ui.checkbox(&mut field.not_null, "Not Null");
                        ui.checkbox(&mut field.auto_increment, "AutoInc");
                        ui.checkbox(&mut field.encrypted, "Encrypted");
                        if can_remove && ui.small_button("×").clicked() {
                            remove_idx = Some(idx);
                        }
                    });
                }
            });
            if let Some(i) = remove_idx {
                draft.fields.remove(i);
            }

            ui.add_space(8.0);
            ui.label(
                RichText::new("GENERATED SPYDQL DDL")
                    .size(11.0)
                    .strong()
                    .color(palette.text_muted),
            );

            match draft.to_ddl() {
                Ok(mut ddl) => {
                    ui.add(
                        egui::TextEdit::multiline(&mut ddl)
                            .font(FontId::monospace(12.0))
                            .desired_width(f32::INFINITY)
                            .desired_rows(5),
                    );
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        if ui
                            .button(
                                RichText::new("✓ Create Collection")
                                    .strong()
                                    .color(palette.success),
                            )
                            .clicked()
                        {
                            action = Some(ModalAction::ExecuteDdl(ddl));
                        }
                    });
                }
                Err(err) => {
                    ui.label(RichText::new(format!("⚠ {err}")).color(palette.warning));
                }
            }
        });

    *open = keep_open;
    if action.is_some() {
        *open = false;
    }
    action
}

/// Render the global Command Palette (`Ctrl+K`).
pub fn render_command_palette(
    ctx: &Context,
    palette: &Palette,
    open: &mut bool,
    query: &mut String,
    schema: &SchemaSnapshot,
) -> Option<ModalAction> {
    if !*open {
        return None;
    }

    let mut action = None;
    let mut keep_open = *open;

    Window::new("Command Palette")
        .title_bar(false)
        .collapsible(false)
        .resizable(false)
        .anchor(egui::Align2::CENTER_TOP, [0.0, 64.0])
        .fixed_size([520.0, 380.0])
        .show(ctx, |ui| {
            let input = ui.add(
                egui::TextEdit::singleline(query)
                    .hint_text("Jump to collection, snippet, or action… (Esc to close)")
                    .font(FontId::proportional(15.0))
                    .desired_width(f32::INFINITY),
            );
            input.request_focus();

            if ui.input(|i| i.key_pressed(egui::Key::Escape)) {
                keep_open = false;
            }

            ui.separator();
            let needle = query.trim().to_ascii_lowercase();

            ScrollArea::vertical().max_height(320.0).show(ui, |ui| {
                // Quick actions
                if (needle.is_empty() || "telemetry dashboard metrics".contains(&needle))
                    && ui
                        .selectable_label(false, "Open Live Telemetry Dashboard")
                        .clicked()
                {
                    action = Some(ModalAction::OpenDashboard);
                    keep_open = false;
                }
                if (needle.is_empty() || "seed demo sample database".contains(&needle))
                    && ui
                        .selectable_label(false, "Seed Demo Multi-Model Collections")
                        .clicked()
                {
                    action = Some(ModalAction::SeedDemoData);
                    keep_open = false;
                }

                // Collections
                for col in &schema.collections {
                    if needle.is_empty() || col.name.to_ascii_lowercase().contains(&needle) {
                        ui.horizontal(|ui| {
                            pill_badge(ui, "COL", palette.accent);
                            if ui
                                .selectable_label(
                                    false,
                                    RichText::new(format!("Browse {}", col.name))
                                        .font(FontId::monospace(12.5)),
                                )
                                .clicked()
                            {
                                action = Some(ModalAction::RunQueryInNewTab {
                                    title: format!("Browse: {}", col.name),
                                    sql: format!("{} | take 200", col.name),
                                });
                                keep_open = false;
                            }
                        });
                    }
                }

                // Snippets
                for snip in SNIPPETS {
                    if needle.is_empty()
                        || snip.title.to_ascii_lowercase().contains(&needle)
                        || snip.category.to_ascii_lowercase().contains(&needle)
                    {
                        ui.horizontal(|ui| {
                            pill_badge(ui, snip.category, palette.purple);
                            if ui.selectable_label(false, snip.title).clicked() {
                                action = Some(ModalAction::RunQueryInNewTab {
                                    title: snip.title.to_owned(),
                                    sql: snip.query.to_owned(),
                                });
                                keep_open = false;
                            }
                        });
                    }
                }
            });
        });

    *open = keep_open;
    action
}
