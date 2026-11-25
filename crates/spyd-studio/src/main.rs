//! Native Linux entrypoint for SpydStudio.

use std::path::PathBuf;

use spyd_studio::app::StudioApp;

fn main() -> eframe::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let auto_demo = args.iter().any(|a| a == "--demo" || a == "--sandbox");
    let start_telemetry = args.iter().any(|a| a == "--telemetry");
    let screenshot_path = args
        .windows(2)
        .find(|w| w[0] == "--screenshot")
        .map(|w| PathBuf::from(&w[1]));

    let native_options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("SpydStudio — SpydDB Native Workbench")
            .with_inner_size([1440.0, 900.0])
            .with_min_inner_size([960.0, 620.0]),
        ..Default::default()
    };

    eframe::run_native(
        "SpydStudio",
        native_options,
        Box::new(move |cc| {
            Ok(Box::new(StudioApp::new(
                cc,
                auto_demo,
                start_telemetry,
                screenshot_path,
            )))
        }),
    )
}
