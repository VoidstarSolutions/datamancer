//! The desktop data board's Tauri shell.
//!
//! A thin glue over `datamancer-desktop-core`: it starts the core crate's
//! driver, forwards its output to the `board` window as events, and forwards
//! the page's commands to it.

#![forbid(unsafe_code)]

mod commands;

use datamancer_desktop_core::daemon::AppConnector;
use datamancer_desktop_core::driver::{DriverConfig, driver};
use datamancer_desktop_core::settings::{
    self, Settings, settings_path, stale_after_or_default, views_path,
};
use tauri::Manager;

pub use commands::{ROWS_EVENT, STATUS_EVENT, TauriPaint};

/// Lists the commands once, for both [`COMMANDS`] and the handler.
macro_rules! command_list {
    ($($command:ident),+ $(,)?) => {
        /// The name of every command the page may invoke.
        pub const COMMANDS: &[&str] = &[$(stringify!($command)),+];

        /// The handler that serves those commands.
        fn handler() -> impl Fn(tauri::ipc::Invoke) -> bool + Send + Sync + 'static {
            tauri::generate_handler![$(commands::$command),+]
        }
    };
}

command_list!(
    status_state,
    rows_state,
    add_symbol,
    remove_symbol,
    retry_connection,
    clear_notices,
);

/// Builds the app with its `board` window and runs it until the window closes.
///
/// # Panics
///
/// Panics if the webview cannot be started.
pub fn run() {
    let settings_file = settings_path();
    // The stale limit is fixed for the run; the connector reads the rest of
    // the settings again at each connect.
    let loaded = settings_file
        .as_deref()
        .map_or_else(|| Ok(Settings::default()), settings::load);
    let stale_after = stale_after_or_default(&loaded);
    tauri::Builder::default()
        .setup(move |app| {
            let (run, handle) = driver(
                AppConnector::new(settings_file),
                TauriPaint(app.handle().clone()),
                DriverConfig::new(stale_after, views_path()),
            );
            app.manage(handle);
            tauri::async_runtime::spawn(run);
            Ok(())
        })
        .invoke_handler(handler())
        .run(tauri::generate_context!())
        .expect("the desktop app failed to start");
}
