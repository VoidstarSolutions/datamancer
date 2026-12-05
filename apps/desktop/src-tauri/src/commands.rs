//! The Tauri side of the board: two events out, state reads and actions in.
//!
//! Nothing here computes; every function forwards to the core crate's driver.

#![expect(
    clippy::needless_pass_by_value,
    reason = "Tauri commands take State by value"
)]

use datamancer_board::{WireDelta, WireRow};
use datamancer_desktop_core::driver::{Command, DriverHandle, InstrumentArg, Paint};
use datamancer_desktop_core::status::StatusView;
use tauri::{AppHandle, Emitter, Manager, State};

/// The event that carries a changed status to the page.
pub const STATUS_EVENT: &str = "status";

/// The event that carries the rows that changed to the page.
pub const ROWS_EVENT: &str = "rows";

/// The window the events go to.
const WINDOW: &str = "board";

/// Paints the driver's output as events to the `board` window.
#[derive(Debug)]
pub struct TauriPaint(pub AppHandle);

impl TauriPaint {
    fn emit<S: serde::Serialize + Clone>(&self, event: &str, payload: &S) {
        if let Err(error) = self.0.emit_to(WINDOW, event, payload) {
            eprintln!("could not emit the {event} event: {error}");
        }
    }
}

impl Paint for TauriPaint {
    fn status(&self, view: &StatusView) {
        self.emit(STATUS_EVENT, view);
    }

    fn rows(&self, delta: &WireDelta) {
        self.emit(ROWS_EVENT, delta);
    }
}

/// The last status painted.
#[tauri::command]
pub fn status_state(driver: State<'_, DriverHandle>) -> StatusView {
    driver.status()
}

/// Every row on the board as of now; empty if the page asks before the
/// driver is running.
#[tauri::command]
pub async fn rows_state(app: AppHandle) -> Vec<WireRow> {
    let Some(driver) = app.try_state::<DriverHandle>() else {
        return Vec::new();
    };
    let driver = driver.inner().clone();
    driver.rows().await
}

/// Adds an instrument to the active view.
#[tauri::command]
pub fn add_symbol(driver: State<'_, DriverHandle>, instrument: InstrumentArg) {
    driver.send(Command::AddSymbol(instrument));
}

/// Removes the instrument with this row key from the active view.
#[tauri::command]
pub fn remove_symbol(driver: State<'_, DriverHandle>, key: String) {
    driver.send(Command::RemoveSymbol(key));
}

/// Tries to connect now instead of waiting.
#[tauri::command]
pub fn retry_connection(driver: State<'_, DriverHandle>) {
    driver.send(Command::RetryNow);
}

/// Clears the notices of the named provider.
#[tauri::command]
pub fn clear_notices(driver: State<'_, DriverHandle>, provider: String) {
    driver.send(Command::ClearNotices(provider));
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use crate::COMMANDS;

    fn fixture_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../src/fixtures/commands.ts")
    }

    fn rendered() -> String {
        let names: Vec<String> = COMMANDS.iter().map(|name| format!("{name:?}")).collect();
        format!("export const COMMANDS = [{}] as const;\n", names.join(", "))
    }

    #[test]
    fn the_command_list_matches_the_page() {
        assert_eq!(
            COMMANDS,
            [
                "status_state",
                "rows_state",
                "add_symbol",
                "remove_symbol",
                "retry_connection",
                "clear_notices",
            ]
        );
        let path = fixture_path();
        if std::env::var_os("UPDATE_FIXTURES").is_some() {
            std::fs::write(&path, rendered()).expect("the fixture can be written");
        }
        let on_disk = std::fs::read_to_string(&path).expect("the fixture exists");
        assert_eq!(on_disk, rendered());
    }
}
