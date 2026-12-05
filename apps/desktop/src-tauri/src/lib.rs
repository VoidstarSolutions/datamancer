//! The desktop data board's Tauri shell.

#![forbid(unsafe_code)]

/// Builds the app with its `board` window and runs it until the window closes.
///
/// # Panics
///
/// Panics if the webview cannot be started.
pub fn run() {
    tauri::Builder::default()
        .run(tauri::generate_context!())
        .expect("the desktop app failed to start");
}
