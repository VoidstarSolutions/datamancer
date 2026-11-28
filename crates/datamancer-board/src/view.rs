//! Named views over the board, and the view file that stores them.
//!
//! A [`View`] records which columns to show, how to sort and filter, which
//! brokerages to include and which instruments to watch. The crate only
//! stores sort keys and filters; it never applies them. [`load`] and
//! [`save`] are the only I/O in the crate. [`symbol_change`] is pure and
//! says what to subscribe and unsubscribe when the symbol set changes.

use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use datamancer_core::Instrument;
use serde::{Deserialize, Serialize};

/// The view file format version this crate reads and writes.
pub const VIEW_FILE_VERSION: u32 = 1;

/// One column of a view. The column's position is its position in
/// [`View::columns`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnSpec {
    /// Stable column identifier.
    pub id: String,
    /// Whether the column is shown.
    pub visible: bool,
    /// Width in pixels, or `None` for the default width.
    pub width: Option<u32>,
}

/// One sort key. Keys apply in the order of [`View::sort`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SortKey {
    /// Identifier of the column to sort by.
    pub column: String,
    /// Sort largest first when true.
    pub descending: bool,
}

/// Comparison a [`Filter`] makes between a cell and its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FilterOp {
    /// The cell text contains the value.
    Contains,
    /// The cell equals the value.
    Eq,
    /// The cell is greater than the value.
    Gt,
    /// The cell is greater than or equal to the value.
    Gte,
    /// The cell is less than the value.
    Lt,
    /// The cell is less than or equal to the value.
    Lte,
}

/// One filter on a column. All filters of a view apply together.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Filter {
    /// Identifier of the column to test.
    pub column: String,
    /// The comparison to make.
    pub op: FilterOp,
    /// The value to compare against, as the user typed it.
    pub value: String,
}

/// Which brokerages a view includes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrokerageFilter {
    /// Every brokerage.
    All,
    /// Only the named brokerages.
    Only(Vec<String>),
}

/// A named arrangement of the board.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct View {
    /// The view's name.
    pub name: String,
    /// Columns in display order.
    pub columns: Vec<ColumnSpec>,
    /// Sort keys, most significant first.
    pub sort: Vec<SortKey>,
    /// Filters, all of which apply.
    pub filters: Vec<Filter>,
    /// Which brokerages the view includes.
    pub brokerages: BrokerageFilter,
    /// The instruments the view watches.
    pub symbols: Vec<Instrument>,
}

/// The contents of a view file.
///
/// The file's format version is not part of it: [`load`] checks the version
/// it reads and [`save`] always writes [`VIEW_FILE_VERSION`]. The type has no
/// serde implementation of its own, so a view file is only read and written
/// through those two functions.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewFile {
    /// Name of the active view, if any.
    pub active: Option<String>,
    /// The saved views.
    pub views: Vec<View>,
}

/// A view file as it is read: the version beside the contents, at the top
/// level of the JSON object.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredIn {
    #[expect(dead_code, reason = "read only to require a valid version")]
    version: u32,
    active: Option<String>,
    views: Vec<View>,
}

/// A view file as it is written, in the same shape as [`StoredIn`].
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StoredOut<'a> {
    version: u32,
    active: &'a Option<String>,
    views: &'a [View],
}

/// Why a view file could not be read or written.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ViewError {
    /// Reading, writing or renaming failed.
    #[error("view file {}: {source}", path.display())]
    Io {
        /// The file involved.
        path: PathBuf,
        /// The underlying error.
        source: io::Error,
    },
    /// The file is not a valid view file.
    #[error("view file {} is not valid: {message}", path.display())]
    Parse {
        /// The file involved.
        path: PathBuf,
        /// What the parser reported. A top level that is not a JSON object and
        /// a `version` that is not a JSON integer are reported here.
        message: String,
    },
    /// The file was written by a newer version of the format.
    #[error("view file {} is version {found}, newer than the supported {VIEW_FILE_VERSION}", path.display())]
    NewerVersion {
        /// The file involved.
        path: PathBuf,
        /// The version the file declares.
        found: u64,
    },
}

/// Reads the view file at `path`.
///
/// A missing file is an empty [`ViewFile`]. Unknown
/// fields are ignored. The `version` of a view file is a JSON integer, which
/// is all this crate ever writes. A `version` that is a non-negative integer
/// fitting `u64` and above [`VIEW_FILE_VERSION`] is refused without
/// interpreting the rest of the file. Never writes.
///
/// # Arguments
///
/// * `path` - the view file; it need not exist (see [`ViewFile`] for its
///   contents).
///
/// # Errors
///
/// [`ViewError::Io`] if the file cannot be read. [`ViewError::NewerVersion`]
/// if `version` is such an integer above [`VIEW_FILE_VERSION`].
/// [`ViewError::Parse`] if the file is not a valid view file, including a
/// top level that is not a JSON object (checked before the version) and a
/// `version` that is missing, not a number, negative, written with a fraction
/// or exponent (such as `2.0` or `2e3`), or a literal too large to parse.
pub fn load(path: &Path) -> Result<ViewFile, ViewError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return Ok(ViewFile {
                active: None,
                views: Vec::new(),
            });
        }
        Err(source) => {
            return Err(ViewError::Io {
                path: path.to_owned(),
                source,
            });
        }
    };
    let parse = |e: serde_json::Error| ViewError::Parse {
        path: path.to_owned(),
        message: e.to_string(),
    };
    let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(parse)?;
    if !value.is_object() {
        return Err(ViewError::Parse {
            path: path.to_owned(),
            message: "the top level of a view file must be a JSON object".to_owned(),
        });
    }
    let found = value
        .get("version")
        .and_then(serde_json::Value::as_u64)
        .filter(|&v| v > u64::from(VIEW_FILE_VERSION));
    if let Some(found) = found {
        return Err(ViewError::NewerVersion {
            path: path.to_owned(),
            found,
        });
    }
    let stored: StoredIn = serde_json::from_value(value).map_err(parse)?;
    Ok(ViewFile {
        active: stored.active,
        views: stored.views,
    })
}

/// Writes `file` to `path` as pretty-printed JSON.
///
/// The data goes to `<file name>.tmp` in the same directory, is flushed to
/// disk, and the temporary file then replaces the target by rename. On any
/// failure the temporary file is removed and the target is left as it was.
/// The temporary name is fixed, so one writer per path is assumed. The file
/// is written at [`VIEW_FILE_VERSION`], as a top-level `version` beside
/// `active` and `views`.
///
/// # Arguments
///
/// * `path` - the target file; its directory must exist, and the temporary
///   file is created beside it.
/// * `file` - the [`ViewFile`] to write.
///
/// # Errors
///
/// [`ViewError::Io`] carrying `path` if any step fails, or, before anything
/// is created, with an error of kind [`io::ErrorKind::InvalidInput`] if
/// `path` has no file name (such as `""` or one ending in `..`).
pub fn save(path: &Path, file: &ViewFile) -> Result<(), ViewError> {
    let io_err = |source| ViewError::Io {
        path: path.to_owned(),
        source,
    };
    let current = StoredOut {
        version: VIEW_FILE_VERSION,
        active: &file.active,
        views: &file.views,
    };
    let Some(file_name) = path.file_name() else {
        return Err(io_err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the path has no file name",
        )));
    };
    let mut json = serde_json::to_vec_pretty(&current).map_err(|e| io_err(e.into()))?;
    json.push(b'\n');
    let mut name = file_name.to_owned();
    name.push(".tmp");
    let tmp = path.with_file_name(name);
    let result = File::create(&tmp)
        .and_then(|mut f| {
            f.write_all(&json)?;
            f.sync_all()
        })
        .and_then(|()| std::fs::rename(&tmp, path));
    if let Err(source) = result {
        let _ = std::fs::remove_file(&tmp);
        return Err(io_err(source));
    }
    Ok(())
}

/// What to ask the stream to start and stop when a symbol set changes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SymbolChange {
    /// Instruments in `next` but not in `current`, in `next` order.
    pub subscribe: Vec<Instrument>,
    /// Instruments in `current` but not in `next`, in `current` order.
    pub unsubscribe: Vec<Instrument>,
}

/// Works out what to subscribe and unsubscribe to go from `current` to
/// `next`. Duplicates within either list count once.
///
/// # Arguments
///
/// * `current` - the [`Instrument`]s subscribed now.
/// * `next` - the [`Instrument`]s to have subscribed afterwards; its order
///   is the order of [`SymbolChange::subscribe`].
#[must_use]
pub fn symbol_change(current: &[Instrument], next: &[Instrument]) -> SymbolChange {
    let current_set: HashSet<&Instrument> = current.iter().collect();
    let next_set: HashSet<&Instrument> = next.iter().collect();
    SymbolChange {
        subscribe: unique_missing(next, &current_set),
        unsubscribe: unique_missing(current, &next_set),
    }
}

fn unique_missing(list: &[Instrument], other: &HashSet<&Instrument>) -> Vec<Instrument> {
    let mut seen = HashSet::new();
    list.iter()
        .filter(|i| !other.contains(i) && seen.insert(*i))
        .cloned()
        .collect()
}
