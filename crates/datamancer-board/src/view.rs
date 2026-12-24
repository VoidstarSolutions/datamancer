//! Named views over the board, and the view file that stores them.
//!
//! A [`View`] records which columns to show, how to sort and filter, which
//! providers to include and which instruments to watch. The crate only
//! stores sort keys and filters; it never applies them. [`ViewFile::load`] and
//! [`ViewFile::save`] are the only I/O in the crate. A [`SymbolChange`] says
//! what to subscribe and unsubscribe when the board switches instrument sets.

use std::ffi::OsStr;
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use datamancer_core::{Instrument, ProviderId};
use serde::{Deserialize, Serialize};

/// The view file format version this crate reads and writes.
pub const VIEW_FILE_VERSION: u32 = 1;

/// One column of a view. The column's position is its position in
/// [`View::columns`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ColumnSpec {
    /// Stable column identifier. The page's own, as [`View`] describes.
    pub id: String,
    /// Whether the column is shown.
    pub visible: bool,
    /// Width in pixels, or `None` for the default width.
    pub width: Option<u32>,
}

impl ColumnSpec {
    /// A column of a view.
    ///
    /// # Arguments
    ///
    /// * `id` - the stable column identifier.
    /// * `visible` - whether the column is shown.
    /// * `width` - width in pixels, or `None` for the default width.
    #[must_use]
    pub fn new(id: impl Into<String>, visible: bool, width: Option<u32>) -> Self {
        Self {
            id: id.into(),
            visible,
            width,
        }
    }
}

/// One sort key. Keys apply in the order of [`View::sort`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SortKey {
    /// Identifier of the column to sort by. The page's own, as [`View`]
    /// describes.
    pub column: String,
    /// Sort largest first when true.
    pub descending: bool,
}

impl SortKey {
    /// A sort key on one column.
    ///
    /// # Arguments
    ///
    /// * `column` - identifier of the column to sort by.
    /// * `descending` - whether to sort largest first.
    #[must_use]
    pub fn new(column: impl Into<String>, descending: bool) -> Self {
        Self {
            column: column.into(),
            descending,
        }
    }
}

/// Comparison a [`Filter`] makes between a cell and its value.
///
/// The set is closed: a new op is a breaking change, so that a page fails to
/// compile rather than miss it.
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
#[non_exhaustive]
pub struct Filter {
    /// Identifier of the column to test. The page's own, as [`View`]
    /// describes.
    pub column: String,
    /// The comparison to make.
    pub op: FilterOp,
    /// The value to compare against, as the user typed it.
    pub value: String,
}

impl Filter {
    /// A filter on one column.
    ///
    /// # Arguments
    ///
    /// * `column` - identifier of the column to test.
    /// * `op` - the [`FilterOp`] to make.
    /// * `value` - the value to compare against, as the user typed it.
    #[must_use]
    pub fn new(column: impl Into<String>, op: FilterOp, value: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            op,
            value: value.into(),
        }
    }
}

/// Which providers a view includes.
///
/// The set is closed: a new variant is a breaking change, so that a page fails
/// to compile rather than miss it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderFilter {
    /// Every provider.
    All,
    /// Only the rows whose provider id is one of these: the `provider` part
    /// of a row's key. Ids match whole, so `alpaca` does not match
    /// `alpaca-crypto`. The crate stores the list and does not apply it.
    Only(Vec<ProviderId>),
}

/// A named arrangement of the board.
///
/// The column identifiers in [`ColumnSpec::id`], [`SortKey::column`] and
/// [`Filter::column`] belong to the page that shows the view. The crate does
/// not check them, neither against each other nor against the columns a page
/// has, and stores them as given.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct View {
    /// The view's name.
    pub name: String,
    /// Columns in display order.
    pub columns: Vec<ColumnSpec>,
    /// Sort keys, most significant first.
    pub sort: Vec<SortKey>,
    /// Filters, all of which apply.
    pub filters: Vec<Filter>,
    /// Which providers the view includes.
    pub providers: ProviderFilter,
    /// The instruments the view watches.
    pub instruments: Vec<Instrument>,
}

impl View {
    /// A view with no columns, sort keys, filters or instruments, which
    /// includes every provider.
    ///
    /// # Arguments
    ///
    /// * `name` - the view's name.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            columns: Vec::new(),
            sort: Vec::new(),
            filters: Vec::new(),
            providers: ProviderFilter::All,
            instruments: Vec::new(),
        }
    }
}

/// The contents of a view file.
///
/// The file's format version is not part of it: [`ViewFile::load`] checks the
/// version it reads and [`ViewFile::save`] always writes
/// [`VIEW_FILE_VERSION`]. The type has no serde implementation of its own, so
/// a view file is only read and written through those two methods.
///
/// No two views share a name, and the active name, when there is one, is a
/// view's. [`ViewFile::put`], [`ViewFile::set_active`] and
/// [`ViewFile::remove`] keep both true.
///
/// The default is an empty file: no active view and no views.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ViewFile {
    active: Option<String>,
    views: Vec<View>,
}

impl ViewFile {
    /// The name of the active view, if there is one.
    #[must_use]
    pub fn active(&self) -> Option<&str> {
        self.active.as_deref()
    }

    /// The saved views: those a file was loaded with in its order, then each
    /// view [`ViewFile::put`] appended.
    #[must_use]
    pub fn views(&self) -> &[View] {
        &self.views
    }

    /// The view named by [`ViewFile::active`], or `None` when there is no
    /// active name.
    #[must_use]
    pub fn active_view(&self) -> Option<&View> {
        let active = self.active.as_deref()?;
        self.views.iter().find(|view| view.name == active)
    }

    /// Saves `view` under its name: it takes the place of the view of that
    /// name, or goes after the last view when there is none. The active name
    /// does not change.
    ///
    /// # Arguments
    ///
    /// * `view` - the view to save.
    pub fn put(&mut self, view: View) {
        match self.views.iter_mut().find(|held| held.name == view.name) {
            Some(held) => *held = view,
            None => self.views.push(view),
        }
    }

    /// Makes the view of `name` the active one. Returns `false`, changing
    /// nothing, when no view has that name.
    ///
    /// # Arguments
    ///
    /// * `name` - the name of the view to make active.
    pub fn set_active(&mut self, name: &str) -> bool {
        let found = self.views.iter().any(|view| view.name == name);
        if found {
            self.active = Some(name.to_owned());
        }
        found
    }

    /// Removes and returns the view of `name`, or `None` when no view has it.
    /// Removing the active view leaves no active name.
    ///
    /// # Arguments
    ///
    /// * `name` - the name of the view to remove.
    pub fn remove(&mut self, name: &str) -> Option<View> {
        let at = self.views.iter().position(|view| view.name == name)?;
        if self.active.as_deref() == Some(name) {
            self.active = None;
        }
        Some(self.views.remove(at))
    }

    /// Reads the view file at `path`.
    ///
    /// A missing file is an empty [`ViewFile`]. Unknown fields of the file, a
    /// view, a column, a sort or a filter are ignored; a watched instrument is
    /// core's [`Instrument`], which refuses unknown fields, so one there is a
    /// [`ViewError::Parse`]. A file whose `version` is above [`VIEW_FILE_VERSION`]
    /// is refused without interpreting the rest of it. Never writes.
    ///
    /// Two things a [`ViewFile`] cannot hold are dropped rather than refused: of
    /// views that share a name only the first is kept, and an active name no
    /// view has is cleared. A later [`ViewFile::save`] writes the file without
    /// them.
    ///
    /// # Arguments
    ///
    /// * `path` - the view file; it need not exist (see [`ViewFile`] for its
    ///   contents).
    ///
    /// # Errors
    ///
    /// [`ViewError::Io`] if the file cannot be read. [`ViewError::NewerVersion`]
    /// if `version` is above [`VIEW_FILE_VERSION`]. [`ViewError::Invalid`] if
    /// the top level is not a JSON object, or its `version` is missing or not a
    /// JSON integer that fits `u32`. [`ViewError::Parse`] if the file is not
    /// JSON (a number beyond the parser's range, anywhere in the file,
    /// `version` included, counts as not JSON), or its contents are not those of
    /// a view file.
    pub fn load(path: impl AsRef<Path>) -> Result<ViewFile, ViewError> {
        let path = path.as_ref();
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Ok(ViewFile::default());
            }
            Err(source) => {
                return Err(ViewError::Io {
                    path: path.to_owned(),
                    source,
                });
            }
        };
        let parse = |source| ViewError::Parse {
            path: path.to_owned(),
            source,
        };
        let invalid = |reason| ViewError::Invalid {
            path: path.to_owned(),
            reason,
        };
        let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(parse)?;
        if !value.is_object() {
            return Err(invalid(InvalidReason::NotAnObject));
        }
        let StoredVersion { version } =
            StoredVersion::deserialize(&value).map_err(|_| invalid(InvalidReason::Version))?;
        if version > VIEW_FILE_VERSION {
            return Err(ViewError::NewerVersion {
                path: path.to_owned(),
                found: version,
            });
        }
        let stored: StoredIn = serde_json::from_value(value).map_err(parse)?;
        let mut file = ViewFile::default();
        for view in stored.views {
            if file.views.iter().all(|held| held.name != view.name) {
                file.views.push(view);
            }
        }
        if let Some(name) = stored.active {
            file.set_active(&name);
        }
        Ok(file)
    }

    /// Writes the file to `path` as pretty-printed JSON.
    ///
    /// The data goes to a uniquely named temporary file in the same directory, is
    /// flushed to disk, and the temporary file then replaces the target by rename.
    /// On Unix the directory is then flushed too, so the rename survives a power
    /// loss; elsewhere the rename's durability is the platform's. The name is new
    /// for every call, so concurrent writers never share one; the last rename
    /// wins. On a failure up to and including the rename, the temporary file is
    /// removed and the target is left as it was; after the rename the new file is
    /// in place, whatever fails. A save that is interrupted, its
    /// process killed between creating the temporary file and renaming it, can
    /// leave a `.<file name>.*.tmp` file behind (the temporary name carries a
    /// shortened file name, so a long legal name still saves). The file is
    /// written at [`VIEW_FILE_VERSION`], as a top-level `version` beside
    /// `active` and `views`.
    ///
    /// On Unix the saved file is readable and writable by its owner only (mode
    /// `0600`), whatever the mode of a file it replaces.
    ///
    /// # Arguments
    ///
    /// * `path` - the target file; its directory must exist, and the temporary
    ///   file is created beside it.
    ///
    /// # Errors
    ///
    /// [`ViewError::NoFileName`] if `path` has no file name, returned before
    /// anything is created. [`ViewError::Io`] carrying `path` if a step up to and
    /// including the rename fails, so nothing was replaced. On Unix the directory
    /// must be readable to be flushed; one that cannot be opened is such a
    /// failure. [`ViewError::NotDurable`] carrying `path` if flushing the
    /// directory fails after the rename.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<(), ViewError> {
        save_flushing(path.as_ref(), self, DirSync::flush)
    }
}

/// The format version of a view file, read first and on its own.
#[derive(Deserialize)]
struct StoredVersion {
    version: u32,
}

/// The contents of a view file, read once its version is known to be one this
/// crate supports. They sit beside `version`, at the top level of the JSON
/// object.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredIn {
    active: Option<String>,
    views: Vec<View>,
}

/// A view file as it is written: [`StoredVersion`] and [`StoredIn`] in one
/// object.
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
    /// Reading the file failed, or a save failed with nothing replaced: a
    /// target of [`ViewFile::save`] is left as it was.
    #[error("view file {}: {source}", path.display())]
    Io {
        /// The file involved.
        path: PathBuf,
        /// The underlying error.
        source: io::Error,
    },
    /// [`ViewFile::save`] replaced the file but could not then flush its
    /// directory: the new file is in place, but its rename may not survive a
    /// power loss. Only Unix flushes the directory, so only there does this
    /// happen.
    #[error("view file {} is saved but may not survive a power loss: {source}", path.display())]
    NotDurable {
        /// The file saved.
        path: PathBuf,
        /// Why the directory could not be flushed.
        source: io::Error,
    },
    /// The file is not JSON, or what it holds beside its version is not the
    /// contents of a view file.
    #[error("view file {} is not valid: {source}", path.display())]
    Parse {
        /// The file involved.
        path: PathBuf,
        /// What the parser reported.
        source: serde_json::Error,
    },
    /// The file is JSON, but not an object that declares a readable version.
    #[error("view file {} is not valid: {reason}", path.display())]
    Invalid {
        /// The file involved.
        path: PathBuf,
        /// Which check the file failed.
        reason: InvalidReason,
    },
    /// The file was written by a newer version of the format.
    #[error("view file {} is version {found}, newer than the supported {VIEW_FILE_VERSION}", path.display())]
    NewerVersion {
        /// The file involved.
        path: PathBuf,
        /// The version the file declares.
        found: u32,
    },
    /// The path given to [`ViewFile::save`] has no file name, such as `""` or
    /// one ending in `..`.
    #[error("view file path {} has no file name", path.display())]
    NoFileName {
        /// The path given.
        path: PathBuf,
    },
}

/// The check of its own that [`ViewFile::load`] found a view file to fail, as
/// [`ViewError::Invalid`] reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidReason {
    /// The top level is not a JSON object.
    #[error("the top level of a view file must be a JSON object")]
    NotAnObject,
    /// `version` is missing, or is not a JSON integer that fits `u32`.
    #[error("`version` is missing or is not an integer that fits u32")]
    Version,
}

/// [`ViewFile::save`], with the target's directory flushed by `flush`.
fn save_flushing(
    path: &Path,
    file: &ViewFile,
    flush: impl FnOnce(DirSync) -> io::Result<()>,
) -> Result<(), ViewError> {
    let Some(file_name) = path.file_name() else {
        return Err(ViewError::NoFileName {
            path: path.to_owned(),
        });
    };
    let not_replaced = |source| ViewError::Io {
        path: path.to_owned(),
        source,
    };
    let dir = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let sync = DirSync::open(dir).map_err(not_replaced)?;
    replace_file(path, file_name, file, &sync).map_err(not_replaced)?;
    flush(sync).map_err(|source| ViewError::NotDurable {
        path: path.to_owned(),
        source,
    })
}

/// Writes `file` to `out` as the text of a view file.
fn write_json(file: &ViewFile, out: impl Write) -> io::Result<()> {
    let current = StoredOut {
        version: VIEW_FILE_VERSION,
        active: &file.active,
        views: &file.views,
    };
    let mut out = BufWriter::new(out);
    serde_json::to_writer_pretty(&mut out, &current)?;
    out.write_all(b"\n")?;
    out.flush()
}

/// Replaces the file at `path`, named `file_name`, with `file` through a
/// temporary file in `dir`, its directory, as [`ViewFile::save`] documents. The
/// rename is still to be flushed. An error means nothing was replaced.
fn replace_file(path: &Path, file_name: &OsStr, file: &ViewFile, dir: &DirSync) -> io::Result<()> {
    let prefix = temp_prefix(file_name);
    let mut tmp = tempfile::Builder::new()
        .prefix(&prefix)
        .suffix(".tmp")
        .tempfile_in(&dir.path)?;
    write_json(file, &mut tmp)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

/// The most bytes of the target's file name that the temporary file's name
/// carries.
const TEMP_NAME_BYTES: usize = 200;

/// `.<file name>.`, the file name cut to [`TEMP_NAME_BYTES`] at a character
/// boundary, so a target whose own name is legal always gets a legal
/// temporary name beside it.
fn temp_prefix(file_name: &OsStr) -> String {
    let name = file_name.to_string_lossy();
    format!(".{}.", &name[..name.floor_char_boundary(TEMP_NAME_BYTES)])
}

/// A directory to flush, which makes a rename in it durable. Only Unix can
/// flush one: elsewhere nothing is opened and flushing does nothing.
struct DirSync {
    path: PathBuf,
    opened: Option<std::fs::File>,
}

impl DirSync {
    fn open(path: &Path) -> io::Result<Self> {
        let opened = if cfg!(unix) {
            Some(std::fs::File::open(path)?)
        } else {
            None
        };
        Ok(Self {
            path: path.to_owned(),
            opened,
        })
    }

    fn flush(self) -> io::Result<()> {
        self.opened.map_or(Ok(()), |dir| dir.sync_all())
    }
}

/// What to ask the stream to start and stop when the board's rows change, as
/// [`Board::watch`](crate::Board::watch) returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SymbolChange {
    /// Instruments that gained a row, in the order asked for.
    pub subscribe: Vec<Instrument>,
    /// Instruments that lost their row, in the order the rows had.
    pub unsubscribe: Vec<Instrument>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_flush_that_fails_after_the_rename_is_not_durable_with_the_file_saved() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("views.json");
        let mut file = ViewFile::default();
        file.put(View::new("watch"));
        assert!(file.set_active("watch"));

        let saved = save_flushing(&path, &file, |_| Err(io::Error::other("no flush")));

        match saved {
            Err(ViewError::NotDurable { path: at, source }) => {
                assert_eq!(at, path);
                assert_eq!(source.to_string(), "no flush");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(ViewFile::load(&path).unwrap(), file);
    }
}
