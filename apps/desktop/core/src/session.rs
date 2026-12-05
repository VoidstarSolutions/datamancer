//! The saved views and the symbol set of the one view being watched.
//!
//! A [`Session`] owns the views of a view file and says which one is active.
//! It does no I/O: the caller loads a [`ViewFile`] to open it and saves
//! [`Session::file`] after a change. Changes that alter the watched
//! instruments return a [`SymbolChange`] for the caller to subscribe and
//! unsubscribe.

use datamancer_board::{
    BrokerageFilter, ColumnSpec, Filter, SortKey, SymbolChange, View, ViewFile, symbol_change,
};
use datamancer_core::Instrument;
use serde::{Deserialize, Serialize};

/// The name of the view a new file starts with.
pub const DEFAULT_VIEW: &str = "Main";

/// The columns of a new view in display order, each with whether it is shown.
///
/// The ids are the fields of the board's wire row, plus `fresh` (the row's
/// state) and `data` (the three data states together).
pub const DEFAULT_COLUMNS: &[(&str, bool)] = &[
    ("symbol", true),
    ("provider", true),
    ("assetClass", true),
    ("last", true),
    ("changePct", true),
    ("open", true),
    ("high", true),
    ("low", true),
    ("volume", true),
    ("bid", true),
    ("ask", true),
    ("fresh", true),
    ("data", true),
    ("lastSize", false),
    ("bidSize", false),
    ("askSize", false),
    ("close", false),
    ("priorClose", false),
    ("spread", false),
    ("mid", false),
    ("change", false),
    ("dayRange", false),
    ("tradeDataState", false),
    ("quoteDataState", false),
    ("dayDataState", false),
    ("lastTs", false),
    ("quoteTs", false),
    ("dayTs", false),
];

/// How a view shows the board: everything of a [`View`] but its name and
/// symbols.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Arrangement {
    /// Columns in display order.
    pub columns: Vec<ColumnSpec>,
    /// Sort keys, most significant first.
    pub sort: Vec<SortKey>,
    /// Filters, all of which apply.
    pub filters: Vec<Filter>,
    /// Which brokerages the view includes.
    pub brokerages: BrokerageFilter,
}

/// Why a view operation was refused. The messages are the page's copy.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SessionError {
    /// No view has the given name.
    #[error("There is no view named {0}")]
    NoSuchView(String),
    /// A view with the given name already exists.
    #[error("A view named {0} already exists")]
    NameTaken(String),
    /// The name is empty once trimmed.
    #[error("A view needs a name")]
    EmptyName,
    /// Deleting would leave no views.
    #[error("The last view cannot be deleted")]
    LastView,
    /// The active view already lists the instrument.
    #[error("{symbol} on {provider} is already on this view")]
    AlreadyListed {
        /// The instrument's symbol.
        symbol: String,
        /// The instrument's provider.
        provider: String,
    },
}

/// The views of a view file and the active one.
#[derive(Debug, Clone)]
pub struct Session {
    views: Vec<View>,
    active: usize,
}

impl Session {
    /// Opens a session on `file`.
    ///
    /// A file with no views gets one view named [`DEFAULT_VIEW`] with
    /// [`DEFAULT_COLUMNS`], no sort, no filters, all brokerages and no
    /// symbols. The active view is `file.active` when it names a view, else
    /// the first. A symbol a view lists more than once is kept once, at its
    /// first place.
    ///
    /// # Arguments
    ///
    /// * `file` - the loaded [`ViewFile`].
    #[must_use]
    pub fn open(file: ViewFile) -> Self {
        let ViewFile { active, mut views } = file;
        if views.is_empty() {
            views.push(default_view());
        }
        for view in &mut views {
            let mut kept = Vec::with_capacity(view.symbols.len());
            for symbol in view.symbols.drain(..) {
                if !kept.contains(&symbol) {
                    kept.push(symbol);
                }
            }
            view.symbols = kept;
        }
        let active = active
            .and_then(|name| views.iter().position(|v| v.name == name))
            .unwrap_or(0);
        Self { views, active }
    }

    /// The contents to save, with the active view's name set.
    #[must_use]
    pub fn file(&self) -> ViewFile {
        ViewFile {
            active: Some(self.active().name.clone()),
            views: self.views.clone(),
        }
    }

    /// The active view.
    #[must_use]
    pub fn active(&self) -> &View {
        &self.views[self.active]
    }

    /// The names of all views in file order.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.views.iter().map(|v| v.name.clone()).collect()
    }

    /// The active view's arrangement.
    #[must_use]
    pub fn arrangement(&self) -> Arrangement {
        let v = self.active();
        Arrangement {
            columns: v.columns.clone(),
            sort: v.sort.clone(),
            filters: v.filters.clone(),
            brokerages: v.brokerages.clone(),
        }
    }

    /// Replaces the active view's arrangement. Its symbols are untouched.
    ///
    /// # Arguments
    ///
    /// * `arrangement` - the [`Arrangement`] the active view takes.
    pub fn set_arrangement(&mut self, arrangement: Arrangement) {
        let v = &mut self.views[self.active];
        v.columns = arrangement.columns;
        v.sort = arrangement.sort;
        v.filters = arrangement.filters;
        v.brokerages = arrangement.brokerages;
    }

    /// Adds `instrument` to the end of the active view, returning the
    /// [`SymbolChange`] that subscribes it.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to add.
    ///
    /// # Errors
    ///
    /// [`SessionError::AlreadyListed`] if the active view already lists it;
    /// nothing changes.
    pub fn add_symbol(&mut self, instrument: Instrument) -> Result<SymbolChange, SessionError> {
        let symbols = &mut self.views[self.active].symbols;
        if symbols.contains(&instrument) {
            return Err(SessionError::AlreadyListed {
                symbol: instrument.symbol().to_owned(),
                provider: instrument.provider().as_str().to_owned(),
            });
        }
        let before = symbols.clone();
        symbols.push(instrument);
        Ok(symbol_change(&before, symbols))
    }

    /// Removes `instrument` from the active view, returning the
    /// [`SymbolChange`] that unsubscribes it; the change is empty if it was
    /// not there.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to remove.
    pub fn remove_symbol(&mut self, instrument: &Instrument) -> SymbolChange {
        let symbols = &mut self.views[self.active].symbols;
        let before = symbols.clone();
        symbols.retain(|i| i != instrument);
        symbol_change(&before, symbols)
    }

    /// Makes the view called `name` active, returning the [`SymbolChange`]
    /// from the old view's symbols to the new one's.
    ///
    /// # Arguments
    ///
    /// * `name` - the name of the view to make active.
    ///
    /// # Errors
    ///
    /// [`SessionError::NoSuchView`] if there is none; the active view is
    /// unchanged.
    pub fn switch(&mut self, name: &str) -> Result<SymbolChange, SessionError> {
        let next = self.position(name)?;
        Ok(self.activate(next))
    }

    /// Adds a copy of the active view, arrangement and symbols, under
    /// `name` (trimmed) and makes it active. Its [`SymbolChange`] is empty.
    ///
    /// # Arguments
    ///
    /// * `name` - the new view's name; must not be blank.
    ///
    /// # Errors
    ///
    /// [`SessionError::EmptyName`] if `name` is blank,
    /// [`SessionError::NameTaken`] if a view has that name.
    pub fn create(&mut self, name: &str) -> Result<SymbolChange, SessionError> {
        let name = name.trim();
        if name.is_empty() {
            return Err(SessionError::EmptyName);
        }
        if self.views.iter().any(|v| v.name == name) {
            return Err(SessionError::NameTaken(name.to_owned()));
        }
        let mut copy = self.active().clone();
        name.clone_into(&mut copy.name);
        self.views.push(copy);
        Ok(self.activate(self.views.len() - 1))
    }

    /// Renames the view `from` to `to` (trimmed). Renaming a view to its own
    /// name changes nothing.
    ///
    /// # Arguments
    ///
    /// * `from` - the name of the view to rename.
    /// * `to` - its new name; must not be blank.
    ///
    /// # Errors
    ///
    /// [`SessionError::EmptyName`] if `to` is blank,
    /// [`SessionError::NoSuchView`] if `from` names nothing,
    /// [`SessionError::NameTaken`] if another view has the name `to`.
    pub fn rename(&mut self, from: &str, to: &str) -> Result<(), SessionError> {
        let index = self.position(from)?;
        if to == from {
            return Ok(());
        }
        let to = to.trim();
        if to.is_empty() {
            return Err(SessionError::EmptyName);
        }
        if self
            .views
            .iter()
            .enumerate()
            .any(|(i, v)| i != index && v.name == to)
        {
            return Err(SessionError::NameTaken(to.to_owned()));
        }
        to.clone_into(&mut self.views[index].name);
        Ok(())
    }

    /// Deletes the view `name`.
    ///
    /// Deleting the active view makes the first remaining view active and
    /// returns that [`SymbolChange`]; deleting another view returns an empty
    /// one.
    ///
    /// # Arguments
    ///
    /// * `name` - the name of the view to delete.
    ///
    /// # Errors
    ///
    /// [`SessionError::NoSuchView`] if `name` names nothing,
    /// [`SessionError::LastView`] if it is the only view.
    pub fn delete(&mut self, name: &str) -> Result<SymbolChange, SessionError> {
        let index = self.position(name)?;
        if self.views.len() == 1 {
            return Err(SessionError::LastView);
        }
        if index == self.active {
            let old = self.views.remove(index);
            self.active = 0;
            return Ok(symbol_change(&old.symbols, &self.active().symbols));
        }
        self.views.remove(index);
        if index < self.active {
            self.active -= 1;
        }
        let symbols = &self.active().symbols;
        Ok(symbol_change(symbols, symbols))
    }

    fn position(&self, name: &str) -> Result<usize, SessionError> {
        self.views
            .iter()
            .position(|v| v.name == name)
            .ok_or_else(|| SessionError::NoSuchView(name.to_owned()))
    }

    fn activate(&mut self, next: usize) -> SymbolChange {
        let change = symbol_change(&self.active().symbols, &self.views[next].symbols);
        self.active = next;
        change
    }
}

fn default_view() -> View {
    View {
        name: DEFAULT_VIEW.to_owned(),
        columns: DEFAULT_COLUMNS
            .iter()
            .map(|&(id, visible)| ColumnSpec {
                id: id.to_owned(),
                visible,
                width: None,
            })
            .collect(),
        sort: Vec::new(),
        filters: Vec::new(),
        brokerages: BrokerageFilter::All,
        symbols: Vec::new(),
    }
}
