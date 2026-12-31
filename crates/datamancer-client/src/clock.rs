use std::time::{SystemTime, UNIX_EPOCH};

use datamancer_core::Timestamp;

pub(crate) fn wall_clock() -> Timestamp {
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH);
    let nanos = since_epoch.map_or(0, |elapsed| elapsed.as_nanos());
    Timestamp(i64::try_from(nanos).unwrap_or(i64::MAX))
}
