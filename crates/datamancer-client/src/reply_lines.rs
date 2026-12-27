//! Reading the daemon's control lines into memory that is cleared.
//!
//! A `get-credentials` reply carries stored secrets in clear. Every line is
//! treated alike: which one carries a secret is known only once it is decoded,
//! and the buffer it is read into may hold others beside it.

use std::io::{Error, ErrorKind, Result};

use tokio::io::{AsyncRead, AsyncReadExt as _};
use zeroize::{Zeroize as _, Zeroizing};

/// The room the buffer starts with and returns to once it is read out. A line
/// longer than this grows it.
const ROOM: usize = 8 * 1024;

/// The lines `R` receives, each ending in a newline but perhaps the last.
///
/// No copy of a line made here is freed before it is cleared: the part of the
/// buffer a line was in is cleared as the line is taken, a buffer that is
/// outgrown is cleared as it is dropped, and a line that is handed out clears
/// itself.
pub(crate) struct ReplyLines<R> {
    read: R,
    /// What was received, up to its length. Filled only into spare capacity:
    /// [`make_room`](Self::make_room) alone replaces its memory.
    held: Zeroizing<Vec<u8>>,
    /// Where in `held` the next line starts. All before it is cleared.
    start: usize,
    /// How far `held` is known to have no newline after `start`.
    searched: usize,
}

impl<R> ReplyLines<R> {
    pub(crate) fn new(read: R) -> Self {
        Self {
            read,
            held: Zeroizing::default(),
            start: 0,
            searched: 0,
        }
    }

    /// The next whole line already received, its newline included.
    ///
    /// # Errors
    ///
    /// `InvalidData` for a line that is not UTF-8, which is taken all the same.
    pub(crate) fn received(&mut self) -> Result<Option<Zeroizing<String>>> {
        let newline = self.held[self.searched..].iter().position(|b| *b == b'\n');
        if let Some(at) = newline {
            return self.take(self.searched + at + 1).map(Some);
        }
        self.searched = self.held.len();
        Ok(None)
    }

    /// What is left after the last whole line, once no more is to come.
    ///
    /// # Errors
    ///
    /// `InvalidData` if it is not UTF-8.
    pub(crate) fn rest(&mut self) -> Result<Option<Zeroizing<String>>> {
        if self.start == self.held.len() {
            return Ok(None);
        }
        self.take(self.held.len()).map(Some)
    }

    /// Hand out what is held up to `end`, in memory of its exact size, and
    /// clear it here.
    fn take(&mut self, end: usize) -> Result<Zeroizing<String>> {
        let bytes = &mut self.held[self.start..end];
        let line = std::str::from_utf8(bytes).map(|line| Zeroizing::new(line.to_owned()));
        bytes.zeroize();
        self.start = end;
        self.searched = end;
        if end == self.held.len() {
            self.start = 0;
            self.searched = 0;
            if self.held.capacity() > ROOM {
                self.held = Zeroizing::default();
            } else {
                self.held.clear();
            }
        }
        line.map_err(|e| Error::new(ErrorKind::InvalidData, e))
    }

    /// Have spare capacity in `held`. A vector that grew by itself would free
    /// its old memory as it is, so the unread part is moved to a larger one,
    /// and the old one is cleared as it is dropped.
    fn make_room(&mut self) {
        if self.held.len() < self.held.capacity() {
            return;
        }
        let unread = &self.held[self.start..];
        let mut roomier = Zeroizing::new(Vec::with_capacity(ROOM.max(2 * unread.len())));
        roomier.extend_from_slice(unread);
        self.held = roomier;
        self.searched -= self.start;
        self.start = 0;
    }

    /// Add what one read of `source` gives, and say how many bytes that was.
    /// It is for a caller that asks the connection by another handle than
    /// [`source`](Self::source).
    #[cfg(unix)]
    pub(crate) fn fill_from(&mut self, source: &mut impl std::io::Read) -> Result<usize> {
        self.make_room();
        let filled = self.held.len();
        let end = self.held.capacity().min(filled + ROOM);
        self.held.resize(end, 0);
        let read = source.read(&mut self.held[filled..]);
        self.held
            .truncate(filled + read.as_ref().map_or(0, |read| *read));
        read
    }

    /// What the lines are read from.
    #[cfg(unix)]
    pub(crate) fn source(&self) -> &R {
        &self.read
    }
}

impl<R: AsyncRead + Unpin> ReplyLines<R> {
    /// The next line, its newline included, or `None` at the end. A last line
    /// without a newline counts as one. Cancel safe.
    ///
    /// # Errors
    ///
    /// A failed read, which leaves what was received of a line for
    /// [`rest`](Self::rest), or `InvalidData` for a line that is not UTF-8.
    pub(crate) async fn next(&mut self) -> Result<Option<Zeroizing<String>>> {
        loop {
            if let Some(line) = self.received()? {
                return Ok(Some(line));
            }
            if self.read_more().await? == 0 {
                return self.rest();
            }
        }
    }

    /// Add what one read gives, and say how many bytes that was: none at the
    /// end. Cancel safe.
    pub(crate) async fn read_more(&mut self) -> Result<usize> {
        self.make_room();
        // Reads into spare capacity only, of which there is some.
        self.read.read_buf(&mut *self.held).await
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncWriteExt as _, DuplexStream};
    use zeroize::ZeroizeOnDrop;

    use super::*;

    /// Lines read from a stream that holds `text` and has ended.
    async fn lines_of(text: &[u8]) -> ReplyLines<DuplexStream> {
        let (mut daemon, ours) = tokio::io::duplex(text.len().max(1));
        daemon.write_all(text).await.unwrap();
        ReplyLines::new(ours)
    }

    fn clears_on_drop(_: &impl ZeroizeOnDrop) {}

    /// Lines come whole and in order, whatever their length, and a last one
    /// without a newline is still a line.
    #[tokio::test]
    async fn lines_come_whole_whatever_their_length() {
        let long = "x".repeat(5 * ROOM);
        let text = format!("one\n\n{long}\ntwo\r\nlast");
        let mut lines = lines_of(text.as_bytes()).await;
        for expected in ["one\n", "\n", &format!("{long}\n"), "two\r\n", "last"] {
            assert_eq!(lines.next().await.unwrap().unwrap().as_str(), expected);
        }
        assert!(lines.next().await.unwrap().is_none());
    }

    /// A read given up on loses nothing of the line it had begun.
    #[tokio::test]
    async fn a_dropped_read_keeps_the_part_received() {
        use futures::FutureExt as _;

        let (mut daemon, ours) = tokio::io::duplex(64);
        let mut lines = ReplyLines::new(ours);
        daemon.write_all(b"hal").await.unwrap();
        assert!(lines.next().now_or_never().is_none());
        daemon.write_all(b"ves\n").await.unwrap();
        assert_eq!(lines.next().await.unwrap().unwrap().as_str(), "halves\n");
    }

    /// A line that is not text is an error, and the one after it still comes.
    #[tokio::test]
    async fn a_line_that_is_not_text_is_refused_alone() {
        let mut lines = lines_of(b"\xff\nnext\n").await;
        let error = lines.next().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(lines.next().await.unwrap().unwrap().as_str(), "next\n");
    }

    /// Both the buffer and a line handed out are of a type that clears its
    /// memory when it is dropped, and the line has no more memory than it
    /// fills, so it never moved.
    #[tokio::test]
    async fn the_buffer_and_the_line_clear_on_drop() {
        let mut lines = lines_of(b"a secret\n").await;
        let line = lines.next().await.unwrap().unwrap();
        clears_on_drop(&lines.held);
        clears_on_drop(&line);
        assert_eq!(line.capacity(), line.len());
    }

    /// A line taken is cleared from the buffer at once, while lines after it
    /// still wait there.
    #[tokio::test]
    async fn a_line_taken_is_cleared_from_the_buffer() {
        let mut lines = lines_of(b"secret\nnext\n").await;
        assert_eq!(lines.next().await.unwrap().unwrap().as_str(), "secret\n");
        assert_eq!(lines.held.as_slice(), b"\0\0\0\0\0\0\0next\n");
    }

    /// A read fills spare capacity and no more, so the vector never moves
    /// itself and leaves its old memory uncleared: only `make_room` gives it
    /// other memory. A buffer that grew is let go once it is read out.
    #[tokio::test]
    async fn only_make_room_gives_the_buffer_other_memory() {
        let mut lines = lines_of("x".repeat(5 * ROOM).as_bytes()).await;
        let mut grown = 0;
        loop {
            lines.make_room();
            let (memory, capacity) = (lines.held.as_ptr(), lines.held.capacity());
            assert!(lines.held.len() < capacity);
            let read = lines.read_more().await.unwrap();
            assert_eq!(lines.held.as_ptr(), memory);
            assert_eq!(lines.held.capacity(), capacity);
            grown = grown.max(capacity);
            if read == 0 {
                break;
            }
        }
        assert!(grown > ROOM);
        assert_eq!(lines.rest().unwrap().unwrap().len(), 5 * ROOM);
        assert!(lines.held.capacity() <= ROOM);
    }

    /// The same holds of a read from another source.
    #[cfg(unix)]
    #[test]
    fn a_fill_from_another_source_stays_in_the_spare_capacity() {
        let text = vec![b'x'; 5 * ROOM];
        let mut source = text.as_slice();
        let mut lines = ReplyLines::new(());
        loop {
            lines.make_room();
            let (memory, capacity) = (lines.held.as_ptr(), lines.held.capacity());
            let read = lines.fill_from(&mut source).unwrap();
            assert_eq!(lines.held.as_ptr(), memory);
            assert_eq!(lines.held.capacity(), capacity);
            if read == 0 {
                break;
            }
        }
        assert_eq!(*lines.held, text);
    }
}
