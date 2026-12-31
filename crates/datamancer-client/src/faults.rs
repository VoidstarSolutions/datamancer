//! Which I/O faults no later attempt gets past.

/// The codes of the faults that [stand](stands) and have no stable
/// [`ErrorKind`](std::io::ErrorKind): a symlink loop, a name in bytes the file
/// system takes for no text, a log file that is a device
/// or a socket with nothing behind it, a file that is no program for this
/// machine or whose loader is none, one that policy keeps from running, and a
/// sandbox that rules out unix sockets.
///
/// macOS hands a file it does not know as a program to the shell, so one built
/// for another system is no fault there but a daemon that exits.
const STANDING_CODES: &[i32] = {
    #[cfg(unix)]
    const ENXIO: i32 = 6;
    #[cfg(unix)]
    const ENOEXEC: i32 = 8;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        const ELOOP: i32 = 40;
        const ELIBBAD: i32 = 80;
        const EILSEQ: i32 = 84;
        const EAFNOSUPPORT: i32 = 97;
        &[ENXIO, ENOEXEC, ELOOP, ELIBBAD, EILSEQ, EAFNOSUPPORT]
    }
    #[cfg(target_vendor = "apple")]
    {
        const ELOOP: i32 = 62;
        const EBADEXEC: i32 = 85;
        const EBADARCH: i32 = 86;
        const EBADMACHO: i32 = 88;
        const EILSEQ: i32 = 92;
        &[ENXIO, ENOEXEC, ELOOP, EBADEXEC, EBADARCH, EBADMACHO, EILSEQ]
    }
    #[cfg(all(
        unix,
        not(any(target_os = "linux", target_os = "android", target_vendor = "apple"))
    ))]
    {
        &[ENXIO, ENOEXEC]
    }
    #[cfg(windows)]
    {
        const ERROR_BAD_EXE_FORMAT: i32 = 193;
        const ERROR_EXE_MACHINE_TYPE_MISMATCH: i32 = 216;
        const ERROR_ELEVATION_REQUIRED: i32 = 740;
        const ERROR_ACCESS_DISABLED_BY_POLICY: i32 = 1260;
        const ERROR_CANT_RESOLVE_FILENAME: i32 = 1921;
        &[
            ERROR_BAD_EXE_FORMAT,
            ERROR_EXE_MACHINE_TYPE_MISMATCH,
            ERROR_ELEVATION_REQUIRED,
            ERROR_ACCESS_DISABLED_BY_POLICY,
            ERROR_CANT_RESOLVE_FILENAME,
        ]
    }
};

/// Whether `fault` is known to stand until something is changed. One not known
/// here is taken to pass, as being out of file handles does. "Not found" is not
/// known to stand: what is missing may be about to appear, as the socket of a
/// daemon that is starting is.
pub(crate) fn stands(fault: &std::io::Error) -> bool {
    use std::io::ErrorKind::{
        ArgumentListTooLong, InvalidFilename, InvalidInput, IsADirectory, NotADirectory,
        PermissionDenied, ReadOnlyFilesystem, Unsupported,
    };
    matches!(
        fault.kind(),
        PermissionDenied
            | NotADirectory
            | IsADirectory
            | ReadOnlyFilesystem
            | InvalidInput
            | InvalidFilename
            | ArgumentListTooLong
            | Unsupported
    ) || fault
        .raw_os_error()
        .is_some_and(|code| STANDING_CODES.contains(&code))
}
