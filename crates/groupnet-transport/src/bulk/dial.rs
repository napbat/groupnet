//! Why a dial gave no stream, in terms every carrier shares.

use std::error::Error;
use std::fmt;
use std::io;
use std::sync::Arc;

/// Why [`BulkTransport::connect`](super::BulkTransport::connect) gave no
/// stream.
///
/// A transport returns it as its error, or anywhere in the
/// [`source`](Error::source) chain of its error (`From<DialError> for
/// io::Error` keeps it as the inner error), and a consumer finds it with
/// [`DialError::of`]. So a program can tell a person what to do, whichever
/// carrier it dialed.
///
/// Two errors are equal when their [`kind`](Self::kind) is: the cause below it
/// is for a person to read.
#[derive(Clone, Debug)]
pub struct DialError {
    kind: DialErrorKind,
    source: Option<Arc<dyn Error + Send + Sync>>,
}

/// What a [`DialError`] was: causes that every carrier can have. A carrier with
/// a cause of its own uses the nearest kind, or [`Other`](Self::Other), and
/// keeps its error as the [`source`](Error::source).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DialErrorKind {
    /// The carrier knows no way to the peer: nobody told it where the peer is.
    UnknownPeer,
    /// The name that says where the peer is did not resolve.
    NameNotFound,
    /// Nothing listens where the peer should be.
    Refused,
    /// The peer did not answer in time, at the connect or at the handshake.
    TimedOut,
    /// What answered is not the dialed peer: it did not prove the key or the
    /// secret that this endpoint expects, or it named another node id.
    WrongPeer,
    /// The peer refused the id or the credential of this endpoint.
    CredentialRefused,
    /// Anything else; the [`source`](Error::source) says what.
    Other,
}

impl DialError {
    /// An error of `kind` without a further cause.
    #[must_use]
    pub const fn new(kind: DialErrorKind) -> Self {
        Self { kind, source: None }
    }

    /// An error of `kind` that `source` caused.
    #[must_use]
    pub fn with_source(kind: DialErrorKind, source: impl Error + Send + Sync + 'static) -> Self {
        Self {
            kind,
            source: Some(Arc::new(source)),
        }
    }

    /// The dial error of a transport's `error`: the `DialError` in its source
    /// chain, or else one with `error` as its source and the kind that an
    /// [`io::Error`] in the chain states.
    #[must_use]
    pub fn of(error: impl Error + Send + Sync + 'static) -> Self {
        let mut kind = DialErrorKind::Other;
        let mut next: Option<&(dyn Error + 'static)> = Some(&error);
        while let Some(cause) = next {
            if let Some(dial) = cause.downcast_ref::<Self>() {
                return dial.clone();
            }
            next = match cause.downcast_ref::<io::Error>() {
                Some(io) => {
                    if kind == DialErrorKind::Other {
                        kind = match io.kind() {
                            io::ErrorKind::ConnectionRefused => DialErrorKind::Refused,
                            io::ErrorKind::TimedOut => DialErrorKind::TimedOut,
                            _ => DialErrorKind::Other,
                        };
                    }
                    // `source` of an `io::Error` skips the error it carries.
                    io.get_ref().map(|inner| inner as &(dyn Error + 'static))
                }
                None => cause.source(),
            };
        }
        Self::with_source(kind, error)
    }

    /// What went wrong.
    #[must_use]
    pub const fn kind(&self) -> DialErrorKind {
        self.kind
    }
}

impl PartialEq for DialError {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
    }
}

impl Eq for DialError {}

impl From<DialErrorKind> for DialError {
    fn from(kind: DialErrorKind) -> Self {
        Self::new(kind)
    }
}

impl fmt::Display for DialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.kind.fmt(f)
    }
}

impl fmt::Display for DialErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::UnknownPeer => "no way to the peer is known",
            Self::NameNotFound => "the name of the peer's place was not found",
            Self::Refused => "nothing listens where the peer should be",
            Self::TimedOut => "the peer did not answer in time",
            Self::CredentialRefused => "the peer refused this endpoint's id or credential",
            Self::WrongPeer => "what answered is not the dialed peer",
            Self::Other => "the connection to the peer failed",
        })
    }
}

impl Error for DialError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn Error + 'static))
    }
}

impl From<DialError> for io::Error {
    fn from(error: DialError) -> Self {
        let kind = match error.kind {
            DialErrorKind::UnknownPeer | DialErrorKind::NameNotFound => io::ErrorKind::NotFound,
            DialErrorKind::Refused => io::ErrorKind::ConnectionRefused,
            DialErrorKind::TimedOut => io::ErrorKind::TimedOut,
            DialErrorKind::WrongPeer | DialErrorKind::CredentialRefused => {
                io::ErrorKind::PermissionDenied
            }
            DialErrorKind::Other => io::ErrorKind::Other,
        };
        Self::new(kind, error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A carrier's own error around another one.
    #[derive(Debug)]
    struct Carrier(io::Error);

    impl fmt::Display for Carrier {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("the carrier failed")
        }
    }

    impl Error for Carrier {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn a_typed_cause_is_found_through_io_and_carrier_errors() {
        let cause = DialError::with_source(DialErrorKind::WrongPeer, io::Error::other("tls"));
        let found = DialError::of(Carrier(io::Error::from(cause)));
        assert_eq!(found.kind(), DialErrorKind::WrongPeer);
        assert_eq!(found.source().expect("kept").to_string(), "tls");
    }

    #[test]
    fn an_untyped_error_keeps_itself_as_the_source() {
        for (io, kind) in [
            (io::ErrorKind::ConnectionRefused, DialErrorKind::Refused),
            (io::ErrorKind::TimedOut, DialErrorKind::TimedOut),
            (io::ErrorKind::BrokenPipe, DialErrorKind::Other),
        ] {
            let found = DialError::of(Carrier(io::Error::from(io)));
            assert_eq!(found.kind(), kind);
            assert_eq!(
                found.source().expect("kept").to_string(),
                "the carrier failed"
            );
        }
    }
}
