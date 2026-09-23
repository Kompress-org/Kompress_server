#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("Invalid NetBird configuration: {0}")]
    Configuration(&'static str),
    #[error("NetBird executable not found; install the official NetBird agent")]
    NotInstalled,
    #[error("NetBird permission denied; check executable and daemon socket permissions")]
    PermissionDenied,
    #[error("Cannot communicate with the NetBird service; check that it is running")]
    ServiceUnavailable,
    #[error("NetBird needs enrollment; run server netbird enroll --setup-key-file <file>")]
    NeedsEnrollment,
    #[error("Cannot start or read the NetBird CLI process")]
    Process,
    #[error("NetBird command failed; inspect the agent locally for details")]
    CommandFailed,
    #[error("NetBird command timed out; its CLI process was terminated")]
    Timeout,
    #[error("NetBird did not become ready before the startup deadline; check the agent and management server")]
    StartupTimeout,
    #[error("NetBird command output exceeded the size limit")]
    OutputLimit,
    #[error("Unsupported NetBird status output; check the installed agent version")]
    UnsupportedStatus,
    #[error("NetBird is configured for a different management server")]
    ManagementMismatch,
    #[error("NetBird is not connected; check the agent and management server")]
    Disconnected,
    #[error("GRPC_LISTEN_ADDRESS must explicitly bind to a reported NetBird IP and a nonzero port")]
    ListenerMismatch,
    #[error("The advertised hostname must resolve to the NetBird IP used by the gRPC listener")]
    HostnameMismatch,
    #[error("Setup key must be a nonempty regular file (at most 16 KiB), readable only by its owner on Unix")]
    SetupKeyFile,
}
