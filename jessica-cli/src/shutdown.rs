//! Process signal listener on top of the shared shutdown controller.

use std::io::Write;

pub(crate) use jessica_app::shutdown::{ShutdownController, ShutdownSignal, SignalAction};
use tokio::task::JoinHandle;

/// Owns the background task that translates OS signals into controller actions.
///
/// Dropping the listener aborts the task on normal process exit. A forced exit
/// happens inside the task itself, so it does not depend on this cleanup.
pub(crate) struct SignalListener {
    /// Background signal loop.
    task: JoinHandle<()>,
}

impl SignalListener {
    /// Installs SIGINT (and SIGTERM on Unix) for the lifetime of the process.
    ///
    /// Handlers are registered synchronously before this function returns, so
    /// a caller that observes startup side effects (for example the event
    /// database being created) can safely send a signal afterwards.
    pub(crate) fn spawn(controller: std::sync::Arc<ShutdownController>) -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};

            let interrupt = signal(SignalKind::interrupt());
            let terminate = signal(SignalKind::terminate());
            match (interrupt, terminate) {
                (Ok(mut interrupt), Ok(mut terminate)) => Self {
                    task: tokio::spawn(async move {
                        loop {
                            let signal = tokio::select! {
                                _ = interrupt.recv() => ShutdownSignal::SigInt,
                                _ = terminate.recv() => ShutdownSignal::SigTerm,
                            };
                            handle_signal(&controller, signal);
                        }
                    }),
                },
                (Err(error), _) | (_, Err(error)) => {
                    eprintln!("[warn] failed to install signal handlers: {error}");
                    Self {
                        task: tokio::spawn(async {}),
                    }
                }
            }
        }
        #[cfg(not(unix))]
        {
            Self {
                task: tokio::spawn(async move {
                    loop {
                        if tokio::signal::ctrl_c().await.is_err() {
                            break;
                        }
                        handle_signal(&controller, ShutdownSignal::SigInt);
                    }
                }),
            }
        }
    }
}

impl Drop for SignalListener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Applies one OS signal; a forced exit terminates the process from here.
///
/// The diagnostic line is written before committing the state change. The first
/// signal cancels the root token, which can wake the REPL and let `main` exit
/// with the signal code before a later write would run; writing first keeps the
/// message from being lost to that race.
fn handle_signal(controller: &ShutdownController, signal: ShutdownSignal) {
    match controller.classify_next() {
        SignalAction::Cancel => {
            eprintln!(
                "[shutdown] {} received; stopping new turns and draining",
                signal.as_str()
            );
            let _ = std::io::stderr().flush();
            let _ = controller.request_shutdown(signal);
        }
        SignalAction::Force => {
            eprintln!(
                "[shutdown] second {} received; exiting immediately",
                signal.as_str()
            );
            let _ = std::io::stderr().flush();
            let _ = controller.force();
            let _ = std::io::stdout().flush();
            std::process::exit(i32::from(signal.exit_code()));
        }
        SignalAction::Ignore => {}
    }
}
