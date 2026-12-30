//! Interactive REPL loop and cancellation-aware stdin reading.

use std::io::{self, IsTerminal, Write};

use jessica_app::RuntimeAssembly;
use jessica_app::shutdown::ShutdownController;
use tokio::io::{AsyncBufReadExt, BufReader, Stdin};

use crate::error::CliError;

/// Reads user requests until EOF, an explicit exit command, or shutdown.
///
/// Once the first signal is observed no new turn is started, even if the signal
/// arrived while a line was being read.
pub(crate) async fn repl(
    runtime: &RuntimeAssembly,
    shutdown: &ShutdownController,
) -> Result<(), CliError> {
    let mut stdin = BufReader::new(tokio::io::stdin());
    loop {
        if shutdown.is_shutting_down() {
            break;
        }
        let Some(line) = read_line(&mut stdin, shutdown).await else {
            break;
        };
        if shutdown.is_shutting_down() {
            break;
        }
        let input = line.trim();
        if input.is_empty() {
            continue;
        }
        if input == "exit" || input == "quit" {
            break;
        }
        if let Err(error) = runtime.run_turn(input.to_owned()).await {
            eprintln!("jessica: {error}");
        }
    }
    Ok(())
}

/// Reads one line from stdin, returning `None` on EOF or shutdown.
///
/// A shutdown signal wakes the pending read immediately instead of waiting for
/// the next newline or EOF.
async fn read_line(stdin: &mut BufReader<Stdin>, shutdown: &ShutdownController) -> Option<String> {
    if io::stdin().is_terminal() {
        print!("> ");
        let _ = io::stdout().flush();
    }

    let mut line = String::new();
    let read = stdin.read_line(&mut line);
    tokio::pin!(read);

    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {
            if io::stdin().is_terminal() {
                println!();
            }
            None
        }
        result = &mut read => match result {
            Ok(0) => None,
            Ok(_) => Some(line),
            Err(error) => {
                eprintln!("[error] failed to read stdin: {error}");
                None
            }
        },
    }
}
