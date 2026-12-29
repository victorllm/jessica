//! Log writers for stderr, rotating files, and the bounded ring buffer.

use std::collections::VecDeque;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use tracing_subscriber::fmt::MakeWriter;

/// Bounded in-memory log buffer used by the `ring` sink and diagnostics.
#[derive(Debug, Clone)]
pub struct RingBuffer {
    capacity: usize,
    state: Arc<Mutex<RingState>>,
}

#[derive(Debug)]
struct RingState {
    entries: VecDeque<String>,
    partial: String,
}

impl RingBuffer {
    /// Creates a ring buffer that retains at most `capacity` lines.
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            state: Arc::new(Mutex::new(RingState {
                entries: VecDeque::with_capacity(capacity.max(1)),
                partial: String::new(),
            })),
        }
    }

    /// Returns the maximum number of retained lines.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns a snapshot of retained lines in chronological order.
    pub fn snapshot(&self) -> Vec<String> {
        let state = self.lock_state();
        state.entries.iter().cloned().collect()
    }

    /// Returns the number of currently retained lines.
    pub fn len(&self) -> usize {
        self.lock_state().entries.len()
    }

    /// Returns whether the buffer currently contains no lines.
    pub fn is_empty(&self) -> bool {
        self.lock_state().entries.is_empty()
    }

    /// Removes every retained line.
    pub fn clear(&self) {
        let mut state = self.lock_state();
        state.entries.clear();
        state.partial.clear();
    }

    fn append_bytes(&self, bytes: &[u8]) {
        let mut state = self.lock_state();
        for character in String::from_utf8_lossy(bytes).chars() {
            if character == '\n' {
                let line = std::mem::take(&mut state.partial);
                if state.entries.len() == self.capacity {
                    state.entries.pop_front();
                }
                state.entries.push_back(line);
            } else {
                state.partial.push(character);
            }
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, RingState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// File writer that rotates to one `.1` backup when the configured size is
/// exceeded.
#[derive(Debug, Clone)]
pub(crate) struct RotatingFileWriter {
    path: Arc<PathBuf>,
    max_bytes: u64,
    state: Arc<Mutex<FileState>>,
}

#[derive(Debug)]
struct FileState {
    file: std::fs::File,
    written: u64,
}

impl RotatingFileWriter {
    pub(crate) fn open(path: &Path, max_bytes: u64) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        let written = file.metadata().map(|metadata| metadata.len()).unwrap_or(0);
        Ok(Self {
            path: Arc::new(path.to_path_buf()),
            max_bytes,
            state: Arc::new(Mutex::new(FileState { file, written })),
        })
    }

    fn write_bytes(&self, bytes: &[u8]) -> io::Result<usize> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.max_bytes > 0
            && state.written > 0
            && state.written + bytes.len() as u64 > self.max_bytes
        {
            let _ = state.file.flush();
            let backup = backup_path(&self.path);
            if backup.exists() {
                let _ = std::fs::remove_file(&backup);
            }
            if std::fs::rename(self.path.as_path(), &backup).is_ok()
                && let Ok(file) = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(self.path.as_path())
            {
                state.file = file;
                state.written = 0;
            }
        }
        state.file.write_all(bytes)?;
        state.written += bytes.len() as u64;
        Ok(bytes.len())
    }

    fn flush(&self) -> io::Result<()> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .file
            .flush()
    }
}

fn backup_path(path: &Path) -> PathBuf {
    let mut backup = path.as_os_str().to_os_string();
    backup.push(".1");
    PathBuf::from(backup)
}

/// Uniform writer selected by [`super::LogSink`].
#[derive(Debug, Clone)]
pub(crate) enum LogWriter {
    Stderr,
    File(RotatingFileWriter),
    Ring(RingBuffer),
}

impl<'a> MakeWriter<'a> for LogWriter {
    type Writer = LogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

impl Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Self::Stderr => {
                io::stderr().write_all(bytes)?;
                Ok(bytes.len())
            }
            Self::File(writer) => writer.write_bytes(bytes),
            Self::Ring(ring) => {
                ring.append_bytes(bytes);
                Ok(bytes.len())
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Stderr => io::stderr().flush(),
            Self::File(writer) => writer.flush(),
            Self::Ring(_) => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_lines(path: &Path) -> Vec<String> {
        std::fs::read_to_string(path)
            .expect("log file readable")
            .lines()
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn ring_buffer_keeps_only_the_latest_lines() {
        let ring = RingBuffer::new(3);
        for line in ["one\n", "two\n", "three\n", "four\n"] {
            ring.append_bytes(line.as_bytes());
        }
        assert_eq!(ring.snapshot(), vec!["two", "three", "four"]);
        assert_eq!(ring.len(), 3);
    }

    #[test]
    fn rotating_file_writer_rolls_over_at_the_size_limit() {
        let directory = std::env::temp_dir().join(format!(
            "jessica-observability-writer-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).expect("temp dir");
        let path = directory.join("jessica.log");
        let writer = RotatingFileWriter::open(&path, 40).expect("open");
        for index in 0..5 {
            writer
                .write_bytes(format!("line-{index}-0123456789\n").as_bytes())
                .expect("write");
        }
        writer.flush().expect("flush");
        let backup = backup_path(&path);
        assert!(backup.is_file(), "rotation must create a .1 backup");
        let current = parse_lines(&path);
        let rotated = parse_lines(&backup);
        assert!(current.iter().any(|line| line.contains("line-4")));
        assert!(rotated.iter().any(|line| line.contains("line-2")));
        let _ = std::fs::remove_dir_all(directory);
    }
}
