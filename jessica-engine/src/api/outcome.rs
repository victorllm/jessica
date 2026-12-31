use super::*;

/// Observable result of one governed turn.
///
/// This is a successful turn record. A trace that could not be closed is
/// returned as [`EngineError`] instead, never as an outcome with a misleading
/// `Completed` reason.
///
/// ```compile_fail
/// use jessica_engine::{EngineError, TurnOutcome};
///
/// let incomplete = EngineError::TraceIncomplete {
///     turn_id: "turn-1".to_owned(),
///     cause: "disk full".to_owned(),
/// };
/// // An incomplete trace is an error, never a successful outcome.
/// let outcome: TurnOutcome = incomplete;
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct TurnOutcome {
    /// Why the turn stopped.
    pub reason: SessionEndReason,
    /// Conversation after the turn.
    pub messages: Vec<Message>,
    /// Final text produced by the model.
    pub last_output: String,
    /// Index in `messages` where this turn's initial conversation begins.
    pub turn_start: usize,
    /// Stable identifier for this turn.
    pub turn_id: String,
    /// Whether observation output was incomplete.
    ///
    /// This covers a broadcast lag, an observer wait deadline, or a full sensor
    /// queue. It does not indicate that a producer-side trace was incomplete;
    /// successful turns still require the durable `turn_ended` acknowledgement.
    pub lagged: bool,
}
