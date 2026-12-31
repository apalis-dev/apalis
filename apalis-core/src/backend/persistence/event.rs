use crate::{backend::TaskResult, task::task_id::TaskId};

/// An opaque, backend-generated identity for a single task claim.
///
/// Durable backends can attach this to the task's execution extensions. The
/// persistence layer captures it before executing user code so a delayed event
/// cannot accidentally refer to a later claim of the same task.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClaimToken(pub String);

/// A message representing a state transition or event for a task within
/// the task processing system.
///
/// `Res` is the task's associated output/payload type, and `Id` is the
/// underlying identifier type used to uniquely reference a task.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum TaskEvent<Res> {
    /// Signals that a task has finished processing, carrying its result.
    ///
    /// This is sent once a worker has finished executing a task,
    /// regardless of whether it succeeded or failed — the outcome itself
    /// is encoded in [`TaskResult`].
    Complete(TaskResult<Res>),

    /// Requests that a lock has been acquired on the given
    /// task, preventing other workers from picking it up concurrently.
    Lock {
        /// The identifier of the task being locked.
        task_id: TaskId,
    },

    /// Releases a previously acquired lock on the given task, making it
    /// available for other workers to claim.
    ///
    /// This is typically sent after a task completes, fails, or its lock
    /// needs to be freed without marking the task as complete (e.g. on
    /// worker shutdown).
    Release {
        /// The identifier of the task whose lock is being released.
        task_id: TaskId,
    },

    /// Requests that the given task be cancelled.
    ///
    /// This may be sent before a task has started, or while it is in
    /// progress, depending on what the consuming system supports.
    Cancel {
        /// The identifier of the task being cancelled.
        task_id: TaskId,
    },

    // Keep new variants after the existing ones so ordinal-based Serde
    // formats preserve the original variant indices.
    /// Completes the particular claim represented by `claim_token`.
    CompleteClaimed {
        /// The outcome of this execution.
        result: TaskResult<Res>,
        /// The backend-generated claim identity.
        claim_token: ClaimToken,
    },

    /// Requests a lock transition for a particular existing claim.
    LockClaimed {
        /// The identifier of the task being locked.
        task_id: TaskId,
        /// The backend-generated claim identity.
        claim_token: ClaimToken,
    },
}
