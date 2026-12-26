use std::fmt;

/// What we tell the user about a migration.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Verdict {
    Safe,
    Slow,
    Blocked,
    Failed,
    Unknown,
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let text = match self {
            Verdict::Safe => "SAFE",
            Verdict::Slow => "SLOW (it finished, but app queries froze while it ran)",
            Verdict::Blocked => "BLOCKED",
            Verdict::Failed => "FAILED",
            Verdict::Unknown => "UNKNOWN (the app traffic never ran, so this proves nothing)",
        };
        write!(f, "{text}")
    }
}

/// Decide the verdict from what we measured.
pub fn judge(exit_code: i32, error: &str, stuck: u32, sent: u32) -> Verdict {
    if exit_code != 0 {
        if error.to_lowercase().contains("lock timeout") {
            return Verdict::Blocked;
        }
        return Verdict::Failed;
    }
    if sent == 0 {
        return Verdict::Unknown;
    }
    if stuck > 0 {
        return Verdict::Slow;
    }
    Verdict::Safe
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finished_with_nothing_stuck_is_safe() {
        assert_eq!(judge(0, "", 0, 74), Verdict::Safe);
    }

    #[test]
    fn finished_but_froze_the_app_is_not_safe() {
        assert_eq!(judge(0, "", 40, 74), Verdict::Slow);
    }

    #[test]
    fn lock_timeout_is_blocked() {
        let error = "ERROR:  canceling statement due to lock timeout";
        assert_eq!(judge(3, error, 46, 74), Verdict::Blocked);
    }

    #[test]
    fn broken_sql_is_failed() {
        assert_eq!(judge(3, "ERROR:  syntax error", 0, 74), Verdict::Failed);
    }

    #[test]
    fn no_app_traffic_is_never_safe() {
        assert_eq!(judge(0, "", 0, 0), Verdict::Unknown);
    }
}
