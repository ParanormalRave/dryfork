use std::error::Error;

use serde_json::{json, Value};

use crate::verdict::Verdict;
use crate::Outcome;

/// The finished page design. We only swap in the numbers.
const TEMPLATE: &str = include_str!("report.html");

/// Facts about production, read once before testing.
pub struct Source {
    pub db_size: String,
    pub date: String,
    pub time: String,
    pub snapshot: String,
}

/// Fill the page with real results and save it.
pub fn write(path: &str, source: &Source, outcomes: &[Outcome]) -> Result<(), Box<dyn Error>> {
    std::fs::write(path, render(source, outcomes))?;
    Ok(())
}

fn render(source: &Source, outcomes: &[Outcome]) -> String {
    let data = json!({
        "date": source.date,
        "time": source.time,
        "db_size": source.db_size,
        "sample_every": 0.5,
        "migration_starts": 1,
        "steps": [
            ["Snapshot", "virtax saves the whole running machine"],
            ["Fork", "virtax copies it with its locks still held"],
            ["Isolate", "No network access out"],
            ["New password", "Not shared with production"],
            ["Migrate", "Stops after a 5 s lock wait"],
            ["Verdict", "Names whatever blocks it"],
            ["Clean up", "Every copy is deleted"],
        ],
        "footer": [
            "Source: prod",
            format!("Snapshot: {}", source.snapshot),
            "Migrations ran as: postgres",
            "Migrations ran on copies, never on production",
        ],
        "migrations": outcomes.iter().map(migration).collect::<Vec<Value>>(),
    });
    // "<" is escaped so SQL or an error message can never break out of the page.
    TEMPLATE.replace("__DATA__", &data.to_string().replace('<', "\\u003c"))
}

/// The one-word verdict the page uses.
fn word(verdict: Verdict) -> &'static str {
    match verdict {
        Verdict::Safe => "SAFE",
        Verdict::Slow => "SLOW",
        Verdict::Blocked => "BLOCKED",
        Verdict::Failed => "FAILED",
        Verdict::Unknown => "UNKNOWN",
    }
}

/// Everything the page shows about one migration.
fn migration(o: &Outcome) -> Value {
    let file = &o.file;
    let table = o.blocker.as_ref().map_or("a table", |b| b.table.as_str());
    let (headline, reason, next) = match o.verdict {
        Verdict::Safe => (
            format!("`{file}` is safe to run"),
            format!("It finished, and none of the {} app queries got stuck behind it.", o.sent),
            vec![
                "Run it on production with the same `lock_timeout` of 5 s.".to_string(),
                "Run it soon. New transactions can change this result.".to_string(),
            ],
        ),
        Verdict::Slow => (
            format!("`{file}` works, but it freezes the app"),
            format!("It finished, but {} app queries were stuck while it ran.", o.stuck),
            vec![
                "Split it into smaller steps, or run it when the app is quiet.".to_string(),
                "Run Dryfork again after you change it.".to_string(),
            ],
        ),
        Verdict::Blocked => (
            format!("Do not run `{file}` yet"),
            format!("It is waiting for `{table}`, which an open transaction is still using. While it waited, {} app queries got stuck behind it.", o.stuck),
            vec![
                match (&o.blocker, &o.fix) {
                    (Some(b), Some(f)) if f.verdict == Verdict::Safe => format!(
                        "Let pid {} finish, or end it. We ended it on a copy, and the migration then ran safely. Ending it throws away its unsaved work.",
                        b.pid
                    ),
                    (Some(b), _) => format!("Let pid {} finish, or ask its owner to close it.", b.pid),
                    _ => "Find the open transaction and let it finish.".to_string(),
                },
                "Run Dryfork again to check that the table is free.".to_string(),
                "Keep `lock_timeout` set on production, so it gives up instead of freezing the app.".to_string(),
            ],
        ),
        Verdict::Failed => (
            format!("`{file}` does not work"),
            "Postgres refused it, so it would fail on production too.".to_string(),
            vec!["Fix the error, then run Dryfork again.".to_string()],
        ),
        Verdict::Unknown => (
            format!("`{file}` was not really tested"),
            "It finished, but no app queries ran beside it, so this proves nothing.".to_string(),
            vec!["Check `load.sql`, then run Dryfork again.".to_string()],
        ),
    };

    json!({
        "file": file,
        "verdict": word(o.verdict),
        "headline": headline,
        "reason": reason,
        "next": next,
        "finished": o.failure.is_none() && o.verdict != Verdict::Blocked,
        "duration": o.seconds,
        "freeze": o.waiting.iter().filter(|n| **n > 0).count() as f64 * 0.5,
        "sent": o.sent,
        "stuck": o.stuck,
        "waiting": o.waiting,
        "growth": o.growth,
        "error": o.failure,
        "sql": o.sql.trim(),
        "blocker": o.blocker.as_ref().map(|b| json!({
            "pid": b.pid, "app": b.app, "open_for": b.open_for,
            "holds": b.holds, "table": b.table, "query": b.query,
        })),
        "fix": o.fix.as_ref().map(|f| json!({
            "pid": f.pid, "verdict": word(f.verdict), "stuck": f.stuck, "sent": f.sent,
        })),
        "checks": checks(o),
    })
}

/// Things people forget to check before running a migration.
fn checks(o: &Outcome) -> Vec<Value> {
    let mut list = Vec::new();
    if let Some(b) = &o.blocker {
        list.push(json!({
            "name": "Lock it needs", "value": b.wants, "warn": true,
            "note": format!("It cannot start until it gets this lock on `{}`.", b.table),
        }));
    }
    list.push(match o.rewritten {
        Some(0) => json!({ "name": "Table rewrite", "value": "No", "note": "No existing table was rewritten." }),
        Some(n) => json!({
            "name": "Table rewrite", "value": format!("{n} rewritten"), "warn": true,
            "note": "Postgres rebuilt the whole table. This gets slower as the table grows.",
        }),
        None => json!({
            "name": "Table rewrite", "value": "Not known", "warn": true,
            "note": "The migration did not finish, so this could not be measured.",
        }),
    });
    list.push(if o.has_undo {
        json!({ "name": "Undo script", "value": "Found", "note": "It was not tested, only found." })
    } else {
        json!({
            "name": "Undo script", "value": "None found", "warn": true,
            "note": format!("Add `{}` so you can reverse this quickly.", o.file.replace(".sql", ".down.sql")),
        })
    });
    list
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(sql: &str) -> Outcome {
        Outcome {
            file: "x.sql".into(),
            sql: sql.into(),
            verdict: Verdict::Safe,
            blocker: None,
            fix: None,
            failure: None,
            waiting: vec![0; 17],
            stuck: 0,
            sent: 69,
            seconds: 0.01,
            growth: "0 bytes".into(),
            rewritten: Some(0),
            has_undo: false,
        }
    }

    fn page(o: Outcome) -> String {
        let source = Source {
            db_size: "7 MB".into(), date: "26 Dec 2026".into(), time: "16:00 UTC".into(), snapshot: "s1".into(),
        };
        render(&source, &[o])
    }

    #[test]
    fn real_numbers_reach_the_page() {
        let html = page(outcome("SELECT 1;"));
        assert!(html.contains(r#""sent":69"#));
        assert!(!html.contains("__DATA__"));
    }

    #[test]
    fn sql_cannot_break_out_of_the_page() {
        let html = page(outcome("-- </script><script>alert(1)</script>"));
        assert!(!html.contains("<script>alert(1)"));
    }
}
