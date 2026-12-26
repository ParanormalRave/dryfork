mod fork;
mod report;
mod verdict;

use std::error::Error;
use std::time::Duration;

use tokio::sync::watch::Receiver;
use tokio_stream::StreamExt;
use virtax::{Client, Ended, Exec, MachineId, PointId, Typed, Written};

use fork::Fork;
use verdict::{judge, Verdict};

/// Run a command inside a machine. Returns (exit code, stdout, stderr).
async fn run(
    client: &Client,
    id: &MachineId,
    command: &[&str],
    stdin: Option<String>,
) -> Result<(i32, String, String), Box<dyn Error>> {
    let mut inputs: Vec<Typed> = Vec::new();
    if let Some(s) = stdin {
        inputs.push(Typed::Chunk(s.into_bytes()));
    }
    inputs.push(Typed::End);

    let cmd = command.iter().map(|s| s.to_string());
    let mut stream = client
        .machine(id)
        .exec(Exec::new(cmd), tokio_stream::iter(inputs))
        .await?;

    let mut out = Vec::new();
    let mut err = Vec::new();
    let mut code = -1;
    while let Some(written) = stream.next().await {
        match written? {
            Written::Output(b) => out.extend(b),
            Written::Errors(b) => err.extend(b),
            Written::Exited(Ended::Code(c)) => code = c,
            Written::Exited(Ended::Signal(_)) => code = -1,
            Written::Taken => {}
            _ => {}
        }
    }
    Ok((
        code,
        String::from_utf8_lossy(&out).into_owned(),
        String::from_utf8_lossy(&err).into_owned(),
    ))
}

async fn wait_for_pg(client: &Client, id: &MachineId) -> Result<(), Box<dyn Error>> {
    for _ in 0..30 {
        let (code, _, _) = run(client, id, &["psql", "-U", "postgres", "-tAc", "select 1"], None).await?;
        if code == 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err("Postgres never answered in the fork".into())
}

/// Who is blocking the migration, which lock it wants, and which table they are fighting over.
const BLOCKER_SQL: &str = "
SELECT bl.pid,
       coalesce(nullif(bl.application_name, ''), 'unknown'),
       coalesce(date_trunc('second', now() - bl.xact_start)::text, 'unknown'),
       coalesce((SELECT string_agg(h.mode, ', ') FROM pg_locks h
                 WHERE h.pid = bl.pid AND h.granted AND h.relation = w.relation), 'a lock'),
       coalesce(w.relation::regclass::text, 'unknown'),
       w.mode,
       left(regexp_replace(bl.query, '\\s+', ' ', 'g'), 120)
FROM pg_stat_activity mig
JOIN pg_locks w ON w.pid = mig.pid AND NOT w.granted
JOIN LATERAL unnest(pg_blocking_pids(mig.pid)) AS b(pid) ON true
JOIN pg_stat_activity bl ON bl.pid = b.pid
WHERE mig.application_name = 'dryfork_mig'
ORDER BY bl.xact_start LIMIT 1;";

/// Database size, then every table with the file it is stored in. A new file means a rewrite.
const SHAPE_SQL: &str = "
SELECT pg_database_size(current_database());
SELECT c.oid || ' ' || c.relfilenode FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog', 'information_schema');";

const SOURCE_SQL: &str = "SELECT pg_size_pretty(pg_database_size(current_database())), to_char(now(), 'DD Mon YYYY'), to_char(now(), 'HH24:MI TZ');";

const ROTATE_SQL: &str = "SELECT 'df_' || replace(gen_random_uuid()::text, '-', '') AS newpw \\gset\nALTER ROLE postgres PASSWORD :'newpw';";

/// The normal app query we keep sending while a migration runs.
const LOAD_SQL: &str = include_str!("../load.sql");

/// Counts how many of those queries are stuck behind a lock. Repeats 17 times, every half second.
const WAITING_SQL: &str = "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'pgbench' AND wait_event_type = 'Lock' \\watch i=0.5 c=17\n";

/// The open transaction that stands in the way.
struct Blocker {
    pid: String,
    app: String,
    open_for: String,
    holds: String,
    table: String,
    wants: String,
    query: String,
}

/// What happened when we ended the blocker on a second fork and tried again.
struct Fix {
    pid: String,
    verdict: Verdict,
    stuck: u32,
    sent: u32,
}

/// Everything we learned from testing one migration.
struct Outcome {
    file: String,
    sql: String,
    verdict: Verdict,
    blocker: Option<Blocker>,
    fix: Option<Fix>,
    failure: Option<String>,
    waiting: Vec<u32>,
    stuck: u32,
    sent: u32,
    seconds: f64,
    growth: String,
    rewritten: Option<usize>,
    has_undo: bool,
}

/// Run a read-only query and return its rows as plain text.
async fn ask(client: &Client, id: &MachineId, sql: &str) -> Result<String, Box<dyn Error>> {
    let command = ["psql", "-U", "postgres", "-d", "postgres", "-tA", "-F", "|", "-c", sql];
    let (code, out, err) = run(client, id, &command, None).await?;
    if code != 0 {
        return Err(format!("query failed: {}", err.trim()).into());
    }
    Ok(out)
}

/// Read the output of SHAPE_SQL: the size first, then one line per table.
fn read_shape(text: &str) -> (i64, Vec<&str>) {
    let mut lines = text.lines();
    let size = lines.next().and_then(|l| l.trim().parse().ok()).unwrap_or(0);
    (size, lines.collect())
}

/// Tables that still exist but are now stored in a different file.
fn count_rewrites(before: &[&str], after: &[&str]) -> usize {
    let table = |line: &str| line.split(' ').next().unwrap_or("").to_string();
    before
        .iter()
        .filter(|old| !after.contains(old) && after.iter().any(|new| table(new) == table(old)))
        .count()
}

/// Add up the "Time: 12.3 ms" lines that psql prints.
fn read_seconds(out: &str) -> f64 {
    out.lines()
        .filter_map(|l| l.strip_prefix("Time: ")?.split(' ').next()?.parse::<f64>().ok())
        .sum::<f64>()
        / 1000.0
}

/// Make a fork, test one migration on it, and always delete the fork afterwards.
/// With `end_first`, that process is ended on the fork before the migration runs.
async fn test_on_fork(
    client: &Client,
    point_id: &PointId,
    path: &str,
    sql: &str,
    end_first: Option<&str>,
    stop: &mut Receiver<bool>,
) -> Result<Outcome, Box<dyn Error>> {
    let fork = Fork::create(client, point_id, &label_of(path)).await?;
    let result = tokio::select! {
        result = test_migration(client, &fork, path, sql, end_first) => result,
        _ = stop.wait_for(|stopped| *stopped) => Err("stopped with Ctrl+C".into()),
    };
    let cleaned = fork.destroy().await;

    let outcome = result?;
    cleaned?;
    Ok(outcome)
}

/// Test a migration. If something blocks it, test it again without the blocker.
async fn test_with_fix(
    client: &Client,
    point_id: &PointId,
    path: &str,
    sql: &str,
    stop: &mut Receiver<bool>,
) -> Result<Outcome, Box<dyn Error>> {
    let mut outcome = test_on_fork(client, point_id, path, sql, None, stop).await?;

    if let Some(blocker) = &outcome.blocker {
        let pid = blocker.pid.clone();
        println!("  blocked. Trying again on a new fork, with pid {pid} ended first");
        let retry = test_on_fork(client, point_id, path, sql, Some(&pid), stop).await?;
        outcome.fix = Some(Fix { pid, verdict: retry.verdict, stuck: retry.stuck, sent: retry.sent });
    }
    Ok(outcome)
}

/// Run one migration on a fork while normal app traffic is flowing.
async fn test_migration(
    client: &Client,
    fork: &Fork<'_>,
    path: &str,
    sql: &str,
    end_first: Option<&str>,
) -> Result<Outcome, Box<dyn Error>> {
    wait_for_pg(client, &fork.id).await?;

    // Rotate the fork's password.
    run(
        client,
        &fork.id,
        &["psql", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-f", "-"],
        Some(ROTATE_SQL.to_string()),
    )
    .await?;

    // Only ever on the fork: end the transaction that was in the way.
    if let Some(pid) = end_first {
        let pid: i32 = pid.parse()?;
        ask(client, &fork.id, &format!("SELECT pg_terminate_backend({pid}, 5000);")).await?;
    }

    let before = ask(client, &fork.id, SHAPE_SQL).await?;

    // 1. Normal app traffic: 10 queries a second for 8 seconds.
    let load = run(
        client,
        &fork.id,
        &[
            "pgbench", "-U", "postgres", "-n",
            "-c", "60", "-j", "2", "-R", "10", "-T", "8",
            "-f", "-", "postgres",
        ],
        Some(LOAD_SQL.to_string()),
    );

    // 2. Every half second, count how many of those queries are stuck.
    let waiting = run(
        client,
        &fork.id,
        &["psql", "-U", "postgres", "-d", "postgres", "-tA", "-f", "-"],
        Some(WAITING_SQL.to_string()),
    );

    // 3. The migration, started one second in.
    let migration = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        run(
            client,
            &fork.id,
            &[
                "psql", "-U", "postgres", "-d", "postgres",
                "-v", "ON_ERROR_STOP=1",
                "-c", "SET application_name = 'dryfork_mig'",
                "-c", "SET lock_timeout = '5s'",
                "-c", "\\timing on",
                "-f", "-",
            ],
            Some(sql.to_string()),
        )
        .await
    };

    // 4. Two seconds after that, ask who is blocking it.
    let watcher = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        ask(client, &fork.id, BLOCKER_SQL).await
    };

    // Run all four at the same time and wait for them to finish.
    let (load, waiting, migration, watcher) = tokio::join!(load, waiting, migration, watcher);
    let (code, out, err) = migration?;
    let blockers = watcher?;
    let (load_code, load_out, load_err) = load?;
    let (_, waiting_out, _) = waiting?;

    if load_code != 0 {
        println!("  query load had a problem: {}", load_err.trim());
    }
    let waiting: Vec<u32> = waiting_out.lines().filter_map(|l| l.trim().parse().ok()).collect();
    let stuck = waiting.iter().max().copied().unwrap_or(0);
    let sent: u32 = load_out
        .lines()
        .find_map(|l| l.strip_prefix("number of transactions actually processed: "))
        .and_then(|n| n.split('/').next()?.trim().parse().ok())
        .unwrap_or(0);
    println!("  app queries stuck: {stuck} of {sent}");
    println!("  every half second: {waiting:?}");

    let verdict = judge(code, &err, stuck, sent);

    let after = ask(client, &fork.id, SHAPE_SQL).await?;
    let (size_before, tables_before) = read_shape(&before);
    let (size_after, tables_after) = read_shape(&after);

    let row: Vec<&str> = blockers.lines().next().unwrap_or("").splitn(7, '|').collect();
    let blocker = match row[..] {
        [pid, app, open_for, holds, table, wants, query] if verdict == Verdict::Blocked => Some(Blocker {
            pid: pid.into(),
            app: app.into(),
            open_for: open_for.into(),
            holds: holds.into(),
            table: table.into(),
            wants: wants.into(),
            query: query.into(),
        }),
        _ => None,
    };

    Ok(Outcome {
        file: file_of(path),
        sql: sql.to_string(),
        verdict,
        blocker,
        fix: None,
        failure: (verdict == Verdict::Failed).then(|| err.trim().to_string()),
        waiting,
        stuck,
        sent,
        seconds: read_seconds(&out),
        growth: pretty_size(size_after - size_before),
        rewritten: (code == 0).then(|| count_rewrites(&tables_before, &tables_after)),
        has_undo: std::path::Path::new(path).with_extension("down.sql").exists(),
    })
}

fn pretty_size(bytes: i64) -> String {
    match bytes {
        b if b <= 0 => "None".to_string(),
        b if b < 1024 * 1024 => format!("{} KB", b / 1024),
        b => format!("{:.1} MB", b as f64 / 1024.0 / 1024.0),
    }
}

fn file_of(path: &str) -> String {
    std::path::Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("migration.sql")
        .to_string()
}

fn label_of(path: &str) -> String {
    std::path::Path::new(path)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("migration")
        .to_string()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() {
        return Err("usage: dryfork <migration.sql> [other.sql]".into());
    }

    // Read every file first, so a wrong path stops us before we touch production.
    let mut migrations = Vec::new();
    for path in &args {
        let sql = std::fs::read_to_string(path).map_err(|e| format!("can't read {path}: {e}"))?;
        migrations.push((path, sql));
    }

    // The first Ctrl+C asks us to stop and clean up. A second one quits at once.
    let (stop_now, mut stop) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            println!("\nStopping. Deleting the fork and snapshot first...");
            let _ = stop_now.send(true);
        }
        if tokio::signal::ctrl_c().await.is_ok() {
            std::process::exit(130);
        }
    });

    let client = Client::from_env().await?;
    let machines = client.machines().list().await?;
    let prod = machines
        .iter()
        .find(|m| m.name == "prod")
        .ok_or("no machine named prod")?;

    let facts = ask(&client, &prod.id, SOURCE_SQL).await?;
    let facts: Vec<&str> = facts.trim().split('|').collect();

    // One snapshot of production, shared by every migration we test.
    let point = client.machine(&prod.id).capture().name("dryfork").await?;
    println!("Snapshotted production. Testing {} migration(s) from the same instant.\n", args.len());

    // Test each one. Whatever happens in here, the snapshot is removed below.
    let tests = async {
        let mut outcomes = Vec::new();
        for (path, sql) in &migrations {
            println!("→ {path}");
            outcomes.push(test_with_fix(&client, &point.id, path, sql, &mut stop).await?);
        }
        Ok::<_, Box<dyn Error>>(outcomes)
    }
    .await;
    let removed = client.point(&point.id).remove().await;
    let outcomes = tests?;
    removed?;

    // Report
    println!("\n========================================");
    println!("RESULTS (same production state, same instant)");
    println!("========================================");
    for o in &outcomes {
        println!("\n{}: {}", o.file, o.verdict);
        if let Some(b) = &o.blocker {
            println!("  blocked by pid {}, open for {}, running: {}", b.pid, b.open_for, b.query);
        }
        if let Some(f) = &o.fix {
            println!("  if pid {} is ended first: {}, {} of {} app queries stuck", f.pid, f.verdict, f.stuck, f.sent);
        }
        if let Some(f) = &o.failure {
            println!("  {f}");
        }
    }
    if outcomes.len() > 1 {
        let safe: Vec<&str> = outcomes.iter().filter(|o| o.verdict == Verdict::Safe).map(|o| o.file.as_str()).collect();
        let risky: Vec<&str> = outcomes.iter().filter(|o| matches!(o.verdict, Verdict::Blocked | Verdict::Slow)).map(|o| o.file.as_str()).collect();
        if !safe.is_empty() && !risky.is_empty() {
            println!("\nSafe to ship now: {}", safe.join(", "));
            println!("Would stall production now: {}", risky.join(", "));
        }
    }
    println!("========================================\n");

    let source = report::Source {
        db_size: facts.first().unwrap_or(&"unknown").to_string(),
        date: facts.get(1).unwrap_or(&"").to_string(),
        time: facts.get(2).unwrap_or(&"").to_string(),
        snapshot: point.id.to_string(),
    };
    report::write("report.html", &source, &outcomes)?;
    println!("Wrote report.html");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_file_for_the_same_table_is_a_rewrite() {
        assert_eq!(count_rewrites(&["1 10", "2 20"], &["1 10", "2 99"]), 1);
    }

    #[test]
    fn new_and_dropped_tables_are_not_rewrites() {
        assert_eq!(count_rewrites(&["1 10", "2 20"], &["1 10", "3 30"]), 0);
    }

    #[test]
    fn timing_lines_are_added_up() {
        assert_eq!(read_seconds("ALTER TABLE\nTime: 1500.0 ms (00:01.500)\nTime: 500.0 ms\n"), 2.0);
    }
}
