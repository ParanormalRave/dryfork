mod fork;
mod verdict;

use std::error::Error;
use std::time::Duration;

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

const BLOCKER_SQL: &str = "SELECT bl.pid, coalesce((now() - bl.xact_start)::text, '?'), left(regexp_replace(bl.query, '\\s+', ' ', 'g'), 60) FROM pg_stat_activity act JOIN LATERAL unnest(pg_blocking_pids(act.pid)) AS b(pid) ON true JOIN pg_stat_activity bl ON bl.pid = b.pid WHERE act.application_name = 'dryfork_mig';";

const ROTATE_SQL: &str = "SELECT 'df_' || replace(gen_random_uuid()::text, '-', '') AS newpw \\gset\nALTER ROLE postgres PASSWORD :'newpw';";

/// The normal app query we keep sending while a migration runs.
const LOAD_SQL: &str = include_str!("../load.sql");

/// Counts how many of those queries are stuck behind a lock. Repeats 17 times, every half second.
const WAITING_SQL: &str = "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'pgbench' AND wait_event_type = 'Lock' \\watch i=0.5 c=17\n";

/// The result of testing one migration on one fork.
struct Outcome {
    label: String,
    verdict: Verdict,
    blocker: Option<String>,
    failure: Option<String>,
}

/// Make a fork, test one migration on it, and always delete the fork afterwards.
async fn test_on_fork(
    client: &Client,
    point_id: &PointId,
    label: &str,
    sql: &str,
) -> Result<Outcome, Box<dyn Error>> {
    let fork = Fork::create(client, point_id, label).await?;
    let result = test_migration(client, &fork, label, sql).await;
    let cleaned = fork.destroy().await;

    let outcome = result?;
    cleaned?;
    Ok(outcome)
}

/// Run one migration on a fork while normal app traffic is flowing.
async fn test_migration(
    client: &Client,
    fork: &Fork<'_>,
    label: &str,
    sql: &str,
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
                "-f", "-",
            ],
            Some(sql.to_string()),
        )
        .await
    };

    // 4. Two seconds after that, ask who is blocking it.
    let watcher = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        run(
            client,
            &fork.id,
            &["psql", "-U", "postgres", "-d", "postgres", "-tA", "-F", "|", "-c", BLOCKER_SQL],
            None,
        )
        .await
    };

    // Run all four at the same time and wait for them to finish.
    let (load, waiting, migration, watcher) = tokio::join!(load, waiting, migration, watcher);
    let (code, _out, err) = migration?;
    let (_, blockers, _) = watcher?;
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
    let mut outcome = Outcome { label: label.to_string(), verdict, blocker: None, failure: None };

    if verdict == Verdict::Blocked {
        if let Some(row) = blockers.lines().find(|l| !l.trim().is_empty()) {
            let f: Vec<&str> = row.split('|').collect();
            outcome.blocker = Some(format!(
                "pid {}, open for {}, running: {}",
                f.first().copied().unwrap_or("?"),
                f.get(1).copied().unwrap_or("?"),
                f.get(2).copied().unwrap_or("?"),
            ));
        }
    }
    if verdict == Verdict::Failed {
        outcome.failure = Some(err.trim().to_string());
    }
    Ok(outcome)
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

    let client = Client::from_env().await?;
    let machines = client.machines().list().await?;
    let prod = machines
        .iter()
        .find(|m| m.name == "prod")
        .ok_or("no machine named prod")?;

    // One snapshot of production, shared by every migration we test.
    let point = client.machine(&prod.id).capture().name("dryfork").await?;
    println!("Snapshotted production. Testing {} migration(s) from the same instant.\n", args.len());

    // Test each one. Whatever happens in here, the snapshot is removed below.
    let tests = async {
        let mut outcomes = Vec::new();
        for (path, sql) in &migrations {
            let label = label_of(path);
            println!("→ {label} ({path})");
            outcomes.push(test_on_fork(&client, &point.id, &label, sql).await?);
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
        println!("\n{}: {}", o.label, o.verdict);
        if let Some(b) = &o.blocker {
            println!("  blocked by {b}");
        }
        if let Some(f) = &o.failure {
            println!("  {f}");
        }
    }
    if outcomes.len() > 1 {
        let safe: Vec<&str> = outcomes.iter().filter(|o| o.verdict == Verdict::Safe).map(|o| o.label.as_str()).collect();
        let risky: Vec<&str> = outcomes.iter().filter(|o| matches!(o.verdict, Verdict::Blocked | Verdict::Slow)).map(|o| o.label.as_str()).collect();
        if !safe.is_empty() && !risky.is_empty() {
            println!("\nSafe to ship now: {}", safe.join(", "));
            println!("Would stall production now: {}", risky.join(", "));
        }
    }
    println!("========================================\n");

    Ok(())
}
