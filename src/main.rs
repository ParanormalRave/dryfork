use std::error::Error;
use std::time::Duration;

use tokio_stream::StreamExt;
use virtax::{
    Arrival, Client, Egress, Ended, Exec, MachineId, Net, PointId, RemoveDisks, Typed, Written,
};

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

/// The result of testing one migration on one fork.
struct Outcome {
    label: String,
    verdict: String,
    blocker: Option<String>,
    failure: Option<String>,
}

/// Fork the given point, run one migration on the fork, and report. Cleans up its fork.
async fn test_on_fork(
    client: &Client,
    point_id: &PointId,
    label: &str,
    sql: &str,
) -> Result<Outcome, Box<dyn Error>> {
    let network = client.networks().create().name(format!("dryfork-{label}")).await?;
    let disk = client.point(point_id).boot_disk().await?;
    let fork = match client
        .machines()
        .create_from_point(point_id, &disk.id)
        .name(format!("dryfork-{label}"))
        .net(Net::new("eth0", &network.id).egress(Egress::Nothing))
        .wait()
        .await?
    {
        Arrival::Arrived(m) => m,
        other => return Err(format!("fork for {label} did not start: {other:?}").into()),
    };
    wait_for_pg(client, &fork.id).await?;

    // Rotate the fork's password.
    run(
        client,
        &fork.id,
        &["psql", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-f", "-"],
        Some(ROTATE_SQL.to_string()),
    )
    .await?;

    // Run the migration and watch for a blocker at the same time.
    let migration = run(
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
    );
    let watcher = async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        run(
            client,
            &fork.id,
            &["psql", "-U", "postgres", "-d", "postgres", "-tA", "-F", "|", "-c", BLOCKER_SQL],
            None,
        )
        .await
    };
    let (migration, watcher) = tokio::join!(migration, watcher);
    let (code, _out, err) = migration?;
    let (_, blockers, _) = watcher?;

    let mut outcome = Outcome {
        label: label.to_string(),
        verdict: String::new(),
        blocker: None,
        failure: None,
    };
    if code == 0 {
        outcome.verdict = "SAFE".into();
    } else if err.to_lowercase().contains("lock timeout") {
        outcome.verdict = "BLOCKED".into();
        let row = blockers.lines().find(|l| !l.trim().is_empty());
        if let Some(row) = row {
            let f: Vec<&str> = row.split('|').collect();
            outcome.blocker = Some(format!(
                "pid {}, open for {}, running: {}",
                f.first().copied().unwrap_or("?"),
                f.get(1).copied().unwrap_or("?"),
                f.get(2).copied().unwrap_or("?"),
            ));
        }
    } else {
        outcome.verdict = "FAILED".into();
        outcome.failure = Some(err.trim().to_string());
    }

    // Clean up this fork.
    client.machine(&fork.id).stop().force().wait().await?;
    client.machine(&fork.id).remove().disks(RemoveDisks::Boot).await?;
    client.network(&network.id).remove().await?;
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

    let client = Client::from_env().await?;
    let machines = client.machines().list().await?;
    let prod = machines
        .iter()
        .find(|m| m.name == "prod")
        .ok_or("no machine named prod")?;

    // One snapshot of production, shared by every migration we test.
    let point = client.machine(&prod.id).capture().name("dryfork").await?;
    println!("Snapshotted production. Testing {} migration(s) from the same instant.\n", args.len());

    let mut outcomes = Vec::new();
    for path in &args {
        let sql = std::fs::read_to_string(path)?;
        let label = label_of(path);
        println!("→ {label} ({path})");
        outcomes.push(test_on_fork(&client, &point.id, &label, &sql).await?);
    }
    client.point(&point.id).remove().await?;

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
        let safe: Vec<&str> = outcomes.iter().filter(|o| o.verdict == "SAFE").map(|o| o.label.as_str()).collect();
        let blocked: Vec<&str> = outcomes.iter().filter(|o| o.verdict == "BLOCKED").map(|o| o.label.as_str()).collect();
        if !safe.is_empty() && !blocked.is_empty() {
            println!("\nSafe to ship now: {}", safe.join(", "));
            println!("Would stall production now: {}", blocked.join(", "));
        }
    }
    println!("========================================\n");

    Ok(())
}
