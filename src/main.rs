use std::error::Error;
use std::time::Duration;

use tokio_stream::StreamExt;
use virtax::{
    Arrival, Client, Egress, Ended, Exec, MachineId, Net, RemoveDisks, Typed, Written,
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

/// Wait until Postgres inside the machine answers a trivial query.
async fn wait_for_pg(client: &Client, id: &MachineId) -> Result<(), Box<dyn Error>> {
    for _ in 0..30 {
        let (code, _, _) = run(
            client,
            id,
            &["psql", "-U", "postgres", "-tAc", "select 1"],
            None,
        )
        .await?;
        if code == 0 {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err("Postgres never answered in the fork".into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: dryfork <migration.sql>")?;
    let sql = std::fs::read_to_string(&path)?;
    println!("Testing migration: {path}");

    let client = Client::from_env().await?;

    let machines = client.machines().list().await?;
    let prod = machines
        .iter()
        .find(|m| m.name == "prod")
        .ok_or("no machine named prod")?;

    // Fork prod into an isolated copy
    let network = client.networks().create().name("dryfork").await?;
    let point = client.machine(&prod.id).capture().name("dryfork").await?;
    let disk = client.point(&point.id).boot_disk().await?;
    let fork = match client
        .machines()
        .create_from_point(&point.id, &disk.id)
        .name("dryfork")
        .net(Net::new("eth0", &network.id).egress(Egress::Nothing))
        .wait()
        .await?
    {
        Arrival::Arrived(m) => m,
        other => return Err(format!("the fork did not start: {other:?}").into()),
    };
    println!("Forked prod into {}", fork.id);

    // Run the migration on the fork, behind a 5-second lock timeout
    wait_for_pg(&client, &fork.id).await?;
    let (code, _out, err) = run(
        &client,
        &fork.id,
        &[
            "psql", "-U", "postgres", "-d", "postgres",
            "-v", "ON_ERROR_STOP=1",
            "-c", "SET lock_timeout = '5s'",
            "-f", "-",
        ],
        Some(sql),
    )
    .await?;

    // Verdict
    println!("\n----------------------------------------");
    if code == 0 {
        println!("VERDICT: SAFE — the migration ran without blocking.");
    } else if err.to_lowercase().contains("lock timeout") {
        println!("VERDICT: BLOCKED — the migration waited on a lock and timed out.");
        println!("This migration would stall production right now.");
    } else {
        println!("VERDICT: FAILED — the migration errored.");
        print!("{err}");
    }
    println!("----------------------------------------\n");

    // Clean up the fork
    client.machine(&fork.id).stop().force().wait().await?;
    client.machine(&fork.id).remove().disks(RemoveDisks::Boot).await?;
    client.point(&point.id).remove().await?;
    client.network(&network.id).remove().await?;

    Ok(())
}
