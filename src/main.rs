use std::error::Error;
use std::time::Instant;

use virtax::{Arrival, Client, Egress, Net, RemoveDisks};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let client = Client::from_env().await?;

    let machines = client.machines().list().await?;
    let prod = machines
        .iter()
        .find(|machine| machine.name == "prod")
        .ok_or("no machine named prod")?;
    println!("found prod: {}", prod.id);

    let started = Instant::now();
    let network = client.networks().create().name("dryfork").await?;
    let point = client.machine(&prod.id).capture().name("dryfork").await?;
    let disk = client.point(&point.id).boot_disk().await?;
    println!("snapshot ready: {}", point.id);

    let arrival = client
        .machines()
        .create_from_point(&point.id, &disk.id)
        .name("dryfork")
        .net(Net::new("eth0", &network.id).egress(Egress::Nothing))
        .wait()
        .await?;
    let fork = match arrival {
        Arrival::Arrived(machine) => machine,
        other => return Err(format!("the fork did not start: {other:?}").into()),
    };
    println!("fork running: {} after {:.2?}", fork.id, started.elapsed());

    println!("press Enter to delete the fork");
    std::io::stdin().read_line(&mut String::new())?;
    client.machine(&fork.id).stop().force().wait().await?;
    client.machine(&fork.id).remove().disks(RemoveDisks::Boot).await?;
    client.point(&point.id).remove().await?;
    client.network(&network.id).remove().await?;
    println!("cleaned up");
    Ok(())
}
