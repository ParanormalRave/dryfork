use std::error::Error;

use virtax::{Arrival, Client, Egress, MachineId, Net, NetworkId, PointId, RemoveDisks};

/// A private copy of production. It owns its machine and its network.
pub struct Fork<'a> {
    client: &'a Client,
    network: NetworkId,
    pub id: MachineId,
}

impl<'a> Fork<'a> {
    /// Start a copy from a snapshot, with no way out to the network.
    pub async fn create(
        client: &'a Client,
        point: &PointId,
        label: &str,
    ) -> Result<Fork<'a>, Box<dyn Error>> {
        let name = format!("dryfork-{label}");
        let network = client.networks().create().name(name.clone()).await?.id;

        match Self::start(client, point, &network, name).await {
            Ok(id) => Ok(Fork { client, network, id }),
            Err(e) => {
                // The copy never started, so don't leave its network behind.
                let _ = client.network(&network).remove().await;
                Err(e)
            }
        }
    }

    async fn start(
        client: &Client,
        point: &PointId,
        network: &NetworkId,
        name: String,
    ) -> Result<MachineId, Box<dyn Error>> {
        let disk = client.point(point).boot_disk().await?;
        let arrival = client
            .machines()
            .create_from_point(point, &disk.id)
            .name(name)
            .net(Net::new("eth0", network).egress(Egress::Nothing))
            .wait()
            .await?;
        match arrival {
            Arrival::Arrived(machine) => Ok(machine.id),
            other => Err(format!("the fork did not start: {other:?}").into()),
        }
    }

    /// Delete the copy. Takes `self`, so nobody can use the fork after this.
    pub async fn destroy(self) -> Result<(), Box<dyn Error>> {
        self.client.machine(&self.id).stop().force().wait().await?;
        self.client.machine(&self.id).remove().disks(RemoveDisks::Boot).await?;
        self.client.network(&self.network).remove().await?;
        Ok(())
    }
}
