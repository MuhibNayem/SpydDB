//! The SonicDB Kubernetes operator.
//!
//! It watches `SonicDbCluster` resources and reconciles each one into a Secret
//! holding the engine's configuration, a headless Service and a StatefulSet
//! whose pods each own a volume.
//!
//! The operator uses the client configuration Kubernetes itself gives a pod —
//! the mounted service account token and `KUBERNETES_SERVICE_HOST` — or the
//! kubeconfig named by `KUBECONFIG` when it runs outside a cluster, which is how
//! it is tested.
//!
//! ```sh
//! sonicdb-operator
//! ```

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("sonicdb-operator: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    let client = kube::Client::try_default()
        .await
        .map_err(|error| format!("the cluster cannot be reached: {error}"))?;
    println!("sonicdb-operator: watching SonicDbCluster resources");
    sonic_server::operator::run(client).await
}
