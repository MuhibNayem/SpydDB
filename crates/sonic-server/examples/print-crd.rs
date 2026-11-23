//! Print the CustomResourceDefinition a cluster applies, so the manifest that
//! ships is the one the code describes rather than a copy that can drift.
//!
//!     cargo run -p sonic-server --example print-crd > deploy/kubernetes/crd.yaml

use kube::CustomResourceExt;
use sonic_server::operator::SonicDbCluster;

fn main() {
    let crd = SonicDbCluster::crd();
    print!(
        "{}",
        serde_yaml::to_string(&crd).expect("the CRD can be written as YAML")
    );
}
