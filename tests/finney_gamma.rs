//! The gamma reads against finney, read-only (ADR 0030). Runs only with `SN46_FINNEY_URL` set
//! (for example `wss://entrypoint-finney.opentensor.ai:443`); the client never signs here.

use sn46_chain::{ChainClient, GammaReads, live::LiveChain};
use sn46_types::ids::{Hotkey, Netuid};

/// A subnet whose gamma service had spends on 7 Dec 2026 (netuid 64, its published hotkey).
const SERVICE: &str = "5CS3g6nVJM6ouns8n9buN9CzFf2C1YDHVcVGRcxoirKs2xbV";

#[tokio::test]
async fn gamma_totals_read_from_finney() {
    let Ok(url) = std::env::var("SN46_FINNEY_URL") else { return };
    let signer = subxt_signer::sr25519::dev::alice();
    let chain = LiveChain::connect(&url, signer).await.unwrap();
    let head = chain.head().await.unwrap().block;
    let netuid = Netuid::new(64);
    let service: Hotkey = SERVICE.parse().unwrap();
    let counter = chain.subnet_counter_at(netuid, head).await.unwrap();
    let spent = chain.gamma_spent_at(netuid, &service, head).await.unwrap();
    assert!(!spent.is_empty(), "the service has spenders");
    // A spend may be under 0.1 gamma when it empties the deposit: totals are only positive.
    assert!(spent.iter().all(|(_, total)| *total > 0), "every total is a spend");
    assert!(spent.windows(2).all(|w| w[0].0.public_key() < w[1].0.public_key()), "sorted");
    let usd: u64 = spent.iter().map(|(_, t)| t / 1_000_000_000).sum();
    eprintln!(
        "netuid 64 at {} (counter {counter}): {} spenders, about ${usd}",
        head.get(),
        spent.len()
    );
}
