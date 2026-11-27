mod simulation;
mod singleflight;

#[cfg(test)]
mod tests;

use simulation::run_batch;

#[tokio::main]
async fn main() {
    let requests = 100;
    let baseline = run_batch(requests, false).await;
    let merged = run_batch(requests, true).await;

    println!("baseline     requests={requests} upstream_calls={baseline} ok={requests}");
    println!("singleflight requests={requests} upstream_calls={merged} ok={requests}");
}
