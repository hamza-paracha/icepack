use anyhow::{Result, ensure};
use icepack::{Metrics, Pipeline};
use icepack_ingest::kafka::Kafka;
use tokio::time::{Duration, Instant, sleep_until};

pub async fn run(
    source: Kafka,
    mut pipe: Pipeline,
    limit: Option<u64>,
    latency: u64,
) -> Result<Metrics> {
    ensure!(
        (1..=86_400_000).contains(&latency),
        "max latency must be between 1 ms and one day"
    );
    let latency = Duration::from_millis(latency);
    let mut deadline = Instant::now() + latency;
    let signal = tokio::signal::ctrl_c();
    tokio::pin!(signal);
    let mut seen = 0;
    while limit.is_none_or(|n| seen < n) {
        tokio::select! {
            biased;
            result = &mut signal => { result?; break; }
            _ = sleep_until(deadline), if pipe.pending() => {
                source.pause()?;
                pipe.publish()?;
                source.resume()?;
            }
            d = source.next() => {
                if !pipe.pending() { deadline=Instant::now()+latency; }
                pipe.push(d?, |paused| if paused {source.pause()} else {source.resume()})?;
                seen+=1;
            }
        }
    }
    pipe.finish()
}
