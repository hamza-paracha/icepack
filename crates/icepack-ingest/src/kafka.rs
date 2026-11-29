use anyhow::{Context, Result, ensure};
use icepack_state::Event;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};

use crate::{Delivery, MAX_FRAME};

pub struct Kafka {
    // pause/resume can attach native partition references to this list.
    // Rust drops fields in declaration order: release them before the client.
    assignment: TopicPartitionList,
    consumer: StreamConsumer,
}

impl Kafka {
    pub fn connect(brokers: &str, topic: &str, partition: i32, last: i64) -> Result<Self> {
        ensure!(partition >= 0, "negative Kafka partition");
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", "icepack-manual")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .set("isolation.level", "read_committed")
            .set("queued.max.messages.kbytes", "1024")
            .create()?;
        let mut assignment = TopicPartitionList::new();
        let next = if last < 0 {
            Offset::Beginning
        } else {
            Offset::Offset(last.checked_add(1).context("offset exhausted")?)
        };
        assignment.add_partition_offset(topic, partition, next)?;
        consumer.assign(&assignment)?;
        Ok(Self {
            consumer,
            assignment,
        })
    }

    pub fn pause(&self) -> Result<()> {
        Ok(self.consumer.pause(&self.assignment)?)
    }
    pub fn resume(&self) -> Result<()> {
        Ok(self.consumer.resume(&self.assignment)?)
    }

    pub async fn next(&self) -> Result<Delivery> {
        let msg = self.consumer.recv().await?;
        let payload = msg.payload().context("Kafka record has no CDC envelope")?;
        ensure!(payload.len() <= MAX_FRAME, "oversized Kafka record");
        let event: Event = serde_json::from_slice(payload)?;
        event.validate()?;
        Ok(Delivery {
            offset: msg.offset(),
            event,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Simulation;
    use rdkafka::{
        mocking::MockCluster,
        producer::{FutureProducer, FutureRecord},
    };
    use std::time::Duration;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn assigned_partition_resumes_at_the_next_transport_offset() -> Result<()> {
        let mock = MockCluster::new(1)?;
        let addr = mock.bootstrap_servers();
        mock.create_topic("changes", 2, 1)?;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &addr)
            .set("message.timeout.ms", "5000")
            .create()?;
        let sim = Simulation {
            seed: 1,
            partition: 1,
            keys: 5,
            window: 3,
            drift_at: 1,
        };
        for n in 0..3 {
            let json = serde_json::to_string(&sim.at(n)?.event)?;
            producer
                .send(
                    FutureRecord::to("changes")
                        .key("k")
                        .partition(1)
                        .payload(&json),
                    Duration::from_secs(2),
                )
                .await
                .map_err(|(e, _)| e)?;
        }
        for last in [-1, 0, 1] {
            let k = Kafka::connect(&addr, "changes", 1, last)?;
            k.pause()?;
            k.resume()?;
            let d = tokio::time::timeout(Duration::from_secs(10), k.next()).await??;
            assert_eq!(d.offset, last + 1);
            assert_eq!(d.event, sim.at(last + 1)?.event);
        }
        Ok(())
    }
}
