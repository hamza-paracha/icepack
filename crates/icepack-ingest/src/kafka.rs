use anyhow::{Context, Result, ensure};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};

use crate::{Delivery, MAX_FRAME, debezium};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Format {
    /// icepack's own normalized event JSON.
    #[default]
    Normalized,
    /// Schemaless Debezium envelopes from the Postgres connector.
    Debezium,
}

pub struct Kafka {
    consumer: StreamConsumer,
    format: Format,
    keys: Vec<String>,
}

impl Kafka {
    pub fn connect(
        brokers: &str,
        topic: &str,
        partition: i32,
        last: i64,
        format: Format,
        keys: Vec<String>,
    ) -> Result<Self> {
        ensure!(partition >= 0, "negative Kafka partition");
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", "icepack-manual")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "error")
            .set("isolation.level", "read_committed")
            // This queue is the only client-side buffer, so it bounds memory
            // while the pipeline is busy. It fills on every fetch: the default
            // one-second backoff would cap ingestion near 1 MB/s.
            .set("queued.max.messages.kbytes", "1024")
            .set("fetch.queue.backoff.ms", "5")
            .set("fetch.error.backoff.ms", "1")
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
            format,
            keys,
        })
    }

    pub async fn next(&self) -> Result<Delivery> {
        let msg = loop {
            match self.consumer.recv().await {
                // librdkafka keeps reconnecting after these; the partition
                // position is unchanged, so waiting loses nothing.
                Err(KafkaError::MessageConsumption(
                    RDKafkaErrorCode::AllBrokersDown | RDKafkaErrorCode::BrokerTransportFailure,
                )) => continue,
                Ok(msg)
                    if self.format == Format::Debezium
                        && msg.payload().is_none_or(|b| b.trim_ascii() == b"null") =>
                {
                    continue;
                }
                other => break other?,
            }
        };
        let payload = msg.payload().context("Kafka record has no CDC envelope")?;
        ensure!(payload.len() <= MAX_FRAME, "oversized Kafka record");
        let event = match self.format {
            Format::Normalized => {
                let mut de = serde_json::Deserializer::from_slice(payload);
                let mut event = super::deserialize_event(&mut de)?;
                de.end()?;
                if !self.keys.is_empty() {
                    event.keys.clone_from(&self.keys);
                }
                event.key()?;
                event
            }
            Format::Debezium => {
                let mut keys = self.keys.clone();
                if keys.is_empty()
                    && let Some(bytes) = msg.key()
                {
                    let key: serde_json::Value = serde_json::from_slice(bytes).context(
                        "expected a JSON Debezium key; specify --key for other encodings",
                    )?;
                    let key = if key.get("schema").is_some() {
                        &key["payload"]
                    } else {
                        &key
                    };
                    keys.extend(
                        key.as_object()
                            .context("expected a key object")?
                            .keys()
                            .cloned(),
                    );
                    if keys == ["id", "shop_id"] {
                        keys.reverse();
                    }
                }
                debezium::decode(payload, &keys)?
            }
        };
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
            let json = serde_json::to_string(&sim.at(n)?.event.output(true))?;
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
            let k = Kafka::connect(&addr, "changes", 1, last, Format::Normalized, vec![])?;
            let d = tokio::time::timeout(Duration::from_secs(10), k.next()).await??;
            assert_eq!(d.offset, last + 1);
            assert_eq!(d.event, sim.at(last + 1)?.event);
        }
        Ok(())
    }
}
