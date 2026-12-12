mod cli;
mod experiment;
#[cfg(feature = "kafka")]
mod kafka;

use anyhow::{Context, Result};
use clap::Parser;
use cli::{Cli, Command};
use icepack::Pipeline;
use icepack_commit::{Catalog, orphans};
use icepack_ingest::Frames;
use serde::Serialize;
use serde_json::json;
use std::io::{BufWriter, Write};

fn print(value: impl Serialize) -> Result<()> {
    let mut out = std::io::stdout().lock();
    serde_json::to_writer_pretty(&mut out, &value)?;
    Ok(writeln!(out)?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = Cli::parse();
    let root = &args.warehouse;
    match args.command {
        Command::Simulate { source, table } => {
            let sim = source.config()?;
            let mut pipe = Pipeline::open(root, &sim.stream_id(), table.settings())?;
            for n in pipe.restart_offset().saturating_add(1)..source.events {
                pipe.push(sim.at(n)?, |_| Ok(()))?;
            }
            print(pipe.finish()?)
        }
        Command::Generate { source } => {
            let sim = source.config()?;
            let mut out = BufWriter::new(std::io::stdout().lock());
            for n in 0..source.events {
                serde_json::to_writer(&mut out, &sim.at(n)?)?;
                writeln!(out)?;
            }
            Ok(out.flush()?)
        }
        Command::Run {
            input,
            stream,
            format,
            key,
            table,
        } => {
            let f = tokio::fs::File::open(&input)
                .await
                .with_context(|| input.display().to_string())?;
            let reader = tokio::io::BufReader::new(f);
            let (frames, stream) = match format {
                cli::Format::Normalized => (Frames::new(reader), format!("file:{stream}")),
                cli::Format::Debezium => {
                    (Frames::debezium(reader), format!("file-debezium:{stream}"))
                }
            };
            let mut frames = frames.with_keys(key);
            let mut pipe = Pipeline::open(root, &stream, table.settings())?;
            while let Some(d) = frames.next().await? {
                pipe.push(d, |_| Ok(()))?;
            }
            print(pipe.finish()?)
        }
        Command::Inspect { snapshot, verify } => {
            let cat = Catalog::open(root)?;
            let info = cat.inspect(snapshot)?;
            let checked = if verify {
                info.snapshot.as_ref().map(|s| cat.verify(s)).transpose()?
            } else {
                None
            };
            print(json!({"table":info,"verified_files":checked}))
        }
        Command::Checkpoints => print(Catalog::open(root)?.checkpoints()?),
        Command::Scan {
            shop,
            snapshot,
            rows,
        } => {
            let cat = Catalog::open(root)?;
            let snap = cat.snapshot(snapshot)?.context("no committed snapshot")?;
            let (report, events) = cat.scan(&snap, shop)?;
            if !rows {
                return print(report);
            }
            let mut out = BufWriter::new(std::io::stdout().lock());
            for e in events {
                serde_json::to_writer(&mut out, &e.output(shop.is_some()))?;
                writeln!(out)?;
            }
            Ok(out.flush()?)
        }
        Command::Gc { apply } => print(json!({"applied":apply,"orphans":orphans(root,apply)?})),
        Command::Iceberg { location } => print(icepack_iceberg::export(root, location.as_deref())?),
        Command::Bench {
            records,
            shops,
            runs,
            micro_batch_rows,
        } => experiment::run(records, shops, runs, micro_batch_rows),
        #[cfg(feature = "kafka")]
        Command::Kafka {
            brokers,
            topic,
            partition,
            cluster,
            limit,
            max_latency_ms,
            format,
            key,
            table,
        } => {
            let stream = format!(
                "kafka:{}",
                serde_json::to_string(&(cluster, &topic, partition))?
            );
            let pipe = Pipeline::open(root, &stream, table.settings())?;
            let source = icepack_ingest::kafka::Kafka::connect(
                &brokers,
                &topic,
                partition,
                pipe.restart_offset(),
                match format {
                    cli::Format::Normalized => icepack_ingest::kafka::Format::Normalized,
                    cli::Format::Debezium => icepack_ingest::kafka::Format::Debezium,
                },
                key,
            )?;
            print(kafka::run(source, pipe, limit, max_latency_ms).await?)
        }
    }
}
