use serde_json::Value;
use std::process::Command;

#[test]
fn benchmark_flushes_partial_micro_batches_and_reports_repeated_timings() {
    let output = Command::new(env!("CARGO_BIN_EXE_icepack"))
        .args([
            "bench",
            "--records",
            "17",
            "--shops",
            "3",
            "--runs",
            "4",
            "--micro-batch-rows",
            "5",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let expected_ndjson_bytes = report["compacted"]["samples"][0]["scan"]["returned_ndjson_bytes"]
        .as_u64()
        .unwrap();
    assert!(expected_ndjson_bytes > 0);
    for (layout, files, opened) in [
        ("baseline", 17, 6),
        ("micro_batch", 4, 4),
        ("compacted", 1, 1),
    ] {
        let variant = &report[layout];
        let samples = variant["samples"].as_array().unwrap();
        assert_eq!(samples.len(), 4);
        for sample in samples {
            assert_eq!(sample["files"], files);
            assert_eq!(sample["scan"]["files_opened"], opened);
            assert_eq!(sample["scan"]["live_rows"], 6);
            assert_eq!(
                sample["scan"]["returned_ndjson_bytes"],
                expected_ndjson_bytes
            );
            let read_bytes = sample["scan"]["parquet_bytes_read"].as_u64().unwrap();
            assert_eq!(
                sample["scan"]["read_amplification"],
                read_bytes as f64 / expected_ndjson_bytes as f64
            );
        }
        for metric in ["write_seconds", "scan_seconds"] {
            let mut raw: Vec<_> = samples
                .iter()
                .map(|sample| sample[metric].as_f64().unwrap())
                .collect();
            raw.sort_by(f64::total_cmp);
            assert_eq!(variant[metric]["min"], raw[0]);
            let median = variant[metric]["median"].as_f64().unwrap();
            assert!((median - (raw[1] + raw[2]) / 2.0).abs() < f64::EPSILON);
            assert_eq!(variant[metric]["max"], raw[3]);
        }
    }
}
