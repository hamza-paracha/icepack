//! Minimal Avro object-container writer for Iceberg manifests.

use serde_json::Value as Json;

pub enum Value {
    Null,
    Int(i64),
    Text(String),
    Bytes(Vec<u8>),
    /// A non-null branch of a `["null", T]` union.
    Some(Box<Value>),
    Array(Vec<Value>),
    Record(Vec<Value>),
}

impl Value {
    pub fn some(self) -> Self {
        Self::Some(Box::new(self))
    }

    pub fn optional(value: Option<Value>) -> Self {
        value.map_or(Self::Null, Self::some)
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            // In a `["null", T]` union null is branch 0, written as one zero byte.
            Self::Null => out.push(0),
            Self::Int(n) => long(*n, out),
            Self::Text(s) => bytes(s.as_bytes(), out),
            Self::Bytes(b) => bytes(b, out),
            Self::Some(v) => {
                long(1, out);
                v.encode(out);
            }
            Self::Array(items) => {
                if !items.is_empty() {
                    long(items.len() as i64, out);
                    items.iter().for_each(|v| v.encode(out));
                }
                long(0, out);
            }
            Self::Record(fields) => fields.iter().for_each(|v| v.encode(out)),
        }
    }
}

fn long(n: i64, out: &mut Vec<u8>) {
    let mut z = ((n << 1) ^ (n >> 63)) as u64;
    while z >= 0x80 {
        out.push(z as u8 | 0x80);
        z >>= 7;
    }
    out.push(z as u8);
}

fn bytes(b: &[u8], out: &mut Vec<u8>) {
    long(b.len() as i64, out);
    out.extend_from_slice(b);
}

/// Encodes one uncompressed block of `records`, all of the record type `schema`.
pub fn container(schema: &Json, metadata: &[(&str, String)], records: &[Value]) -> Vec<u8> {
    const SYNC: [u8; 16] = *b"icepack-iceberg!";
    let mut out = b"Obj\x01".to_vec();
    long(metadata.len() as i64 + 2, &mut out);
    for (key, value) in [
        ("avro.schema", schema.to_string()),
        ("avro.codec", "null".into()),
    ]
    .iter()
    .map(|(k, v)| (*k, v))
    .chain(metadata.iter().map(|(k, v)| (*k, v)))
    {
        bytes(key.as_bytes(), &mut out);
        bytes(value.as_bytes(), &mut out);
    }
    long(0, &mut out);
    out.extend_from_slice(&SYNC);
    if !records.is_empty() {
        let mut block = Vec::new();
        records.iter().for_each(|r| r.encode(&mut block));
        long(records.len() as i64, &mut out);
        bytes(&block, &mut out);
        out.extend_from_slice(&SYNC);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zigzag_varints_match_the_avro_specification() {
        for (n, expected) in [
            (0, vec![0]),
            (-1, vec![1]),
            (1, vec![2]),
            (-64, vec![0x7f]),
            (64, vec![0x80, 0x01]),
            (i64::MIN, vec![0xff; 9].into_iter().chain([1]).collect()),
        ] {
            let mut out = Vec::new();
            long(n, &mut out);
            assert_eq!(out, expected, "{n}");
        }
    }
}
