FROM rust:1.94-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY . .
RUN cargo build --locked --release --features kafka

FROM debian:bookworm-slim
COPY --from=build /build/target/release/icepack /usr/local/bin/icepack
RUN mkdir /table && chown 65532:65532 /table
USER 65532:65532
ENTRYPOINT ["icepack", "--warehouse", "/table"]
CMD ["--help"]
