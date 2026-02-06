FROM rust:1.76-slim-bullseye as builder
WORKDIR /app
COPY . .
RUN cargo build --release

FROM debian:bullseye-slim
COPY --from=builder /app/target/release/libxxh3_native.so /output/libxxh3_native.so
CMD ["cp", "/output/libxxh3_native.so", "/dist/"]
