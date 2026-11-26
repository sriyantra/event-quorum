FROM rust:1.100-trixie AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked --bin margin-quorum

FROM gcr.io/distroless/cc-debian13
COPY --from=build /app/target/release/margin-quorum /margin-quorum
ENV BIND=0.0.0.0:8080 LISTEN=0.0.0.0:7000 DATA_DIR=/data
EXPOSE 7000 8080
ENTRYPOINT ["/margin-quorum"]
