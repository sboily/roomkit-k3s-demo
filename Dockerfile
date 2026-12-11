FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY web ./web
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/app/target \
    cargo build --locked --release && cp target/release/roomkit-k3s-agent /tmp/agent

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends coturn && rm -rf /var/lib/apt/lists/*
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /tmp/agent /usr/local/bin/roomkit-k3s-agent
COPY LICENSE-OPUS /usr/share/doc/roomkit/LICENSE-OPUS
COPY skills /usr/share/roomkit/skills
ENV SKILLS_DIR=/usr/share/roomkit/skills
USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["roomkit-k3s-agent"]
