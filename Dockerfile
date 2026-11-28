# syntax=docker/dockerfile:1

# ============================================================
# Build stage
# ============================================================

FROM ubuntu:24.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        curl \
        git \
    && rm -rf /var/lib/apt/lists/*

ENV RUSTUP_HOME=/opt/rustup
ENV CARGO_HOME=/opt/cargo
ENV PATH="/opt/cargo/bin:${PATH}"

# Install rustup without selecting a default toolchain.
RUN curl --proto '=https' --tlsv1.2 \
        --retry 3 \
        -sSf https://sh.rustup.rs \
    | sh -s -- \
        -y \
        --profile minimal \
        --default-toolchain none \
        --no-modify-path

WORKDIR /src

# Install the repository's pinned Rust toolchain.
COPY rust-toolchain.toml .

RUN rustup show \
    && rustc --version \
    && cargo --version

# ============================================================
# Application build
# ============================================================

COPY . .

ENV CARGO_TARGET_DIR=/build

RUN cargo build \
        --locked \
        --release \
        --package maxwell-server \
        --bin maxwell-server

# ============================================================
# Runtime stage
# ============================================================

FROM ubuntu:24.04 AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        libgcc-s1 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 maxwell \
    && useradd --uid 10001 \
        --gid 10001 \
        --no-create-home \
        --shell /usr/sbin/nologin \
        maxwell \
    && install -d -o maxwell -g maxwell /var/lib/maxwell

COPY --from=builder \
    /build/release/maxwell-server \
    /usr/local/bin/maxwell-server

WORKDIR /var/lib/maxwell

USER maxwell:maxwell

EXPOSE 9100/udp

STOPSIGNAL SIGTERM

ENTRYPOINT ["/usr/local/bin/maxwell-server"]

CMD ["--help"]
