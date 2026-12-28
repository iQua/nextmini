FROM rust:alpine AS build

USER root

RUN apk update && \
    apk upgrade --no-cache && \
    apk add --no-cache \
    curl \
    bash \
    build-base \
    gcc

# Setup the dataplane directory
WORKDIR /var/nextmini

# Copy the source code
COPY Cargo.toml Cargo.lock ./
COPY controller /var/nextmini/controller
COPY messages /var/nextmini/messages
COPY tcp /var/nextmini/tcp
COPY python-api /var/nextmini/python-api
COPY dataplane/Cargo.toml /var/nextmini/dataplane/Cargo.toml
COPY dataplane/src /var/nextmini/dataplane/src

# build the dataplane from source
RUN /bin/bash -c "cargo build --locked -p nextmini --release"

FROM bitnami/minideb:latest

RUN apt-get update && \
    apt-get install -y \
    curl\
    openssh-client \
    openssh-server \
    git\
    vim \
    build-essential \
    net-tools \
    iperf3 \
    inetutils-ping \
    openssl \
    openmpi-bin \
    libopenmpi-dev && \
    rm -rf /var/lib/apt/lists/* && \
    apt-get clean && \
    rm -f /etc/ssh/ssh_host_*

# Install uv using the official installer
RUN curl -LsSf https://astral.sh/uv/install.sh | sh
ENV PATH="/root/.cargo/bin:/root/.local/bin:${PATH}"

# Install Python
RUN uv python install

ENV RUST_LOG=info
WORKDIR /var/nextmini

COPY --from=build /var/nextmini/target/release/nextmini /var/nextmini/nextmini

COPY examples/pytorch/config.toml examples/pytorch/pyproject.toml examples/pytorch/*.py examples/pytorch/*.sh ./
