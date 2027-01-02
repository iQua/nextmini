FROM rust:alpine AS build

RUN apk update && \
    apk upgrade --no-cache && \
    apk add curl bash \
    openssh-client \
    openssh-server \
    git\
    vim \
    build-base \
    net-tools \
    iputils-ping \
    iperf3 \
    openssl

# Set the log level
ENV RUST_LOG=info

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

# Build the dataplane from source
RUN cargo build --locked -p nextmini --release

FROM alpine:latest

RUN apk update && \
    apk upgrade --no-cache && \
    apk add curl bash \
    openssh-client \
    openssh-server \
    git\
    vim \
    build-base \
    net-tools \
    iputils-ping \
    iperf3 \
    openssl \
    iptables \
    htop

ENV RUST_LOG=info

COPY --from=build /var/nextmini/target/release/nextmini /var/nextmini/nextmini

WORKDIR /var/nextmini
