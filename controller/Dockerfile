FROM rust:alpine AS build

RUN apk update && \
    apk upgrade --no-cache && \
    apk add curl bash \
    build-base \
    openssl \
    ca-certificates

WORKDIR /var/nextmini
COPY Cargo.toml Cargo.lock ./
COPY cert-gen ./cert-gen
COPY controller ./controller
COPY dataplane ./dataplane
COPY messages ./messages
COPY tcp ./tcp
COPY python-api ./python-api
RUN cargo build --locked --release -p controller

FROM alpine:latest

ENV TZ=America/Toronto
RUN ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone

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
    ca-certificates \
    htop

WORKDIR /var/nextmini
COPY --from=build /var/nextmini/target/release/controller /var/nextmini/controller

EXPOSE 3000
