ARG TESTBED_TAILSCALE_VERSION
FROM tailscale/tailscale:v${TESTBED_TAILSCALE_VERSION:-1.104.7@sha256:72c1e19e0aedca96b8533bbb0b4368564410ff20b17e53b804eb6c1f04a31be4} AS tailscale
FROM headscale/headscale:0.29.7@sha256:11f81665e842809db9fe3006a38c56a66e968baa5abd4bac498e86445572b970 AS headscale
FROM golang:1.27.4-trixie@sha256:0265811751813d84b20ece57dc7af6c2f9832595c5e8dc3d138f05aca9f9bf28 AS relay
ENV GOTOOLCHAIN=local GOMAXPROCS=4 GOFLAGS=-p=4
RUN CGO_ENABLED=0 go install -trimpath -ldflags="-s -w" tailscale.com/cmd/derper@v1.104.7

FROM rust:1.100.1-trixie

ENV CARGO_HOME=/target/cargo CARGO_TARGET_DIR=/target CARGO_BUILD_JOBS=4 \
    TZ=UTC PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ethtool inetutils-traceroute iperf3 iproute2 iptables iputils-ping openssl postgresql-17 \
        procps python3 python3-pytest wireguard-tools \
    && rm -rf /var/lib/apt/lists/*
COPY --from=tailscale /usr/local/bin/tailscale /usr/local/bin/tailscaled /usr/local/bin/
COPY --from=headscale /ko-app/headscale /usr/local/bin/headscale
COPY --from=relay /go/bin/derper /usr/local/bin/derper
ENV PATH="/target/release:/usr/lib/postgresql/17/bin:${PATH}"
WORKDIR /src
