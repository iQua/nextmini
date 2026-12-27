FROM tailscale/tailscale:stable@sha256:72c1e19e0aedca96b8533bbb0b4368564410ff20b17e53b804eb6c1f04a31be4 AS tailscale
FROM headscale/headscale:0.29.7@sha256:11f81665e842809db9fe3006a38c56a66e968baa5abd4bac498e86445572b970 AS headscale
FROM rust:1.100.1-trixie

ENV CARGO_HOME=/target/cargo CARGO_TARGET_DIR=/target CARGO_BUILD_JOBS=4 \
    TZ=UTC PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ethtool iperf3 iproute2 iptables iputils-ping nftables openssl postgresql-17 \
        procps python3 python3-pytest wireguard-tools \
    && rm -rf /var/lib/apt/lists/*
COPY --from=tailscale /usr/local/bin/tailscale /usr/local/bin/tailscaled /usr/local/bin/
COPY --from=headscale /ko-app/headscale /usr/local/bin/headscale
ENV PATH="/target/release:/usr/lib/postgresql/17/bin:${PATH}"
WORKDIR /src
