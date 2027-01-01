# One image for the relay and for all machines with a Tailscale client.
FROM golang:1.27-alpine AS relay
RUN CGO_ENABLED=0 go install -trimpath tailscale.com/cmd/derper@v1.104.7

FROM tailscale/tailscale:v1.104.7
RUN apk add --no-cache curl openssl
COPY --from=relay /go/bin/derper /usr/local/bin/derper
