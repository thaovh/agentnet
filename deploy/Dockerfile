FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/relay ./cmd/relay

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/relay /relay
VOLUME /var/lib/agentnet
EXPOSE 8443
ENTRYPOINT ["/relay", "serve", "--config", "/etc/agentnet/relay.toml"]
