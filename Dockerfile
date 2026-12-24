# Image for a store node (cmd/node) and the router (cmd/router); Compose picks
# which one runs with `entrypoint`. Built in two stages: the first has the
# Go toolchain and compiles the binaries; the second is a small runtime image
# that only contains the binary and the network tools Phase 6 needs.

FROM golang:1.27-alpine AS build
WORKDIR /src
# Dependencies first: this layer is cached until go.mod or go.sum change.
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY proto ./proto
# CGO off gives a static binary that runs on any Linux base image.
RUN CGO_ENABLED=0 go build -trimpath -o /out/node ./cmd/node && \
    CGO_ENABLED=0 go build -trimpath -o /out/router ./cmd/router

FROM alpine:3.23
# iptables + iproute2 (tc): Phase 6 fault injection runs these inside the
# container, which is why compose grants NET_ADMIN to store nodes (D13).
RUN apk add --no-cache iptables iproute2
COPY --from=build /out/node /out/router /usr/local/bin/
EXPOSE 50051 7000
ENTRYPOINT ["/usr/local/bin/node"]
