# One image, six binaries. Kubernetes picks the binary with `command`.
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/ ./cmd/...

# distroless: no shell, no package manager, runs as uid 65532.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
USER 65532:65532
LABEL org.opencontainers.image.source="https://github.com/battlettt/cardsharp"
LABEL org.opencontainers.image.description="Real-time card fraud detection on Kafka"
CMD ["gateway"]
