FROM golang:1.25-bookworm AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=none
ARG DATE=unknown

RUN CGO_ENABLED=0 GOOS=linux go build \
    -ldflags="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${DATE}" \
    -o /out/go-pq-cdc-clickhouse \
    ./cmd/go-pq-cdc-clickhouse

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/go-pq-cdc-clickhouse /go-pq-cdc-clickhouse

EXPOSE 8081

ENTRYPOINT ["/go-pq-cdc-clickhouse"]
