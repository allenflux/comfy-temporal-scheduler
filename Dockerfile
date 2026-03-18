# syntax=docker/dockerfile:1

FROM golang:1.25 AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG SERVICE=scheduler-api
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/${SERVICE} ./cmd/${SERVICE}

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates tzdata bash \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /data/apps/comfy-temporal-scheduler

ARG SERVICE=scheduler-api
ARG START_SCRIPT=start-api-server.sh

ENV SERVICE=${SERVICE}

RUN mkdir -p /data/apps/comfy-temporal-scheduler/bin \
    /data/apps/comfy-temporal-scheduler/scripts

COPY --from=builder /out/${SERVICE} /data/apps/comfy-temporal-scheduler/bin/${SERVICE}
COPY ./scripts/${START_SCRIPT} /data/apps/comfy-temporal-scheduler/scripts/${START_SCRIPT}

RUN chmod +x /data/apps/comfy-temporal-scheduler/scripts/${START_SCRIPT}

EXPOSE 8080

CMD ["/bin/bash", "-lc", "exec /data/apps/comfy-temporal-scheduler/scripts/${START_SCRIPT}"]