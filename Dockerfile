FROM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY web ./web
RUN CGO_ENABLED=0 go build -trimpath -o /queuepilot .
FROM alpine:3.21
RUN apk add --no-cache ca-certificates && addgroup -S -g 10001 queuepilot && adduser -S -D -H -u 10001 -G queuepilot queuepilot && mkdir /data && chown 10001:10001 /data
COPY --from=build /queuepilot /usr/local/bin/queuepilot
USER 10001:10001
ENV QUEUEPILOT_LISTEN=0.0.0.0:8080 QUEUEPILOT_DATA=/data/queue.json
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/queuepilot"]
