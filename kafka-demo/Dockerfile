FROM golang:1.26 AS builder
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY *.go .
RUN CGO_ENABLED=0 go build -o kafka-demo .

FROM alpine:latest
COPY --from=builder /app/kafka-demo /usr/local/bin/kafka-demo
ENTRYPOINT ["kafka-demo"]
