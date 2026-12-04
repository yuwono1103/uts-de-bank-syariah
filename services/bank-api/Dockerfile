FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod .
COPY main.go .
RUN go mod tidy && CGO_ENABLED=0 GOOS=linux go build -o /bank-api main.go

FROM alpine:3.20
WORKDIR /app
COPY --from=builder /bank-api /app/bank-api
EXPOSE 8000
CMD ["/app/bank-api"]
