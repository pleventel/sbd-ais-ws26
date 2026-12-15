FROM golang:1.27 AS builder

WORKDIR /app
COPY . .
RUN chmod +x ./scripts/build-application.sh && ./scripts/build-application.sh

FROM alpine:latest AS run

WORKDIR /app
COPY --from=builder /app/ordersystem /app/ordersystem

EXPOSE 3000
CMD ["/app/ordersystem"]