FROM golang:1.22-alpine AS build
WORKDIR /src
COPY . .
RUN go mod download && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/chathoused ./cmd/chathoused

FROM alpine:3.20
RUN adduser -D -H -u 10001 chat && apk add --no-cache ca-certificates
USER chat
WORKDIR /home/chat
COPY --from=build /out/chathoused /usr/local/bin/chathoused
VOLUME ["/home/chat/.chathouse"]
EXPOSE 7337/tcp 7338/udp
ENTRYPOINT ["/usr/local/bin/chathoused"]
CMD ["--headless","--nick","docker"]
