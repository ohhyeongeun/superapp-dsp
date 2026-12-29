FROM golang:1.22-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/dsp-serving ./cmd/dsp-serving

FROM alpine:3.20
RUN adduser -D -H dsp
USER dsp
COPY --from=builder /out/dsp-serving /usr/local/bin/dsp-serving
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/dsp-serving"]
