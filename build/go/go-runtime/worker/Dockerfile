FROM debian:trixie-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY --chmod=0755 mautrix-whatsapp-call-worker /usr/local/bin/mautrix-whatsapp-call-worker

WORKDIR /var/lib/mautrix-whatsapp-call-go
