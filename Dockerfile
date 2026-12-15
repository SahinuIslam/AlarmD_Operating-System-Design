FROM debian:stable-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev make && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY src ./src
RUN gcc -O2 -Wall -Wextra -pthread -o /alarmd src/alarmd.c

FROM debian:stable-slim
RUN useradd -r -u 10001 alarm && mkdir -p /data /app && chown alarm /data
COPY --from=build /alarmd /app/alarmd
COPY alarm_ui /app/alarm_ui
USER alarm
VOLUME /data
EXPOSE 8090
# Listening on all interfaces inside the container REQUIRES a token:  docker run -e ALARMD_TOKEN=... 
ENTRYPOINT ["/app/alarmd", "--public", "--ui", "/app/alarm_ui", "--data-dir", "/data"]
