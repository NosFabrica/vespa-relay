# Build the three runnable distributions, then run on a slim JRE. One image
# carries them all — same code, same store lib, same schema — so the relay, the
# sync and the monitor cannot drift apart by tag; docker-compose picks the
# process with an `entrypoint` override on the sync and monitor services.
FROM eclipse-temurin:25.0.5.1_2-jdk-noble@sha256:4b8048a40721206a8880e8cd3a6a699fb3d94be4afb5c8ff587bbd8b303149a1 AS build
WORKDIR /src
COPY . .
# The cache mount keeps Gradle's dependency cache across builds — COPY . .
# invalidates this layer on every commit, and the JitPack-built vespa-eventstore
# artifacts are slow to re-download from scratch.
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon :relay:installDist :sync:installDist :monitor:installDist

# The runtime is JDK 27 while the build is on the 25 toolchain (the LTS): 27 turns compact object headers on by
# default, about 9% less heap per open connection, and its CPU and latency matched 21 (docs/live-feeds.md).
# Pinned by digest, since 27 publishes only moving tags so far: Temurin 27+35 on Ubuntu 26.04.
FROM eclipse-temurin:27-jre-resolute@sha256:76868e7c0f4a3fe21d1a86c2736fc2d0cf0e486b5164a0ca05e2c7044f9bbcab
WORKDIR /app
COPY --from=build /src/relay/build/install/vespa-relay /app/relay
COPY --from=build /src/sync/build/install/vespa-sync /app/sync
COPY --from=build /src/monitor/build/install/vespa-monitor /app/monitor
# A class-data archive per process (AppCDS), built here from the classes a real boot loads
# (`<app>/cds.classlist`, tools/record-cds-classlists.sh): the JVM maps them instead of loading,
# verifying and linking them, and the relay accepted connections 2.5-2.7 s after its process
# started instead of 4.2 s. Built with the image, so it matches it, the first boot of a new image
# included, and nothing is written at run time. A class the list lacks is loaded the slow way; one
# the code no longer has is skipped. -cp is the start script's own classpath: an archive is used
# only under the classpath it was dumped with, and only under compressed oops, so a heap over 32 GB
# or ZGC boots without it (and without the JDK's own); the `boot: … main` line says so. -Xmx1g pins
# the dump to compressed oops: sized from a build host with 128 GB, it would dump without them, an
# archive no compose-sized heap could map.
COPY relay/cds.classlist /app/relay/cds.classlist
COPY sync/cds.classlist /app/sync/cds.classlist
COPY monitor/cds.classlist /app/monitor/cds.classlist
RUN for app in relay sync monitor; do \
      cp=$(sed -n "/^CLASSPATH=/{s/^CLASSPATH=//;s#\$APP_HOME#/app/$app#g;p}" "/app/$app/bin/vespa-$app"); \
      java -Xshare:dump -Xmx1g --enable-native-access=ALL-UNNAMED -XX:SharedClassListFile=/app/$app/cds.classlist -XX:SharedArchiveFile=/app/$app/$app.jsa \
        -Xlog:cds=error -cp "$cp" > /tmp/$app-cds.log 2>&1 || { cat /tmp/$app-cds.log; exit 1; }; \
    done && rm -f /tmp/*-cds.log
# Every process faces the network, so none runs as root. The state directory is theirs; a
# bind mount over it must be writable by this uid (docs/operations.md).
RUN groupadd --system --gid 10001 relay \
    && useradd --system --uid 10001 --gid relay --no-create-home --shell /usr/sbin/nologin relay \
    && mkdir -p /var/lib/vespa-relay \
    && chown relay:relay /var/lib/vespa-relay
USER relay
# Errors only: a mapped archive is silent, and one that does not match is skipped, not fatal.
ENV VESPA_RELAY_OPTS="-XX:SharedArchiveFile=/app/relay/relay.jsa -Xlog:cds=error" \
    VESPA_SYNC_OPTS="-XX:SharedArchiveFile=/app/sync/sync.jsa -Xlog:cds=error" \
    VESPA_MONITOR_OPTS="-XX:SharedArchiveFile=/app/monitor/monitor.jsa -Xlog:cds=error"
# The NIP-50 websocket + NIP-11 + web UI (RELAY_PORT, default 7777).
EXPOSE 7777
# The serving relay is the default; /app/sync/bin/vespa-sync is the mirror and
# /app/monitor/bin/vespa-monitor the monitor.
ENTRYPOINT ["/app/relay/bin/vespa-relay"]
