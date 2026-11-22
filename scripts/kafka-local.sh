#!/usr/bin/env bash
# Single-node Kafka for local development. The first run downloads a pinned JDK and Kafka and formats the
# storage; every run then starts the broker in the foreground. Ctrl+C stops it.
set -euo pipefail

KAFKA_VERSION="4.4.0"
KAFKA_ARCHIVE="kafka_2.13-${KAFKA_VERSION}"
# the CDN only carries current releases; a superseded one is served from the archive
KAFKA_URLS=(
    "https://dlcdn.apache.org/kafka/${KAFKA_VERSION}/${KAFKA_ARCHIVE}.tgz"
    "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/${KAFKA_ARCHIVE}.tgz"
)
KAFKA_SHA512="F5CEBA8A265AB6BB2D68362B1F6859A95E15D60EF92BA83B43FDF065B557DC18E98D6383C15B9977320E25B3A2C8B6F11DECB17B0FA6C0F163423793A0EB95CB"

# 25.0.5.1 is the first 25 build without CVE-2026-114938
JDK_URL="https://github.com/adoptium/temurin25-binaries/releases/download/jdk-25.0.5.1%2B2/OpenJDK25U-jdk_x64_linux_hotspot_25.0.5.1_2.tar.gz"
JDK_SHA256="760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0"

# In the WSL home rather than the repo: the WSL docs advise against working across file systems, which is slow
ROOT="$HOME/.oe-kafka"
mkdir -p "$ROOT"

if ss -ltn | grep -q ":9092 "; then
    echo "Something already listens on 9092, so Kafka is assumed to be running."
    exit 0
fi

if [ ! -x "$ROOT/jdk/bin/java" ]; then
    echo "Downloading the JDK..."
    curl -fL -o "$ROOT/jdk.tar.gz" "$JDK_URL"
    echo "$JDK_SHA256  $ROOT/jdk.tar.gz" | sha256sum -c -
    rm -rf "$ROOT/jdk"
    mkdir -p "$ROOT/jdk"
    tar -xzf "$ROOT/jdk.tar.gz" -C "$ROOT/jdk" --strip-components=1
    rm "$ROOT/jdk.tar.gz"
fi

if [ ! -x "$ROOT/kafka/bin/kafka-server-start.sh" ]; then
    echo "Downloading Kafka ${KAFKA_VERSION}..."
    for url in "${KAFKA_URLS[@]}"; do
        curl -fL -o "$ROOT/kafka.tgz" "$url" && break
    done
    actual="$(sha512sum "$ROOT/kafka.tgz" | cut -d' ' -f1 | tr 'a-f' 'A-F')"
    if [ "$actual" != "$KAFKA_SHA512" ]; then
        echo "Kafka archive checksum mismatch" >&2
        exit 1
    fi
    rm -rf "$ROOT/kafka"
    mkdir -p "$ROOT/kafka"
    tar -xzf "$ROOT/kafka.tgz" -C "$ROOT/kafka" --strip-components=1
    rm "$ROOT/kafka.tgz"
fi

export JAVA_HOME="$ROOT/jdk"
export PATH="$JAVA_HOME/bin:$PATH"
cd "$ROOT/kafka"

CONFIG="$ROOT/server.properties"
sed "s|^log.dirs=.*|log.dirs=$ROOT/data|" config/server.properties > "$CONFIG"

if [ ! -f "$ROOT/data/meta.properties" ]; then
    echo "Formatting storage..."
    bin/kafka-storage.sh format --standalone -t "$(bin/kafka-storage.sh random-uuid)" -c "$CONFIG"
fi

echo "Starting Kafka on localhost:9092"
exec bin/kafka-server-start.sh "$CONFIG"
