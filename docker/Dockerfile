# Prebuilt DeltaForge benchmark image.
#
# Bakes in the OFFICIAL SIGNED Linux release (the `deltaforge` desktop platform
# AppImage, the `deltaforge-cli`, and the `deltaforge-compute` node from its own
# release repo) plus the Python harness, and runs the whole benchmark fully
# HEADLESS and HERMETIC. Nothing is built from source: every binary is downloaded
# from its signed release at image-build time and SHA256-verified against that
# release's checksum manifest.
#
# Why a container: the desktop platform is single-instance-per-user with a fixed
# per-user catalog, so running it natively on a host that already runs DeltaForge
# fights for :3000/:3031 and the shared catalog. A container gives every run its
# own filesystem, ports, and catalog, so none of that host coupling exists.
#
# Build:
#   docker build -f docker/Dockerfile --build-arg DF_VERSION=1.8.0 -t deltaforge-benchmark .
# Run (license is supplied at runtime, never baked in):
#   docker run --rm -e DELTA_FORGE_LICENSE_KEY=<key> -v "$PWD/results:/results" deltaforge-benchmark
#   docker run --rm -e DELTA_FORGE_LICENSE_KEY=<key> -v "$PWD/results:/results" deltaforge-benchmark --scale 10 --engines df,duckdb

FROM ubuntu:24.04

ARG DF_VERSION=1.8.0
ARG DF_REPO=deltaforge-org/delta-forge
# The compute node ships from its own release repo, version-locked to the
# platform. The platform no longer runs queries in-process: it spawns this node.
ARG DF_COMPUTE_REPO=deltaforge-org/delta-forge-compute
# CPU tier for the baked binaries. `v3` (default) bakes the AVX2/BMI2 build of
# each binary whose release ships one, else falls back to generic. The compute
# node executes every query, so its tier is the one that decides engine speed.
# A v3 build requires a Haswell+ (AVX2) host at RUN time; the entrypoint guards
# against a non-AVX2 host so it fails clearly instead of SIGILL. Pass
# --build-arg DF_CPU_TIER=generic for the portable build.
ARG DF_CPU_TIER=v3
ENV DEBIAN_FRONTEND=noninteractive
ENV DF_VERSION=${DF_VERSION}

# Runtime dependencies:
#  - python3 + venv + pip      : the harness and the DuckDB / Spark comparison engines
#  - xvfb                      : off-screen X display for the desktop platform's window
#  - libgtk-3 / libwebkit2gtk  : the AppImage's embedded WebKitGTK webview needs these
#  - libgl1 / libegl1 / mesa   : software GL so the webview renders without a real GPU
#  - libvulkan1 / mesa-vulkan  : Vulkan loader so the GPU graph workload can run with --gpus
#  - openjdk-17-jre-headless   : Spark needs a JVM
#  - procps / ca-certificates  : process tooling + TLS roots for the download
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl \
      python3 python3-venv python3-pip \
      xvfb libgtk-3-0 libwebkit2gtk-4.1-0 \
      libgl1 libegl1 mesa-utils libvulkan1 mesa-vulkan-drivers \
      openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/deltaforge

# Download + SHA256-verify + extract the SIGNED platform AppImage and CLI. The
# AppImage is extracted (--appimage-extract) rather than run via FUSE, so the
# container needs no FUSE device and no privileged mode.
ARG DF_CPU_TIER
RUN set -eu; \
    base="https://github.com/${DF_REPO}/releases/download/v${DF_VERSION}"; \
    curl -fsSL -o SHA256SUMS "$base/SHA256SUMS"; \
    app="deltaforge-${DF_VERSION}-linux-x64.AppImage"; tier="generic"; \
    v3="deltaforge-${DF_VERSION}-linux-x64-v3.AppImage"; \
    if [ "${DF_CPU_TIER:-v3}" = "v3" ] && grep -qE "[ *]${v3}\$" SHA256SUMS; then \
        app="$v3"; tier="v3"; \
    fi; \
    echo "platform tier: ${tier} (${app})"; \
    cli="deltaforge-cli-${DF_VERSION}-linux-x64.tar.gz"; \
    curl -fsSL -o "$app" "$base/$app"; \
    curl -fsSL -o "$cli" "$base/$cli"; \
    sha256sum --ignore-missing -c SHA256SUMS; \
    chmod +x "$app"; \
    "./$app" --appimage-extract >/dev/null; \
    mv squashfs-root platform; \
    printf '%s\n' "$tier" > /opt/deltaforge/PLATFORM_TIER; \
    mkdir -p cli-extract && tar -xzf "$cli" -C cli-extract; \
    ln -s "$(find /opt/deltaforge/cli-extract -type f -name 'deltaforge-cli' | head -1)" /usr/local/bin/deltaforge-cli; \
    rm -f "$app" "$cli" SHA256SUMS

# Download + SHA256-verify the SIGNED compute node. Without a baked node the
# platform would download the generic build into its cache on every fresh
# container, inside the benchmark's readiness window, and would never pick the
# v3 build. COMPUTE_BINARY_PATH (below) makes the platform spawn this exact file.
RUN set -eu; \
    base="https://github.com/${DF_COMPUTE_REPO}/releases/download/v${DF_VERSION}"; \
    curl -fsSL -o SHA256SUMS-compute "$base/SHA256SUMS-compute"; \
    pkg="deltaforge-compute-${DF_VERSION}-linux-x64.tar.gz"; tier="generic"; \
    v3="deltaforge-compute-${DF_VERSION}-linux-x64-v3.tar.gz"; \
    if [ "${DF_CPU_TIER:-v3}" = "v3" ] && grep -qE "[ *]${v3}\$" SHA256SUMS-compute; then \
        pkg="$v3"; tier="v3"; \
    fi; \
    echo "compute tier: ${tier} (${pkg})"; \
    curl -fsSL -o "$pkg" "$base/$pkg"; \
    sha256sum --ignore-missing -c SHA256SUMS-compute; \
    mkdir -p compute && tar -xzf "$pkg" -C compute; \
    test -x compute/deltaforge-compute; \
    printf '%s\n' "$tier" > /opt/deltaforge/CPU_TIER; \
    rm -f "$pkg" SHA256SUMS-compute

# Pre-install the platform's embedded PostgreSQL where it looks for it. On a
# first boot with nothing installed, the platform resolves its pinned major
# through the GitHub releases API of theseus-rs/postgresql-binaries, unsigned-in;
# every fresh container boots for the first time, so a few runs in a row exhaust
# GitHub's anonymous API limit (60 requests/hour per IP) and the platform exits
# with "403 Forbidden" before the engine starts. postgresql_embedded's setup()
# uses an install-dir folder whose version matches the pinned major without
# calling the API, so baking that folder here removes the runtime dependency.
# PG_VERSION must share the major the platform pins (PINNED_PG_MAJOR in
# delta-forge-bootstrap); on a mismatch the platform falls back to downloading.
# The `bench` launcher points XDG_DATA_HOME at /workspace/.engine/xdg/data, so
# the platform's install dir is .../data/delta-forge/pg-install.
ARG PG_VERSION=19.0.0
RUN set -eu; \
    pg="postgresql-${PG_VERSION}-x86_64-unknown-linux-gnu.tar.gz"; \
    base="https://github.com/theseus-rs/postgresql-binaries/releases/download/${PG_VERSION}"; \
    curl -fsSL -o "$pg" "$base/$pg"; \
    curl -fsSL -o "$pg.sha256" "$base/$pg.sha256"; \
    sha256sum -c "$pg.sha256"; \
    dest="/workspace/.engine/xdg/data/delta-forge/pg-install/${PG_VERSION}"; \
    mkdir -p "$dest"; \
    tar -xzf "$pg" -C "$dest" --strip-components=1; \
    test -x "$dest/bin/initdb" && test -x "$dest/bin/postgres"; \
    rm -f "$pg" "$pg.sha256"

# The harness lives at /workspace: the read-workload fixtures (_fixtures.py and
# data_gen) use /workspace-anchored paths, which is the benchmark's original
# container convention, so this layout makes every workload resolve naturally.
COPY . /workspace
WORKDIR /workspace

# Normalize CRLF -> LF on the in-container shell scripts. A build context checked
# out on Windows (git autocrlf) would otherwise carry a `\r` that breaks the
# `#!/usr/bin/env bash` shebang ("bash\r: No such file or directory").
RUN sed -i 's/\r$//' docker/entrypoint.sh bench install.sh docker/run.sh 2>/dev/null || true \
    && chmod +x docker/entrypoint.sh bench docker/run.sh 2>/dev/null || true

# Python venv with the comparison engines + reporting extras (best-effort).
RUN python3 -m venv .venv \
    && .venv/bin/pip install --no-cache-dir --upgrade pip \
    && .venv/bin/pip install --no-cache-dir --prefer-binary -r requirements.txt \
    && (.venv/bin/pip install --no-cache-dir --prefer-binary -r requirements-report.txt || true)

# bench_runner writes here when it exists; mount a volume at /results to keep them.
RUN mkdir -p /results

# PostgreSQL's initdb / postgres refuse to run as root, so the embedded database
# (and the platform, which is a normal desktop app) must run as a non-root user.
# Give that user ownership of the writable trees (the harness writes .env,
# .engine, logs, data under /workspace; results under /results). The extracted
# platform under /opt/deltaforge stays root-owned but world-readable/executable.
# ~/.deltaforge holds the device activation (instance.id + activation.token).
# Creating it here, owned by `bench`, lets a named volume mounted there inherit
# that ownership, so repeated runs reuse ONE device activation instead of
# activating a new device per container.
RUN useradd -m -u 10001 -s /bin/bash bench \
    && mkdir -p /home/bench/.deltaforge \
    && chown -R bench:bench /workspace /results /opt/deltaforge /home/bench/.deltaforge \
    && chmod -R a+rX /opt/deltaforge/platform /opt/deltaforge/compute
USER bench
ENV HOME=/home/bench

ENV DF_PLATFORM_BIN=/opt/deltaforge/platform/AppRun \
    DF_CLI_PATH=/usr/local/bin/deltaforge-cli \
    COMPUTE_BINARY_PATH=/opt/deltaforge/compute/deltaforge-compute

ENTRYPOINT ["/workspace/docker/entrypoint.sh"]
