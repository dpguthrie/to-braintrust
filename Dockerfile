FROM python:3.13-slim

# bt is pinned by version and per-arch SHA-256. To bump, update all three from
# the release's bt-<arch>-unknown-linux-gnu.tar.gz.sha256 files.
ARG BT_VERSION=0.36.0
ARG BT_SHA256_AMD64=3741c164d7c56cdc3511648be7379399fc6a7e24970fce4750a935906b2bab34
ARG BT_SHA256_ARM64=a954f8c2ce7c52afc2c28ffd423f0716e029c4beb952af1b88a0d51dbbe35fdd
ARG TARGETARCH

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir uv \
    && case "${TARGETARCH:-amd64}" in \
         amd64) BT_ARCH=x86_64; BT_SHA256="$BT_SHA256_AMD64" ;; \
         arm64) BT_ARCH=aarch64; BT_SHA256="$BT_SHA256_ARM64" ;; \
         *) echo "unsupported arch: $TARGETARCH" >&2; exit 1 ;; \
       esac \
    && BT_TGZ="bt-${BT_ARCH}-unknown-linux-gnu.tar.gz" \
    && curl -fsSL -o "/tmp/${BT_TGZ}" "https://github.com/braintrustdata/bt/releases/download/v${BT_VERSION}/${BT_TGZ}" \
    && echo "${BT_SHA256}  /tmp/${BT_TGZ}" | sha256sum -c - \
    && tar -xzf "/tmp/${BT_TGZ}" -C /tmp \
    && install -m 0755 "/tmp/bt-${BT_ARCH}-unknown-linux-gnu/bt" /usr/local/bin/bt \
    && rm -rf /tmp/bt-* \
    && bt --version
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY src ./src
RUN uv sync --frozen --no-dev

ENTRYPOINT ["/app/.venv/bin/to-braintrust"]
