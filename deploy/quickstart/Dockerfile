# The stair release image (P13.7 D2, PD12, A1-D2). Build from the repository root:
#   docker build -f deploy/quickstart/Dockerfile -t stair .
# Rust sources only: .dockerignore keeps enterprise code and integrations/ out of the build context.
FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake clang libclang-dev libssl-dev pkg-config protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
ENV CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_LTO=thin CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_STRIP=symbols
RUN cargo build --release --locked -p stair-server -p stair-cli

# Lakekeeper is the official binary, copied by digest (A1-D2). Both amd64 and arm64 are in this
# manifest list (SC-OQ5). If quay.io is out of reach, replace this stage with a source build of the
# same tag.
FROM quay.io/lakekeeper/catalog:v0.15.1@sha256:22dcb6044c106a962c242b70051bd226bd50c9134c763121d8713c37fe9a70ec AS lakekeeper

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
ARG STAIR_VERSION=dev
ARG STAIR_REVISION=unknown
LABEL org.opencontainers.image.title="stair" \
      org.opencontainers.image.source="https://github.com/Juanma2704/stair" \
      org.opencontainers.image.version="${STAIR_VERSION}" \
      org.opencontainers.image.revision="${STAIR_REVISION}" \
      org.opencontainers.image.licenses="Apache-2.0"
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 libatomic1 tini && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 stair \
 && useradd --system --uid 10001 --gid 10001 --no-create-home --home-dir /var/lib/stair --shell /usr/sbin/nologin stair \
 && install -d -o stair -g stair -m 0700 /var/lib/stair
COPY --from=build /src/target/release/stair-server /src/target/release/stair /usr/local/bin/
COPY --from=lakekeeper /home/nonroot/lakekeeper /usr/local/bin/lakekeeper
COPY LICENSE NOTICE THIRD_PARTY_NOTICES.md /usr/share/doc/stair/
COPY deploy/quickstart/third-party/lakekeeper/ /usr/share/doc/stair/third-party/lakekeeper/
ENV STAIR_DEPLOYMENT=oss STAIR_TABLE_API_LISTEN=0.0.0.0:8080
USER 10001:10001
VOLUME /var/lib/stair
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=5s --start-period=60s --retries=3 CMD ["stair-server","healthcheck"]
ENTRYPOINT ["tini","--"]
CMD ["stair-server"]
