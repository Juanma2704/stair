#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# Usage: build.sh <version> <dist-dir> <out-dir>
# dist-dir holds stair-<version>-<os>-<arch>.tar.gz and stair-server-<version>-<os>-<arch>.tar.gz.
# out-dir gets stairlabs-<os>-<cpu>/, the binary packages that stairlabs names as optional
# dependencies: the command line, and the server that `stair dev` runs. Publishes nothing.
set -eu
version=${1:?version}; dist=${2:?dist dir}; out=${3:?out dir}
case $version in ''|*[!0-9A-Za-z.-]*|[!0-9]*) echo "invalid version" >&2; exit 1 ;; esac

# release name (os-arch) : npm name (os-cpu) : npm os : npm cpu
for t in linux-amd64:linux-x64:linux:x64 linux-arm64:linux-arm64:linux:arm64 darwin-amd64:darwin-x64:darwin:x64 darwin-arm64:darwin-arm64:darwin:arm64; do
  rel=${t%%:*}; rest=${t#*:}; npm=${rest%%:*}; rest=${rest#*:}; os=${rest%%:*}; cpu=${rest#*:}
  dir="$out/stairlabs-$npm"
  mkdir -p "$dir/bin"
  tar -xzf "$dist/stair-$version-$rel.tar.gz" -C "$dir/bin" stair
  tar -xzf "$dist/stair-server-$version-$rel.tar.gz" -C "$dir/bin" stair-server
  tar -xzf "$dist/stair-$version-$rel.tar.gz" -C "$dir" LICENSE NOTICE THIRD_PARTY_NOTICES.md
  cat > "$dir/package.json" <<JSON
{
  "name": "stairlabs-$npm",
  "version": "$version",
  "description": "The stair and stair-server binaries for $os $cpu, installed by stairlabs",
  "license": "Apache-2.0",
  "repository": { "type": "git", "url": "git+https://github.com/Juanma2704/stair.git" },
  "os": ["$os"],
  "cpu": ["$cpu"],
  "files": ["bin", "NOTICE", "THIRD_PARTY_NOTICES.md"]
}
JSON
done
