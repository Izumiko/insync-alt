#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

VERSION=""
OUT_DIR="dist"
ALL=0
PACKAGE=0
RUN_TESTS=0
TARGETS=()

usage() {
  cat <<'EOF'
Usage: ./scripts/build.sh [options]

Options:
  --all               Build all release targets (windows/amd64, windows/arm64, linux/amd64, linux/arm64)
  --target <os/arch>  Target platform (repeatable or comma-separated, e.g. linux/amd64)
  --version <ver>     Override embedded Version (default: git describe or "dev")
  --out-dir <dir>     Output directory (default: dist)
  --package           Create .zip/.tar.gz packages and SHA256SUMS.txt
  --test              Run go vet and go test (CGO_ENABLED=0) before building
  -h, --help          Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --all)
      ALL=1
      shift
      ;;
    --target)
      if [[ $# -lt 2 || -z "${2}" ]]; then
        echo "error: --target requires a value" >&2
        exit 2
      fi
      IFS=',' read -r -a split_targets <<< "$2"
      for t in "${split_targets[@]}"; do
        t_trimmed="${t//[[:space:]]/}"
        if [[ -n "$t_trimmed" ]]; then
          TARGETS+=("$t_trimmed")
        fi
      done
      shift 2
      ;;
    --target=*)
      val="${1#*=}"
      if [[ -z "$val" ]]; then
        echo "error: --target requires a value" >&2
        exit 2
      fi
      IFS=',' read -r -a split_targets <<< "$val"
      for t in "${split_targets[@]}"; do
        t_trimmed="${t//[[:space:]]/}"
        if [[ -n "$t_trimmed" ]]; then
          TARGETS+=("$t_trimmed")
        fi
      done
      shift
      ;;
    --version)
      if [[ $# -lt 2 || -z "${2}" ]]; then
        echo "error: --version requires a value" >&2
        exit 2
      fi
      VERSION="$2"
      shift 2
      ;;
    --version=*)
      VERSION="${1#*=}"
      if [[ -z "$VERSION" ]]; then
        echo "error: --version requires a value" >&2
        exit 2
      fi
      shift
      ;;
    --out-dir)
      if [[ $# -lt 2 || -z "${2}" ]]; then
        echo "error: --out-dir requires a value" >&2
        exit 2
      fi
      OUT_DIR="$2"
      shift 2
      ;;
    --out-dir=*)
      OUT_DIR="${1#*=}"
      if [[ -z "$OUT_DIR" ]]; then
        echo "error: --out-dir requires a value" >&2
        exit 2
      fi
      shift
      ;;
    --package)
      PACKAGE=1
      shift
      ;;
    --test)
      RUN_TESTS=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ "$ALL" -eq 1 && "${#TARGETS[@]}" -gt 0 ]]; then
  echo "error: cannot combine --all and --target" >&2
  exit 2
fi

cd "$REPO_ROOT"

if [[ -z "$VERSION" ]]; then
  VERSION="$(git describe --tags --always --dirty 2>/dev/null || true)"
  if [[ -z "$VERSION" ]]; then
    VERSION="dev"
  fi
fi

if [[ "$VERSION" =~ [[:space:]] ]]; then
  echo "error: version '$VERSION' must not contain whitespace" >&2
  exit 2
fi

if [[ "$ALL" -eq 1 ]]; then
  TARGETS=("windows/amd64" "windows/arm64" "linux/amd64" "linux/arm64")
elif [[ "${#TARGETS[@]}" -eq 0 ]]; then
  host_os="$(go env GOOS)"
  host_arch="$(go env GOARCH)"
  TARGETS=("${host_os}/${host_arch}")
fi

if [[ "$OUT_DIR" = /* ]]; then
  OUT_ABS="$OUT_DIR"
else
  OUT_ABS="${REPO_ROOT}/${OUT_DIR}"
fi
mkdir -p "$OUT_ABS"

STAGE_ROOT="${OUT_ABS}/.stage"
cleanup() {
  if [[ -d "$STAGE_ROOT" ]]; then
    rm -rf "$STAGE_ROOT"
  fi
}
trap cleanup EXIT

if [[ "$PACKAGE" -eq 1 ]]; then
  need_zip=0
  need_tar=0
  for target in "${TARGETS[@]}"; do
    goos="${target%%/*}"
    if [[ "$goos" = "windows" ]]; then
      need_zip=1
    elif [[ "$goos" = "linux" ]]; then
      need_tar=1
    else
      echo "error: unsupported package OS '$goos' (expected windows or linux)" >&2
      exit 1
    fi
  done
  if [[ "$need_zip" -eq 1 ]] && ! command -v zip >/dev/null 2>&1; then
    echo "error: 'zip' command is required to package Windows archives" >&2
    exit 1
  fi
  if [[ "$need_tar" -eq 1 ]] && ! command -v tar >/dev/null 2>&1; then
    echo "error: 'tar' command is required to package Linux archives" >&2
    exit 1
  fi
  if command -v sha256sum >/dev/null 2>&1; then
    SHA_CMD="sha256sum"
  elif command -v shasum >/dev/null 2>&1; then
    SHA_CMD="shasum -a 256"
  else
    echo "error: 'sha256sum' or 'shasum' is required to generate SHA256SUMS.txt" >&2
    exit 1
  fi
fi

if [[ "$RUN_TESTS" -eq 1 ]]; then
  echo "==> Running go vet & go test (CGO_ENABLED=0)..."
  env -u GOOS -u GOARCH CGO_ENABLED=0 go vet -mod=readonly ./...
  env -u GOOS -u GOARCH CGO_ENABLED=0 go test -mod=readonly ./...
fi

if [[ "$PACKAGE" -eq 1 ]]; then
  rm -rf "$STAGE_ROOT"
fi

CREATED_ARCHIVES=()

for target in "${TARGETS[@]}"; do
  if [[ "$target" != */* ]]; then
    echo "error: invalid target '$target' (expected <os>/<arch>)" >&2
    exit 2
  fi
  goos="${target%%/*}"
  goarch="${target#*/}"
  if [[ -z "$goos" || -z "$goarch" || "$goarch" == */* ]]; then
    echo "error: invalid target '$target' (expected <os>/<arch>)" >&2
    exit 2
  fi
  goos="$(printf '%s' "$goos" | tr '[:upper:]' '[:lower:]')"
  goarch="$(printf '%s' "$goarch" | tr '[:upper:]' '[:lower:]')"

  ext=""
  if [[ "$goos" = "windows" ]]; then
    ext=".exe"
    ui_ldflags="-s -w -H=windowsgui -X main.Version=${VERSION}"
  else
    ui_ldflags="-s -w -X main.Version=${VERSION}"
  fi
  daemon_ldflags="-s -w -X main.Version=${VERSION}"
  ctl_ldflags="-s -w"

  target_dir="${OUT_ABS}/${goos}-${goarch}"
  mkdir -p "$target_dir"

  echo "==> Building ${goos}/${goarch} (version=${VERSION})..."
  CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" go build -mod=readonly -trimpath -ldflags "$daemon_ldflags" -o "${target_dir}/syncd${ext}" ./cmd/syncd
  CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" go build -mod=readonly -trimpath -ldflags "$ctl_ldflags" -o "${target_dir}/syncctl${ext}" ./cmd/syncctl
  CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" go build -mod=readonly -trimpath -ldflags "$ui_ldflags" -o "${target_dir}/syncui${ext}" ./cmd/syncui

  if [[ "$goos" = "linux" ]]; then
    chmod 0755 "${target_dir}/syncd" "${target_dir}/syncctl" "${target_dir}/syncui"
  fi

  if [[ "$PACKAGE" -eq 1 ]]; then
    pkg_name="insync-alt-${VERSION}-${goos}-${goarch}"
    pkg_dir="${STAGE_ROOT}/${pkg_name}"
    mkdir -p "${pkg_dir}/deploy"

    cp "${target_dir}/syncd${ext}" "${target_dir}/syncctl${ext}" "${target_dir}/syncui${ext}" "${pkg_dir}/"
    if [[ -f "${REPO_ROOT}/README.md" ]]; then
      cp "${REPO_ROOT}/README.md" "${pkg_dir}/"
    fi
    cp "${REPO_ROOT}/deploy/README.md" "${pkg_dir}/deploy/"

    if [[ "$goos" = "windows" ]]; then
      mkdir -p "${pkg_dir}/deploy/windows"
      cp "${REPO_ROOT}/deploy/windows/install-task.ps1" "${REPO_ROOT}/deploy/windows/uninstall-task.ps1" "${pkg_dir}/deploy/windows/"
      archive_name="${pkg_name}.zip"
      rm -f "${OUT_ABS}/${archive_name}"
      (cd "$STAGE_ROOT" && zip -qr "${OUT_ABS}/${archive_name}" "$pkg_name")
      CREATED_ARCHIVES+=("${archive_name}")
    elif [[ "$goos" = "linux" ]]; then
      chmod 0755 "${pkg_dir}/syncd" "${pkg_dir}/syncctl" "${pkg_dir}/syncui"
      mkdir -p "${pkg_dir}/deploy/linux"
      cp "${REPO_ROOT}/deploy/linux/insync-alt-syncd.service" "${pkg_dir}/deploy/linux/"
      archive_name="${pkg_name}.tar.gz"
      rm -f "${OUT_ABS}/${archive_name}"
      tar -C "$STAGE_ROOT" -czf "${OUT_ABS}/${archive_name}" "$pkg_name"
      CREATED_ARCHIVES+=("${archive_name}")
    fi
  fi
done

if [[ "$PACKAGE" -eq 1 && "${#CREATED_ARCHIVES[@]}" -gt 0 ]]; then
  sums_file="${OUT_ABS}/SHA256SUMS.txt"
  : > "$sums_file"
  while IFS= read -r archive_name; do
    [[ -z "$archive_name" ]] && continue
    (cd "$OUT_ABS" && $SHA_CMD "$archive_name") >> "$sums_file"
  done < <(printf '%s\n' "${CREATED_ARCHIVES[@]}" | LC_ALL=C sort)
fi

echo ""
echo "Build completed (version=${VERSION}, output=${OUT_ABS}):"
for target in "${TARGETS[@]}"; do
  goos="$(printf '%s' "${target%%/*}" | tr '[:upper:]' '[:lower:]')"
  goarch="$(printf '%s' "${target#*/}" | tr '[:upper:]' '[:lower:]')"
  echo "  - Binaries: ${OUT_ABS}/${goos}-${goarch}"
done
if [[ "$PACKAGE" -eq 1 && "${#CREATED_ARCHIVES[@]}" -gt 0 ]]; then
  while IFS= read -r archive_name; do
    [[ -z "$archive_name" ]] && continue
    echo "  - Package:  ${OUT_ABS}/${archive_name}"
  done < <(printf '%s\n' "${CREATED_ARCHIVES[@]}" | LC_ALL=C sort)
  echo "  - Checksums: ${OUT_ABS}/SHA256SUMS.txt"
fi
