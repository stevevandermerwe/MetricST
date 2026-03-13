# ─────────────────────────────────────────────────────────────────────────────
# logexport — cross-platform build Makefile
#
# NOTE: this project uses go-duckdb which requires CGO, so every target needs
# a C compiler for the target platform.  See the "Cross-compiler setup" section
# of `make help` for what to install on macOS.
# ─────────────────────────────────────────────────────────────────────────────

APP    := logexport
DIST   := dist
GOMOD  := $(shell go list -m 2>/dev/null)
GOFLAGS := -trimpath -ldflags="-s -w"

# ── Cross-compiler defaults ───────────────────────────────────────────────────
# macOS: Apple clang handles both darwin architectures via -arch flags.
# Linux: musl-cross provides statically-linked binaries (brew install filosottile/musl-cross/musl-cross).
# Windows: mingw-w64 provides the GCC toolchain (brew install mingw-w64).
#
# Override any of these on the command line:
#   make linux-amd64 CC_LINUX_AMD64=/usr/local/bin/x86_64-linux-musl-gcc
CC_DARWIN_AMD64  ?= clang -arch x86_64
CC_DARWIN_ARM64  ?= clang -arch arm64
CC_LINUX_AMD64   ?= x86_64-linux-musl-gcc
CC_LINUX_ARM64   ?= aarch64-linux-musl-gcc
CC_WINDOWS_AMD64 ?= x86_64-w64-mingw32-gcc

# ── Detect host platform ─────────────────────────────────────────────────────
UNAME_OS   := $(shell uname -s 2>/dev/null || echo Windows_NT)
UNAME_ARCH := $(shell uname -m 2>/dev/null || echo x86_64)

ifeq ($(UNAME_OS),Darwin)
  HOST_OS := darwin
else ifeq ($(UNAME_OS),Linux)
  HOST_OS := linux
else
  HOST_OS := windows
endif

ifeq ($(UNAME_ARCH),arm64)
  HOST_ARCH := arm64
else ifeq ($(UNAME_ARCH),aarch64)
  HOST_ARCH := arm64
else
  HOST_ARCH := amd64
endif

HOST_EXT := $(if $(filter windows,$(HOST_OS)),.exe,)
HOST_BIN  := $(DIST)/$(APP)-$(HOST_OS)-$(HOST_ARCH)$(HOST_EXT)

# ── Phony declarations ────────────────────────────────────────────────────────
.PHONY: all native clean help seed query \
        darwin darwin-amd64 darwin-arm64 \
        linux  linux-amd64  linux-arm64  linux-docker \
        windows windows-amd64

# ─────────────────────────────────────────────────────────────────────────────
# Primary targets
# ─────────────────────────────────────────────────────────────────────────────

## all: build for every platform (darwin + linux + windows)
all: darwin linux windows

## native: build for the current machine — uses the system C compiler, no
##         cross-toolchain required.
native: | $(DIST)
	CGO_ENABLED=1 GOOS=$(HOST_OS) GOARCH=$(HOST_ARCH) \
	  go build $(GOFLAGS) -o $(HOST_BIN) .
	@echo "→  $(HOST_BIN)"

# ─────────────────────────────────────────────────────────────────────────────
# macOS
# Both architectures are built with Apple clang, which ships with Xcode CLT and
# supports -arch on either Intel or Apple Silicon hosts.
# ─────────────────────────────────────────────────────────────────────────────

darwin: darwin-amd64 darwin-arm64

darwin-amd64: | $(DIST)
	CGO_ENABLED=1 GOOS=darwin GOARCH=amd64 CC="$(CC_DARWIN_AMD64)" \
	  go build $(GOFLAGS) -o $(DIST)/$(APP)-darwin-amd64 .
	@echo "→  $(DIST)/$(APP)-darwin-amd64"

darwin-arm64: | $(DIST)
	CGO_ENABLED=1 GOOS=darwin GOARCH=arm64 CC="$(CC_DARWIN_ARM64)" \
	  go build $(GOFLAGS) -o $(DIST)/$(APP)-darwin-arm64 .
	@echo "→  $(DIST)/$(APP)-darwin-arm64"

# ─────────────────────────────────────────────────────────────────────────────
# Linux
# Note: go-duckdb ships prebuilt DuckDB static libraries for Linux that are
# linked against glibc. These cannot be linked with musl toolchains and will
# fail with undefined references like __memcpy_chk / __snprintf_chk.
#
# Install on macOS:
#   brew install filosottile/musl-cross/musl-cross
# This provides: x86_64-linux-musl-gcc  and  aarch64-linux-musl-gcc
#
# Alternative — use Docker (no local cross-compiler needed):
#   make linux-docker
# ─────────────────────────────────────────────────────────────────────────────

linux: linux-amd64 linux-arm64

linux-amd64: | $(DIST)
ifeq ($(HOST_OS),darwin)
	@command -v docker >/dev/null 2>&1 || (echo "docker not found; install Docker Desktop (or run: make native)"; exit 1)
	@docker info >/dev/null 2>&1 || (echo "docker daemon not running; start Docker Desktop and retry"; exit 1)
	docker run --rm \
	  --platform linux/amd64 \
	  -v "$(CURDIR)":/src \
	  -v "$(CURDIR)/$(DIST)":/dist \
	  -w /src \
	  golang:1.24-bookworm \
	  bash -c '\
	    CGO_ENABLED=1 GOOS=linux GOARCH=amd64 \
	      go build $(GOFLAGS) -o /dist/$(APP)-linux-amd64 .'
else
	CGO_ENABLED=1 GOOS=linux GOARCH=amd64 CC=$(CC_LINUX_AMD64) \
	  go build $(GOFLAGS) -o $(DIST)/$(APP)-linux-amd64 .
endif
	@echo "→  $(DIST)/$(APP)-linux-amd64"

linux-arm64: | $(DIST)
ifeq ($(HOST_OS),darwin)
	@command -v docker >/dev/null 2>&1 || (echo "docker not found; install Docker Desktop (or run: make native)"; exit 1)
	@docker info >/dev/null 2>&1 || (echo "docker daemon not running; start Docker Desktop and retry"; exit 1)
	docker run --rm \
	  --platform linux/amd64 \
	  -v "$(CURDIR)":/src \
	  -v "$(CURDIR)/$(DIST)":/dist \
	  -w /src \
	  golang:1.24-bookworm \
	  bash -c '\
	    apt-get update -q && apt-get install -y -q gcc-aarch64-linux-gnu && \
	    CGO_ENABLED=1 GOOS=linux GOARCH=arm64 CC=aarch64-linux-gnu-gcc \
	      go build $(GOFLAGS) -o /dist/$(APP)-linux-arm64 .'
else
	CGO_ENABLED=1 GOOS=linux GOARCH=arm64 CC=$(CC_LINUX_ARM64) \
	  go build $(GOFLAGS) -o $(DIST)/$(APP)-linux-arm64 .
endif
	@echo "→  $(DIST)/$(APP)-linux-arm64"

## linux-docker: build both Linux targets inside a Docker container.
##               No local cross-compiler needed — requires Docker Desktop.
linux-docker: | $(DIST)
	docker run --rm \
	  --platform linux/amd64 \
	  -v "$(CURDIR)":/src \
	  -v "$(CURDIR)/$(DIST)":/dist \
	  -w /src \
	  golang:1.24-bookworm \
	  bash -c '\
	    apt-get update -q && apt-get install -y -q gcc-aarch64-linux-gnu && \
	    CGO_ENABLED=1 GOOS=linux GOARCH=amd64 \
	      go build $(GOFLAGS) -o /dist/$(APP)-linux-amd64 . && \
	    CGO_ENABLED=1 GOOS=linux GOARCH=arm64 CC=aarch64-linux-gnu-gcc \
	      go build $(GOFLAGS) -o /dist/$(APP)-linux-arm64 .'
	@echo "→  $(DIST)/$(APP)-linux-amd64  (Docker)"
	@echo "→  $(DIST)/$(APP)-linux-arm64  (Docker)"

# ─────────────────────────────────────────────────────────────────────────────
# Windows
# Requires the MinGW-w64 toolchain.
#
# Install on macOS:
#   brew install mingw-w64
# This provides: x86_64-w64-mingw32-gcc
# ─────────────────────────────────────────────────────────────────────────────

windows: windows-amd64

windows-amd64: | $(DIST)
	CGO_ENABLED=1 GOOS=windows GOARCH=amd64 CC=$(CC_WINDOWS_AMD64) \
	  go build $(GOFLAGS) -o $(DIST)/$(APP)-windows-amd64.exe .
	@echo "→  $(DIST)/$(APP)-windows-amd64.exe"

# ─────────────────────────────────────────────────────────────────────────────
# Utility targets
# ─────────────────────────────────────────────────────────────────────────────

## clean: remove the dist/ directory
clean:
	@rm -rf $(DIST)
	@echo "cleaned $(DIST)/"

## seed: build the native binary then run 'seed' (generates synthetic Parquet data)
seed: native
	$(HOST_BIN) seed

## query: build the native binary then run 'query summary'
query: native
	$(HOST_BIN) query summary

$(DIST):
	@mkdir -p $(DIST)

# ─────────────────────────────────────────────────────────────────────────────
# Help
# ─────────────────────────────────────────────────────────────────────────────

## help: print this message
help:
	@echo ""
	@echo "Usage: make <target>"
	@echo ""
	@echo "Build targets"
	@echo "  native            Build for the current machine (no cross-compiler needed)"
	@echo "  all               Build for all platforms: darwin + linux + windows"
	@echo ""
	@echo "  darwin            darwin/amd64 + darwin/arm64"
	@echo "  darwin-amd64      macOS Intel binary"
	@echo "  darwin-arm64      macOS Apple Silicon binary"
	@echo ""
	@echo "  linux             linux/amd64 + linux/arm64 (needs musl cross-compilers)"
	@echo "  linux-amd64       Linux x86-64 static binary"
	@echo "  linux-arm64       Linux ARM64 static binary"
	@echo "  linux-docker      Same Linux targets built inside Docker (no local cross-compiler)"
	@echo ""
	@echo "  windows           windows/amd64 (needs mingw-w64)"
	@echo "  windows-amd64     Windows x86-64 binary"
	@echo ""
	@echo "Utility targets"
	@echo "  clean             Remove dist/"
	@echo "  seed              Build native binary + run 'seed'"
	@echo "  query             Build native binary + run 'query summary'"
	@echo ""
	@echo "Cross-compiler setup (macOS host)"
	@echo "  Linux targets:    brew install filosottile/musl-cross/musl-cross"
	@echo "  Windows targets:  brew install mingw-w64"
	@echo "  Linux (Docker):   make linux-docker   (Docker Desktop must be running)"
	@echo ""
	@echo "Override cross-compilers"
	@echo "  make linux-amd64  CC_LINUX_AMD64=my-gcc"
	@echo "  make linux-arm64  CC_LINUX_ARM64=my-arm-gcc"
	@echo "  make windows      CC_WINDOWS_AMD64=my-mingw-gcc"
	@echo ""
	@echo "Detected host: $(HOST_OS)/$(HOST_ARCH)"
	@echo "Output dir:    $(DIST)/"
	@echo ""
