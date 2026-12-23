# Self-hosted ephemeral GitHub Actions runner image.
# Language-agnostic base: Ubuntu + actions/runner + popular build/CI CLI tools.
# Language runtimes (Go, Node, Python, etc.) are installed by workflows via
# setup-* actions into RUNNER_TOOL_CACHE (/opt/hostedtoolcache).
ARG UBUNTU_VERSION=24.04
FROM ubuntu:${UBUNTU_VERSION}

ARG RUNNER_VERSION
ARG TASK_VERSION
ARG JUST_VERSION
ARG YQ_VERSION
ARG GH_VERSION
ARG IMAGE_OS
ARG TARGETARCH=amd64
ARG DEBIAN_FRONTEND=noninteractive

SHELL ["/bin/bash", "-o", "pipefail", "-c"]

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      git \
      git-lfs \
      sudo \
      tar \
      gzip \
      unzip \
      xz-utils \
      zstd \
      lsb-release \
      openssh-client \
      rsync \
      build-essential \
      pkg-config \
      jq \
      patch \
      ripgrep \
 && rm -rf /var/lib/apt/lists/*

# Match GitHub-hosted runners: user "runner" (uid 1001) with passwordless sudo.
# GID 2375 matches the docker socket group of a dind sidecar (--group 2375).
RUN groupadd --gid 2375 docker \
 && useradd --create-home --uid 1001 --shell /bin/bash --groups docker runner \
 && echo "runner ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/runner \
 && chmod 440 /etc/sudoers.d/runner

ENV RUNNER_TOOL_CACHE=/opt/hostedtoolcache \
    AGENT_TOOLSDIRECTORY=/opt/hostedtoolcache \
    ImageOS=${IMAGE_OS}

RUN mkdir -p /opt/hostedtoolcache && chown runner:runner /opt/hostedtoolcache

# Install language-agnostic CLI tools (make is included in build-essential):
# task (go-task/task), just, yq, and gh (GitHub CLI).
RUN test -n "$TASK_VERSION" \
 && curl -fsSL "https://github.com/go-task/task/releases/download/v${TASK_VERSION}/task_linux_${TARGETARCH}.tar.gz" \
    | tar -C /usr/local/bin -xz task \
 && test -n "$JUST_VERSION" \
 && case "$TARGETARCH" in \
      amd64) just_arch="x86_64" ;; \
      arm64) just_arch="aarch64" ;; \
      *) echo "Unsupported arch: $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && curl -fsSL "https://github.com/casey/just/releases/download/${JUST_VERSION}/just-${JUST_VERSION}-${just_arch}-unknown-linux-musl.tar.gz" \
    | tar -C /usr/local/bin -xz just \
 && test -n "$YQ_VERSION" \
 && curl -fsSL "https://github.com/mikefarah/yq/releases/download/v${YQ_VERSION}/yq_linux_${TARGETARCH}" \
    -o /usr/local/bin/yq \
 && chmod +x /usr/local/bin/yq \
 && test -n "$GH_VERSION" \
 && curl -fsSL "https://github.com/cli/cli/releases/download/v${GH_VERSION}/gh_${GH_VERSION}_linux_${TARGETARCH}.tar.gz" \
    | tar -C /usr/local/bin --strip-components=2 -xz "gh_${GH_VERSION}_linux_${TARGETARCH}/bin/gh" \
 && task --version \
 && just --version \
 && yq --version \
 && gh --version

# Install actions/runner
WORKDIR /home/runner/actions-runner
RUN test -n "$RUNNER_VERSION" \
 && case "$TARGETARCH" in \
      amd64) runner_arch="x64" ;; \
      arm64) runner_arch="arm64" ;; \
      *) echo "Unsupported arch: $TARGETARCH" >&2; exit 1 ;; \
    esac \
 && curl -fsSL "https://github.com/actions/runner/releases/download/v${RUNNER_VERSION}/actions-runner-linux-${runner_arch}-${RUNNER_VERSION}.tar.gz" \
    | tar xz \
 && ./bin/installdependencies.sh \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /home/runner/work \
 && chown -R runner:runner /home/runner

COPY --chmod=0755 image/entrypoint.sh /entrypoint.sh
ENTRYPOINT ["/entrypoint.sh"]
