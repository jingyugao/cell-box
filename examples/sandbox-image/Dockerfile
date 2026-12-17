FROM node:22-bookworm-slim
ARG DEBIAN_MIRROR=http://deb.debian.org
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt/lists,sharing=locked \
    sed -i "s|http://deb.debian.org|$DEBIAN_MIRROR|g" /etc/apt/sources.list.d/debian.sources && \
    apt-get -o Acquire::Retries=2 update -qq && \
    DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=2 install -y --no-install-recommends \
      bash ca-certificates curl wget git openssh-client netcat-openbsd rsync tar gzip unzip \
      jq ripgrep fd-find tmux procps util-linux make g++ \
      python3 python3-venv php-cli composer php-curl php-zip php-xml && \
    ln -s /usr/bin/fdfind /usr/local/bin/fd
RUN npm install -g --no-audit --no-fund pnpm@10.33.4 typescript@5.9.3 && npm cache clean --force
RUN python3 -m venv /opt/uv && /opt/uv/bin/pip install --no-cache-dir uv==0.8.3 && \
    ln -s /opt/uv/bin/uv /opt/uv/bin/uvx /usr/local/bin/
RUN curl -fsSL --retry 2 --max-time 180 https://go.dev/dl/go1.25.14.linux-amd64.tar.gz -o /tmp/go.tar.gz && \
    echo 'a21ae5633a269bcd7e90cf767e48225633795e99d831742cbf3397064fee7712  /tmp/go.tar.gz' | sha256sum -c - && \
    tar -C /usr/local -xzf /tmp/go.tar.gz && rm /tmp/go.tar.gz && \
    ln -s /usr/local/go/bin/go /usr/local/go/bin/gofmt /usr/local/bin/
RUN curl -fsSL --retry 2 --max-time 120 https://github.com/jpillora/chisel/releases/download/v1.11.3/chisel_1.11.3_linux_amd64.gz -o /tmp/chisel.gz && \
    echo '93e411b65d08e4524c629757f6b62ba601b6e5174576d3ba24266b671fd0c686  /tmp/chisel.gz' | sha256sum -c - && \
    gzip -dc /tmp/chisel.gz > /usr/local/bin/chisel && chmod 755 /usr/local/bin/chisel && rm /tmp/chisel.gz
COPY git-ssh.conf /etc/cellbox/git-ssh.conf
RUN git config --system core.sshCommand 'ssh -F /etc/cellbox/git-ssh.conf'
