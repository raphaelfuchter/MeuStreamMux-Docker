#!/usr/bin/env bash
set -euo pipefail

ZIMA_HOST="${ZIMA_HOST:-192.168.68.19}"
ZIMA_USER="${ZIMA_USER:-raphael}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

if [[ -f "$SCRIPT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$SCRIPT_DIR/.env"
  set +a
fi

STREAMMUX_IP="${STREAMMUX_IP:-$ZIMA_HOST}"
STREAMMUX_ORIGIN="${STREAMMUX_ORIGIN:-}"
STREAMMUX_ALLOW_LAN="${STREAMMUX_ALLOW_LAN:-1}"
STREAMMUX_MAX_JOBS="${STREAMMUX_MAX_JOBS:-4}"
TORBOX_API_KEY="${TORBOX_API_KEY:-}"

export STREAMMUX_IP STREAMMUX_ORIGIN STREAMMUX_ALLOW_LAN STREAMMUX_MAX_JOBS TORBOX_API_KEY

COMPOSE_B64=$(python3 - <<'PY'
import base64, os
tpl = f"""name: meustreammux
services:
  meustreammux:
    container_name: meustreammux
    image: localhost:5051/meustreammux:latest
    pull_policy: always
    restart: unless-stopped
    network_mode: bridge
    ports:
      - target: 7000
        published: "7000"
        protocol: tcp
    environment:
      PORT: "7000"
      DATA_DIR: /data
      TMPDIR: /tmp/mux
      STREAMMUX_IP: "{os.environ['STREAMMUX_IP']}"
      STREAMMUX_ORIGIN: "{os.environ['STREAMMUX_ORIGIN']}"
      STREAMMUX_ALLOW_LAN: "{os.environ['STREAMMUX_ALLOW_LAN']}"
      STREAMMUX_MAX_JOBS: "{os.environ['STREAMMUX_MAX_JOBS']}"
      TORBOX_API_KEY: "{os.environ['TORBOX_API_KEY']}"
      TZ: America/Sao_Paulo
    volumes:
      - /DATA/AppData/meustreammux/data:/data
    tmpfs:
      - /tmp/mux:size=2048m
    labels:
      icon: https://raw.githubusercontent.com/raphaelfuchter/MeuStreamMux-Docker/main/app/src/main/res/mipmap-xxxhdpi/ic_launcher.png
      io.zimaos.app.id: zimaapp://v2app/meustreammux
x-casaos:
  author: raphaelfuchter
  category: Media
  hostname: ""
  icon: https://raw.githubusercontent.com/raphaelfuchter/MeuStreamMux-Docker/main/app/src/main/res/mipmap-xxxhdpi/ic_launcher.png
  index: /configure
  is_uncontrolled: false
  main: meustreammux
  port_map: "7000"
  scheme: http
  store_app_id: meustreammux
  title:
    custom: MeuStreamMux
    en_US: MeuStreamMux
"""
print(base64.b64encode(tpl.encode()).decode())
PY
)

SSH=(ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new "${ZIMA_USER}@${ZIMA_HOST}")

echo "Enviando source, buildando e subindo meustreammux no ZimaOS..."
COPYFILE_DISABLE=1 tar -C "$SCRIPT_DIR" -czf - --exclude='.git' --exclude='.env' . | \
  "${SSH[@]}" "set -e
    rm -rf /DATA/AppData/meustreammux/src
    mkdir -p /DATA/AppData/meustreammux/src /DATA/AppData/meustreammux/data
    tar -xzf - -C /DATA/AppData/meustreammux/src
    export DOCKER_CONFIG=/tmp/dockercfg-raphael
    mkdir -p /tmp/dockercfg-raphael
    docker build -t localhost:5051/meustreammux:latest /DATA/AppData/meustreammux/src
    docker push localhost:5051/meustreammux:latest
    docker run --rm -v /var/lib/casaos/apps/meustreammux:/a alpine sh -c 'echo ${COMPOSE_B64} | base64 -d > /a/docker-compose.yml && chmod 600 /a/docker-compose.yml'
    docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v /var/lib/casaos/apps/meustreammux:/var/lib/casaos/apps/meustreammux docker:cli compose -f /var/lib/casaos/apps/meustreammux/docker-compose.yml up -d --force-recreate
  "

echo "Pronto! Painel: http://${ZIMA_HOST}:7000/configure"
