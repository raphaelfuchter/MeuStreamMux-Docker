<div align="center">
  <img src="app/src/main/assets/logo.svg" alt="MeuStreamMux" width="88" height="88" />
  <h1>MeuStreamMux-Docker</h1>
  <p>
    <strong>Servidor Docker para parear vídeos 4K HDR / 1080p com áudio dublado (PT-BR, ES-LAT, EN ou múltiplos idiomas + legendas WebVTT) em tempo real via HLS para Android TV, Nuvio e Stremio.</strong>
  </p>
  <p>
    <img src="https://img.shields.io/badge/Docker-Node%2022%20Alpine-2496ED?logo=docker&logoColor=white" alt="Docker Node 22 Alpine" />
    <img src="https://img.shields.io/badge/FFmpeg-8.x-007808?logo=ffmpeg&logoColor=white" alt="FFmpeg" />
    <img src="https://img.shields.io/badge/Multi--TV-HLS%20VOD%20%2B%20Seek-7B42BC" alt="Multi-TV HLS VOD" />
    <img src="https://img.shields.io/badge/Motor-v1.5.0-65DDFF" alt="Motor v1.5.0" />
  </p>
  <p>
    Fork adaptado de <a href="https://github.com/darkk2493/MeuStreamMux-Android">darkk2493/MeuStreamMux-Android</a> para execução centralizada em qualquer servidor, NAS ou homelab via Docker.
  </p>
</div>

---

## Por que rodar em Docker no servidor em vez do APK na TV?

Quando você tem **várias Android TVs ou TV Boxes em casa**, centralizar o MeuStreamMux em um container Docker traz ganhos imediatos:

- **Zero manutenção nas TVs:** basta colar a URL do manifesto uma vez no Nuvio/Stremio de cada TV — sem precisar instalar APK, conceder permissões de bateria ou manter serviços em segundo plano.
- **Mais estabilidade em 4K HDR e controle completo (seek):** TV Boxes sofrem com pouca RAM, armazenamento lento e economia de energia agressiva do Android. No servidor, o remux entrega playlist HLS VOD completa (permitindo avançar e voltar o vídeo no player) com limpeza contínua de segmentos antigos em `/tmp/mux`, evitando falta de espaço e engasgos.
- **Cache compartilhado entre todas as TVs:** o cache de sondagem do `ffprobe` (`probe-cache.json`, válido por 24h), o cache de busca em memória e a quarentena de links ruins (12h) são aproveitados por todos os dispositivos da rede.
- **Múltiplas TVs ao mesmo tempo:** o limite de reproduções simultâneas é configurável direto no painel (`2`, `4` ou `6` streams) ou via `STREAMMUX_MAX_JOBS` (padrão `4` no Docker).
- **Rede local integrada:** se você já hospeda **AIOStreams**, **Comet** ou listas **IPTV M3U** no mesmo servidor, as consultas acontecem com latência mínima na rede local.

---

## Como funciona por dentro

```mermaid
flowchart LR
    subgraph Fontes["Fontes Stremio / Debrid / VOD"]
        V["Vídeo 4K HDR / 1080p<br/>(Torrentio + TorBox/RD, Comet, AIOStreams)"]
        A["Áudio PT-BR<br/>(FenixFlix, Debrid, IPTV M3U)"]
    end

    subgraph Mux["MeuStreamMux Docker (:7000)"]
        P["Descoberta + FFprobe<br/>(Cache 24h · FPS · Duração · HDR)"]
        R["Pareamento Inteligente<br/>(Δ duração ≤ 8s · Δ FPS ≤ 0.05)"]
        F["FFmpeg Remux HLS VOD<br/>(-c:v copy · AAC · segmentos 6s sob demanda)"]
        P --> R --> F
    end

    subgraph Clientes["Clientes na Rede"]
        TV1["Android TV 1 (Nuvio / Stremio)"]
        TV2["Android TV 2 (Nuvio / Stremio)"]
        TV3["Android TV 3 / VLC"]
    end

    V --> P
    A --> P
    F --> TV1
    F --> TV2
    F --> TV3
```

### Etapas do fluxo

1. **Descoberta e filtragem:** ao buscar um filme ou série (`/stream/{movie|series}/{id}.json`), o servidor consulta os addons cadastrados em paralelo, mantendo apenas streams com cache confirmado (TorBox, Real-Debrid, AllDebrid, Premiumize, Debrid-Link) ou reservas de áudio (FenixFlix / FrostStream / `brasil-rd` / similares). Streams incompatíveis (como 4K AVC ou Dolby Vision puro sem fallback HDR10) e episódios divergentes de séries são descartados antes da sondagem.
2. **Sondagem com cache (`ffprobe`):** analisa duração exata, taxa de quadros (FPS), resolução, perfil de cor (HDR10/SDR) e idioma das trilhas de áudio, salvando os metadados em `probe-cache.json` por 24 horas.
3. **Plano B com IPTV M3U (VOD):** se os addons não retornarem áudio PT-BR compatível e uma lista M3U estiver configurada, o motor consulta o título no Cinemeta e verifica faixas em português na lista VOD.
4. **Pareamento inteligente e auto-sincronia:** cruza faixas de vídeo 4K/1080p com faixas no idioma configurado (`pt-BR`, `es-419`, `en` ou `all`) exigindo diferença de duração de até `8s` (priorizando `≤ 1s`) e compatibilidade de FPS (`≤ 0.05` de diferença), aplicando filtro passa-banda de voz (`300–3000 Hz`) quando precisa calcular offset automático.
5. **Remux sob demanda em HLS VOD:**
   - O `/hls/<token>/index.m3u8` entrega uma playlist `VOD` completa (`#EXT-X-ENDLIST`) calculada pela duração real, habilitando o controle de avançar/voltar (seek) nos players.
   - Se o vídeo e o áudio vêm de fontes diferentes, um processo `ffmpeg` dedicado extrai apenas a faixa de áudio escolhida a partir do ponto atual para um arquivo `.mka` temporário e o entrega via `pipe:0` ao `ffmpeg` principal.
   - O vídeo é copiado integralmente sem reencodificação (`-c:v copy`), preservando **4K HDR10/Dolby Vision** com uso mínimo de CPU.
   - A faixa de áudio é copiada diretamente (`-c:a copy`) quando já está em AAC-LC estéreo (44.1/48 kHz) sem offset configurado; caso contrário, aplica `atrim`/`adelay` (incluindo offset fino global ou por fonte) e converte para AAC 192 kbps estéreo. No modo **Todos os idiomas (`all`)**, entrega também trilhas de áudio secundárias e legendas WebVTT compatíveis no master HLS; se um link de áudio expirar (`403`/`404`/`410`/`502`), invalida o cache e tenta o próximo par automaticamente.
   - Os segmentos MPEG-TS de `6s` são gravados em `/tmp/mux` com pausa automática quando o adiantamento passa de `12` segmentos, limpeza contínua mantendo até `40` segmentos ao redor da posição atual e retomada automática em quedas de rede ou quarentena de `12h` para fontes quebradas.

---

## Principais adaptações deste fork para Docker

- **`Dockerfile` enxuto:** baseado em `node:22-alpine` com `ffmpeg` (inclui `ffprobe`) e `tzdata`, reutilizando diretamente `app/src/main/assets/{server.mjs,configure.html,logo.svg}` sem duplicar código.
- **Painel acessível na LAN (`STREAMMUX_ALLOW_LAN=1`):** libera `/configure`, `/api/config`, `/api/status`, `/api/test-sources`, `/api/test-m3u` e `/api/clear-cache` para IPs privados da rede local (RFC1918) e atrás de proxy reverso HTTPS (`STREAMMUX_ORIGIN`).
- **Multi-idioma + legendas WebVTT + diagnóstico em tempo real:** sincronizado com o motor v1.5.0 do upstream (`audioMode`: `pt-BR`, `es-419`, `en`, `all`), offset manual por fonte, teste direto da lista IPTV M3U, aviso automático quando buscas em segundo plano terminam e medidor de streams ativos / uso temporário HLS.
- **Suporte multi-TV (`2 / 4 / 6` no painel ou `STREAMMUX_MAX_JOBS=4`):** configura o máximo de streams simultâneos tanto na interface web quanto por variável de ambiente.
- **Gerador Torrentio multi-Debrid no painel Web:** botão para gerar o manifesto do Torrentio já configurado para **TorBox**, **Real-Debrid**, **AllDebrid** ou **Premiumize**, com trackers brasileiros quando em PT-BR.
- **Bootstrap opcional com `TORBOX_API_KEY`:** permite pré-configurar o Torrentio + TorBox automaticamente no primeiro boot quando `config.local.json` ainda não existe.
- **Healthcheck nativo (`GET /healthz`):** valida que o servidor HTTP, o `ffmpeg` e o `ffprobe` estão operacionais.

---

## Instalação rápida

### Opção 1: Docker Compose (imagem pré-compilada no GHCR — `amd64` e `arm64`)

Baixe o [`docker-compose.yml`](docker-compose.yml) (ou clone o repositório) e suba o container informando o IP do seu servidor na variável `STREAMMUX_IP` (para que os links gerados para as TVs apontem para o IP da máquina na LAN, e não para o IP interno da bridge Docker):

```bash
git clone https://github.com/raphaelfuchter/MeuStreamMux-Docker.git
cd MeuStreamMux-Docker
STREAMMUX_IP=192.168.1.50 docker compose up -d
```

Se quiser iniciar já com TorBox pré-configurado na primeira subida:

```bash
STREAMMUX_IP=192.168.1.50 TORBOX_API_KEY=sua_chave_aqui docker compose up -d
```

*(Caso queira compilar a imagem localmente a partir do código-fonte, basta adicionar `--build` ao comando acima).*

### Opção 2: Docker CLI puro

```bash
docker run -d \
  --name meustreammux \
  --restart unless-stopped \
  -p 7000:7000 \
  -e STREAMMUX_IP=192.168.1.50 \
  -e STREAMMUX_ALLOW_LAN=1 \
  -e STREAMMUX_MAX_JOBS=4 \
  -v "$(pwd)/data:/data" \
  -v "$(pwd)/tmp:/tmp/mux" \
  ghcr.io/raphaelfuchter/meustreammux-docker:latest
```

### Opção 3: Atrás de proxy reverso HTTPS (Caddy / Traefik / Nginx)

Para expor via domínio HTTPS (ex.: `https://mux.seudominio.com`), defina `STREAMMUX_ORIGIN` no ambiente com a URL pública completa e **restrinja as rotas de administração** (`/`, `/configure`, `/api/*`, `/play-latest.m3u8`) à sua rede local ou autenticação SSO:

```caddyfile
mux.seudominio.com {
    @admin path / /configure /api/* /play-latest.m3u8
    @external not remote_ip 192.168.0.0/16 10.0.0.0/8 172.16.0.0/12 127.0.0.0/8
    handle @admin {
        respond @external "Forbidden" 403
        reverse_proxy 127.0.0.1:7000
    }
    handle {
        reverse_proxy 127.0.0.1:7000
    }
}
```

---

## Configuração com TorBox e instalação nas Android TVs

1. Acesse o painel no navegador:
   ```text
   http://<IP_DO_SERVIDOR>:7000/configure
   ```
2. Na aba **Fontes e Pareamento**, adicione pelo menos uma fonte de vídeo e uma de áudio PT-BR:
   - **Debrid via Torrentio:** clique no gerador de **Torrentio**, escolha o provedor (`TorBox`, `Real-Debrid`, `AllDebrid` ou `Premiumize`) e cole sua API Key (ex.: [torbox.app/settings](https://torbox.app/settings?section=account)).
   - **TorBox / outros Debrids via Comet, Meteor ou AIOStreams:** configure sua chave Debrid no addon desejado e cole a URL do `manifest.json` gerada.
   - **Áudio PT-BR:** o **FenixFlix** já vem pré-preenchido por padrão (sem tokens pessoais); você também pode adicionar seu link do **FrostStream**, **Brasil RD** ou informar sua **Lista IPTV M3U (VOD)** na aba **Qualidade e Áudio**.
3. Clique em **Testar fontes ativas** e depois em **Salvar Configurações**.
4. Vá até a aba **Links e VLC**, clique em **Copiar Link de Rede**:
   ```text
   http://<IP_DO_SERVIDOR>:7000/a/<token>/manifest.json
   ```
5. Cole esse link na área de Addons do **Nuvio** ou **Stremio** em cada Android TV da sua casa.
   - Na **primeira busca** de um título novo, aguarde ~15–20 segundos enquanto o `ffprobe` sonda as fontes; nas buscas seguintes, o resultado vem quase instantaneamente do cache de 24h.

---

## Variáveis de ambiente

| Variável | Padrão | Descrição |
|---|---|---|
| `PORT` | `7000` | Porta HTTP do servidor e dos manifestos/streams HLS. |
| `DATA_DIR` | `/data` | Diretório persistente para `config.local.json` e `probe-cache.json`. |
| `TMPDIR` | `/tmp/mux` | Diretório temporário para `.mka` e segmentos HLS `.ts` (mapeado em `./tmp`). |
| `STREAMMUX_IP` | IP da interface | IPv4 anunciado nos links de rede (`192.168.1.50`, etc.). Obrigatório em Docker bridge. |
| `STREAMMUX_ORIGIN` | `http://<IP>:7000` | Origem pública usada nas URLs caso acesse via HTTPS / proxy reverso. |
| `STREAMMUX_ALLOW_LAN` | `1` (no Docker) | Libera acesso ao painel `/configure` e `/api/status` para a rede local privada (RFC1918). |
| `STREAMMUX_MAX_JOBS` | `4` (no Docker) | Limite padrão de streams HLS ativos simultaneamente (sobrescrito se configurado no painel: `2`, `4` ou `6`). |
| `STREAMMUX_IDLE_MS` | `600000` (10 min) | Tempo mínimo de inatividade antes de encerrar e limpar uma sessão HLS. |
| `TORBOX_API_KEY` | *(vazio)* | Opcional. Pré-popula Torrentio + TorBox no primeiro boot se não houver addons salvos. |
| `TZ` | `America/Sao_Paulo` | Fuso horário do container para logs e agendamentos. |

---

## Endpoints principais

| Rota | Método | Descrição |
|---|---|---|
| `/configure` | `GET` | Painel web de configuração de fontes, qualidade, ajuste fino de áudio e diagnóstico. |
| `/a/<token>/manifest.json` | `GET` | Manifesto Stremio/Nuvio protegido por token aleatório gerado no servidor. |
| `/hls/<token>/index.m3u8` | `GET` / `HEAD` | Playlist HLS VOD gerada sob demanda com suporte a avançar/voltar (seek). |
| `/play-latest.m3u8` | `GET` | Redireciona para o último stream HLS ativo (útil para abrir no VLC). |
| `/api/status` | `GET` | Métricas em tempo real (streams ativos, sondagens, sessões, buscas, uso de RAM e disco temporário HLS; aceita `?light=1`). |
| `/api/test-m3u` | `POST` | Valida o acesso HTTP à lista IPTV M3U informada e conta entradas detectadas. |
| `/healthz` | `GET` | Healthcheck leve para Docker (`200` quando servidor e FFmpeg/FFprobe estão prontos). |

---

## Armazenamento e desempenho

- O volume `/data` guarda apenas `config.local.json` e `probe-cache.json` (alguns KB/MB).
- O diretório `/tmp/mux` recebe os buffers temporários de áudio (`.mka`, limitados a 512 MB por faixa) e os segmentos HLS (`.ts`). O `docker-compose.yml` mapeia `./tmp:/tmp/mux` sem limite rígido de RAM, enquanto o motor mantém apenas ~40 segmentos ativos ao redor do ponto assistido e pausa o adiantamento automaticamente quando passa de 12 segmentos à frente.

---

## Build Android original (upstream)

Este repositório mantém intacta a estrutura do app Android original ([`MeuStreamMux-Android`](https://github.com/darkk2493/MeuStreamMux-Android)) em `app/` e `.github/workflows/`.

<details>
<summary>Instruções originais do app Android (SDK 26–34)</summary>

App Kotlin para celular, Android TV e TV Box, com motor MeuStreamMux 1.4.0. SDK mínimo 26 e alvo 34.

- Use **Actions → Build Android APK → Run workflow**. Arquitetura padrão `arm64-v8a` (ou `universal` para incluir `armeabi-v7a`).
- Para build local no Linux: JDK 17, SDK 34, Gradle 8.7, APT, GnuPG, Python 3.10+, `binutils` e `patchelf`. Rode `bash scripts/fetch-runtime.sh arm64-v8a` e `gradle :app:assembleDebug`.

</details>

---

## Créditos

- Projeto original e motor MeuStreamMux: [**VitalDev (@darkk2493)**](https://github.com/darkk2493/MeuStreamMux-Android)
- Adaptação Docker, suporte multi-TV e atalho TorBox: [**raphaelfuchter**](https://github.com/raphaelfuchter)
