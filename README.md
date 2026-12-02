# MeuStreamMux-Docker

Fork de [`darkk2493/MeuStreamMux-Android`](https://github.com/darkk2493/MeuStreamMux-Android) adaptado para rodar o motor **MeuStreamMux 1.4.0** em **Docker / ZimaOS**, centralizando cache e muxing HLS 4K HDR/1080p + áudio PT-BR para múltiplas Android TVs na rede local.

## O que mudou para Docker / ZimaOS

- **`Dockerfile` + `docker-compose.yml` + `deploy-zimaos.sh`**: empacota `server.mjs`, `configure.html` e `logo.svg` sobre `node:22-alpine` + `ffmpeg`/`ffprobe`, com `tmpfs` para segmentos HLS e healthcheck em `/healthz`.
- **`STREAMMUX_ALLOW_LAN=1`**: libera o painel `/configure`, `/api/config`, `/api/status` e `/api/test-sources` para IPs privados da rede local (RFC1918) e atrás de reverse proxy HTTPS (`STREAMMUX_ORIGIN`).
- **`STREAMMUX_MAX_JOBS=4`**: remove o limite fixo de 2 streams simultâneos para atender 3+ TVs ao mesmo tempo.
- **TorBox**:
  - No painel `/configure`, botão **Atalho TorBox (Torrentio)** gera a URL do Torrentio com TorBox e trackers PT-BR (`comando`, `bludv`, `micoleaodublado`).
  - Também aceita qualquer manifest Stremio compatível (AIOStreams, Comet, FenixFlix) e variável opcional `TORBOX_API_KEY` na inicialização inicial.

## Como subir

### Docker Compose genérico

```bash
STREAMMUX_IP=192.168.68.19 docker compose up -d --build
```

### ZimaOS

```bash
./deploy-zimaos.sh
```

Depois abra `http://<IP_DO_ZIMAOS>:7000/configure`, configure suas fontes (ex: Torrentio+TorBox / AIOStreams + FenixFlix ou IPTV M3U), salve e copie o **Link de Rede** (`http://<IP>:7000/a/<token>/manifest.json`) para instalar no Nuvio/Stremio de cada Android TV.

---

# MeuStreamMux-Android · v1.1.0

App Kotlin para celular, Android TV e TV Box, com motor MeuStreamMux 1.4.0. SDK mínimo 26 e alvo 34.

## Build pelo GitHub Actions

Use **Actions → Build Android APK → Run workflow**. A arquitetura padrão é `arm64-v8a`. Selecione `universal` para incluir também `armeabi-v7a`.

| Opção | Assinatura e pacote | Artefato ARM64 |
|---|---|---|
| `preview` (padrão) | Keystore de teste versionada, pacote `com.meustreammux.android.preview`. Funciona em forks sem secrets. | `MeuStreamMux-v1.1.0-arm64-preview.apk` |
| `release` | Keystore privada do mantenedor, pacote `com.meustreammux.android`. | `MeuStreamMux-v1.1.0-arm64.apk` |

A chave do preview é pública e serve a instalações de teste. Preserve o arquivo `app/signing/preview.p12` para atualizar previas existentes. O workflow verifica a assinatura e a impressão digital desse certificado. Um release oficial requer os secrets `MUX_RELEASE_KEYSTORE_BASE64`, `MUX_RELEASE_STORE_PASSWORD`, `MUX_RELEASE_KEY_ALIAS` e `MUX_RELEASE_KEY_PASSWORD`. Use a mesma chave em todos os releases e mantenha o `versionCode` crescente.

Para atualizar uma instalação já existente sem perder os links, o APK precisa ter o mesmo ID de pacote e a mesma assinatura da instalação anterior. Builds antigos feitos com a chave de debug temporária do GitHub só aceitam atualização por cima se essa chave original estiver disponível. O preview tem ID diferente e pode coexistir, mas começa com sua própria configuração.

O workflow baixa os pacotes do Termux Main com verificação do índice APT e empacota as dependências ELF. Os avisos encontrados nos pacotes são incluídos no APK. Para build local no Linux, use JDK 17, SDK 34, Gradle 8.7, APT, GnuPG, Python 3.10+, binutils e patchelf. Rode `bash scripts/fetch-runtime.sh arm64-v8a` e `gradle :app:assembleDebug`. Para universal, passe `universal` ao script e `-PmuxAbi=universal` ao Gradle.

## Reprodução

O serviço segura um wake lock parcial e pede prioridade para Wi-Fi enquanto o motor está ativo. O efeito do Wi-Fi lock depende da API, do dispositivo e do estado da tela. Em 4K, o HLS procura disponibilizar três segmentos iniciais e libera com dois se o terceiro atrasar. O alvo continua em 3 s por segmento e a duração efetiva depende dos quadros-chave.

Abra o painel interno para cadastrar as fontes e copie o manifesto local ou de rede para o Nuvio. Use **Desligar Servidor** no app ou na notificação para encerrar o motor.

