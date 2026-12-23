<p align="center"><img src="./logo.svg" alt="MeuStreamMux logo" width="96"></p>

<h1 align="center">MeuStreamMux</h1>

<p align="center">Local Real-Time Media Remuxing &amp; Voice Activity Detection (VAD) Audio Synchronization Engine for Android TV, Fire TV &amp; Android</p>

<p align="center">
  <img alt="Node.js runtime" src="https://img.shields.io/badge/Node.js-Runtime-339933?style=flat-square&amp;logo=nodedotjs&amp;logoColor=white">
  <img alt="FFmpeg media processing" src="https://img.shields.io/badge/FFmpeg-Media%20processing-007808?style=flat-square&amp;logo=ffmpeg&amp;logoColor=white">
  <img alt="Android 8.0+" src="https://img.shields.io/badge/Android-8.0%2B-16874E?style=flat-square&amp;logo=android&amp;logoColor=white">
  <img alt="License not stated" src="https://img.shields.io/badge/License-Not%20stated-6B7280?style=flat-square">
</p>

<p align="center"><a href="#technical-overview">English</a> · <a href="#visão-geral-técnica">Português (Brasil)</a> · <a href="https://github.com/darkk2493/MeuStreamMux-Android/releases">GitHub Releases</a></p>

## Technical overview

MeuStreamMux runs a local **Node.js** media service on the Android device. The bundled **FFprobe** inspects the inputs and **FFmpeg** analyzes audio samples and produces HLS playlists and segments on demand. A player can connect on the same device or over the local network.

| Feature | How it works |
| --- | --- |
| **External audio synchronization** | The engine filters audio samples from both tracks to **300–3,000 Hz**. Adaptive voice activity detection (VAD) identifies speech and silence, downweights windows with little usable speech, and compares speech patterns across several points to estimate the audio offset. |
| **Incompatible cut detection** | If windows produce conflicting offsets, the engine can flag the pair as incompatible and withhold automatic alignment. |
| **On-demand HLS remuxing** | Direct remuxing packages the selected tracks into HLS. FFmpeg copies the compressed video stream with `-c:v copy` and processes the audio as needed. |
| **Keyframe seek and resume** | The direct remux path places `-ss` before the FFmpeg input and uses a video keyframe as the restart point. When the total duration is available, the server provides it to compatible players through `X-Stream-Duration-Ms` and `#EXT-X-TOTAL-DURATION`. |
| **Extended pause** | A **15-minute inactivity window** keeps the HLS session available during a pause. |
| **LAN configuration** | The responsive `/configure` panel is available from a browser on the same network at `http://<DEVICE_IP>:7000/configure` by default. |

## Quick installation

1. On Fire TV or Android TV, open **Downloader by AFTVnews**, enter **`5098651`**, and install the APK. You can also open the [Downloader shortcut](https://aftv.news/5098651).
2. To install from a browser, download the APK from [GitHub Releases](https://github.com/darkk2493/MeuStreamMux-Android/releases). Choose the **universal** build if you are unsure whether the device uses ARM64 or ARMv7. When prompted, allow the app that opened the APK to install it.
3. Open **MeuStreamMux**, select **Ligar Servidor**, and open **Painel de Configurações**. To connect a player, copy the local manifest link for playback on the same device or the network link for playback on another device on the same LAN.

## Ecosystem and community forks

| Project | Role |
| --- | --- |
| [NuvioMux-TV](https://github.com/darkk2493/NuvioMux-TV) | Playback client for Android TV and Fire TV. |
| [MeuStreamMux-Windows](https://github.com/darkk2493/MeuStreamMux-Windows) | Desktop edition of the media engine for Windows. |
| [raphaelfuchter/MeuStreamMux-Docker](https://github.com/raphaelfuchter/MeuStreamMux-Docker) | Community-maintained Docker/Linux fork. |

## Visão geral técnica

O MeuStreamMux executa um serviço de mídia em **Node.js** no próprio dispositivo Android. O **FFprobe** identifica as faixas e suas durações, e o **FFmpeg** analisa amostras de áudio e gera playlists e segmentos HLS sob demanda. O player pode se conectar no mesmo aparelho ou pela rede local.

| Recurso | Como funciona |
| --- | --- |
| **Sincronização de áudio externo** | O motor filtra amostras das duas faixas entre **300 e 3.000 Hz**. A detecção adaptativa de atividade vocal (VAD) distingue fala de silêncio, reduz o peso de trechos com pouca fala útil e compara vários pontos para estimar o deslocamento do áudio. |
| **Proteção contra cortes incompatíveis** | Quando trechos apontam deslocamentos conflitantes, o motor pode sinalizar a incompatibilidade e deixar de aplicar o ajuste automático. |
| **Remux HLS sob demanda** | O FFmpeg empacota as faixas selecionadas em HLS, copia o vídeo comprimido com `-c:v copy`, sem recodificá-lo, e processa o áudio quando necessário. |
| **Retomada por quadro-chave** | No remux direto, o FFmpeg recebe `-ss` antes da entrada e usa um quadro-chave como ponto de retomada. Quando disponível, a duração total é enviada aos players compatíveis em `X-Stream-Duration-Ms` e `#EXT-X-TOTAL-DURATION`. |
| **Pausa estendida** | A sessão HLS permanece disponível durante uma janela de **15 minutos de inatividade**. |
| **Painel na rede local** | A interface responsiva fica em `http://<IP_DO_APARELHO>:7000/configure` por padrão e pode ser aberta pelo navegador de outro aparelho na mesma rede. |

## Instalação rápida

1. Na Fire TV ou Android TV, abra o **Downloader by AFTVnews**, digite **`5098651`** e instale o APK. Você também pode abrir o [atalho do Downloader](https://aftv.news/5098651).
2. Pelo navegador, baixe o APK em [GitHub Releases](https://github.com/darkk2493/MeuStreamMux-Android/releases). Escolha a versão **universal** se tiver dúvida entre ARM64 e ARMv7. Se o Android solicitar, autorize a instalação pelo aplicativo que abriu o APK.
3. Abra o **MeuStreamMux**, toque em **Ligar Servidor** e acesse o **Painel de Configurações**. Para conectar o player, copie o link local do manifesto se estiver no mesmo aparelho ou o link de rede se estiver em outro dispositivo da mesma rede.

## Build

O workflow [Build Android APK](./.github/workflows/build-apk.yml) gera APKs `universal` (ARM64 e ARMv7) ou `arm64-v8a`. Use **Actions → Build Android APK → Run workflow**. O canal padrão `preview` usa o pacote `com.meustreammux.android.preview`. O canal `release` usa o pacote `com.meustreammux.android` e exige a assinatura do mantenedor. Para atualizar uma instalação existente, mantenha o mesmo ID de pacote e a mesma assinatura.

Para compilar localmente no Linux, use JDK 17, Android SDK 34, Gradle 8.7, APT, GnuPG, Python 3.10+, binutils e patchelf. Para gerar um APK de teste universal, execute:

```bash
bash scripts/fetch-runtime.sh universal
gradle :app:assembleDebug -PmuxAbi=universal
```

## Licença e créditos

A licença do projeto não está declarada nesta cópia do repositório. Os avisos de licença das dependências empacotadas são incluídos no APK.

Criado e mantido por [VitalDev (@darkk2493)](https://github.com/darkk2493).
