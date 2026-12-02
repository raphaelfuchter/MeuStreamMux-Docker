FROM node:22-alpine

RUN apk add --no-cache ffmpeg tzdata

WORKDIR /app
RUN mkdir -p /data /tmp/mux

COPY app/src/main/assets/server.mjs app/src/main/assets/configure.html app/src/main/assets/logo.svg ./

ENV PORT=7000 \
    DATA_DIR=/data \
    TMPDIR=/tmp/mux \
    STREAMMUX_ALLOW_LAN=1 \
    STREAMMUX_MAX_JOBS=4 \
    TZ=America/Sao_Paulo

EXPOSE 7000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.PORT||7000)+'/healthz').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

CMD ["node", "server.mjs"]
