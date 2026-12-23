package com.meustreammux.android

import android.app.*
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.ConnectivityManager
import android.net.NetworkCapabilities
import android.net.wifi.WifiManager
import android.os.*
import java.io.File
import java.net.Inet4Address
import java.nio.file.Files
import java.util.concurrent.TimeUnit

class MuxBackgroundService : Service() {
    companion object {
        private val recentLogs = ArrayDeque<String>()
        private val logLock = Any()
        private const val LOG_LIMIT = 40
        fun lastLogs(): String = synchronized(logLock) { recentLogs.joinToString("\n") }

        internal fun safeLog(line: String): String = line.replace(Regex("https?://[^\\s\"'<>]+", RegexOption.IGNORE_CASE), "[URL privada]")
                .replace(Regex("/(?:a|hls)/[\\w.-]+"), "/[token]")
                .replace(Regex("(?i)\\b(?:authorization|cookie|proxy-authorization|set-cookie)\\s*:.*"), "[cabeçalho privado]")
                .replace(Regex("(?i)\\b(?:token|api[_-]?key|password|secret|signature|username)=[^&\\s]+"), "[credencial]")
        private fun recordLog(line: String) {
            if (line.isBlank() || line.contains(" JSON: ")) return
            val safe = safeLog(line)
            synchronized(logLock) {
                if (recentLogs.size >= LOG_LIMIT) recentLogs.removeFirst()
                recentLogs.addLast(safe.take(400))
            }
        }

        private val tempLock = Any()
        private val activeTemp = mutableSetOf<File>()
        const val STOP = "com.meustreammux.android.STOP"
        @Volatile var activePort = 0
            private set
        @Volatile var enabled = false
            private set
        @Volatile var message = "Servidor desligado"
            private set
    }

    private val main = Handler(Looper.getMainLooper())
    @Volatile private var listening = false
    private val startupTimeout = Runnable {
        if (enabled && !listening && !stopping) {
            message = "O motor não iniciou nas portas 7000 a 7010 em 20 s."
            recordLog(message)
            stopSelf()
        }
    }
    private val lock = Any()
    private var child: java.lang.Process? = null
    private var wakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null
    @Volatile private var stopping = false

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == STOP) {
            stopSelf()
            return START_NOT_STICKY
        }
        if (enabled) return START_NOT_STICKY
        val notification = foregroundNotification()
        if (Build.VERSION.SDK_INT >= 34) {
            startForeground(7000, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_MEDIA_PLAYBACK)
        } else {
            startForeground(7000, notification)
        }
        enabled = true
        message = "Iniciando servidor…"
        synchronized(logLock) { recentLogs.clear() }
        recordLog(message)
        wakeLock = getSystemService(PowerManager::class.java)
            .newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "MeuStreamMux:server")
            .apply { setReferenceCounted(false); acquire() }
        acquireWifiLock()
        main.postDelayed(startupTimeout, 20000)
        Thread({ runEngine() }, "mux-engine").start()
        return START_NOT_STICKY
    }

    private fun runEngine() {
        var sessionTemp: File? = null
        var engineProcess: java.lang.Process? = null
        try {
            val engine = File(filesDir, "engine").apply { mkdirs() }
            val data = File(filesDir, "data").apply { mkdirs() }
            val temp = synchronized(tempLock) {
                cacheDir.listFiles()?.filter { it.isDirectory && (it.name.startsWith("mux-hls-") || it.name == "hls") && it !in activeTemp }
                    ?.forEach { it.deleteRecursively() }
                Files.createTempDirectory(cacheDir.toPath(), "mux-hls-").toFile().also { activeTemp.add(it) }
            }
            sessionTemp = temp
            val marker = Files.createTempFile(temp.toPath(), "write-test-", ".tmp")
            Files.delete(marker)
            recordLog("Diretório temporário HLS gravável.")
            for (name in listOf("server.mjs", "configure.html", "logo.svg")) {
                assets.open(name).use { input ->
                    File(engine, name).outputStream().use { input.copyTo(it) }
                }
            }
            val caBundle = File(engine, "cacert.pem").also { file ->
                assets.open("termux-runtime/cacert.pem").use { input ->
                    file.outputStream().use { input.copyTo(it) }
                }
            }
            val native = File(applicationInfo.nativeLibraryDir)
            val node = File(native, "libnode.so")
            val ffmpeg = File(native, "libffmpeg.so")
            val ffprobe = File(native, "libffprobe.so")
            check(listOf(node, ffmpeg, ffprobe).all { it.isFile && it.canExecute() }) {
                "Motor nativo ausente ou não executável para esta ABI."
            }
            val builder = ProcessBuilder(node.absolutePath, File(engine, "server.mjs").absolutePath)
                .directory(data).redirectErrorStream(true)
            builder.environment().apply {
                put("PORT", "7000")
                put("DATA_DIR", data.absolutePath)
                put("TMPDIR", temp.absolutePath)
                put("FFMPEG_PATH", ffmpeg.absolutePath)
                put("FFPROBE_PATH", ffprobe.absolutePath)
                put("LD_LIBRARY_PATH", native.absolutePath)
                put("SSL_CERT_FILE", caBundle.absolutePath)
                put("CURL_CA_BUNDLE", caBundle.absolutePath)
                put("NODE_EXTRA_CA_CERTS", caBundle.absolutePath)
                localIpv4()?.let { put("STREAMMUX_IP", it) }
            }
            val process = synchronized(lock) {
                if (stopping) return
                builder.start().also { child = it }
            }
            engineProcess = process
            // redirectErrorStream(true) combines stdout and stderr into this pipe.
            var lastError: String? = null
            process.inputStream.bufferedReader().useLines { lines ->
                lines.forEach {
                    recordLog(it)
                    val port = it.removePrefix("MUX_LISTENING=").toIntOrNull()
                    if (!listening && it.startsWith("MUX_LISTENING=") && port != null && port in 7000..7010) {
                        listening = true
                        main.removeCallbacks(startupTimeout)
                        main.post {
                            if (!stopping && process.isAlive) {
                                activePort = port
                                message = "Servidor em execução"
                                getSystemService(NotificationManager::class.java).notify(7000, foregroundNotification())
                            }
                        }
                    }
                    if (Regex("Error:|EADDRINUSE|EACCES|CANNOT LINK EXECUTABLE|fatal", RegexOption.IGNORE_CASE).containsMatchIn(it)) {
                        lastError = safeLog(it).trim().take(300)
                    }

                }
            }
            val code = process.waitFor()
            recordLog("Node encerrou com código $code.")
            if (!stopping) message = lastError ?: "Motor encerrado (código $code)."
        } catch (error: Exception) {
            if (!stopping) {
                message = safeLog(error.message ?: error.javaClass.simpleName).take(300)
                recordLog("Falha no motor: $message")
            }
        } finally {
            engineProcess?.let { process ->
                if (process.isAlive) {
                    process.destroy()
                    if (!process.waitFor(4, TimeUnit.SECONDS)) {
                        process.destroyForcibly()
                        process.waitFor()
                    }
                }
            }
            sessionTemp?.let { temp ->
                synchronized(tempLock) {
                    temp.deleteRecursively()
                    activeTemp.remove(temp)
                }
            }
            if (!stopping) Handler(Looper.getMainLooper()).post { if (!stopping) stopSelf() }
        }
    }

    @Suppress("DEPRECATION")
    private fun acquireWifiLock() {
        try {
            val manager = applicationContext.getSystemService(WifiManager::class.java) ?: return
            val mode = if (Build.VERSION.SDK_INT >= 34) {
                WifiManager.WIFI_MODE_FULL_LOW_LATENCY
            } else {
                WifiManager.WIFI_MODE_FULL_HIGH_PERF
            }
            wifiLock = manager.createWifiLock(mode, "MeuStreamMux:stream").apply {
                setReferenceCounted(false)
                acquire()
            }
        } catch (error: RuntimeException) {
            recordLog("Wi-Fi lock indisponível: ${error.javaClass.simpleName}")
        }
    }

    private fun localIpv4(): String? {
        val manager = getSystemService(ConnectivityManager::class.java)
        return manager.allNetworks.asSequence().mapNotNull { network ->
            val capabilities = manager.getNetworkCapabilities(network) ?: return@mapNotNull null
            if (!capabilities.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) &&
                !capabilities.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET)) return@mapNotNull null
            manager.getLinkProperties(network)?.linkAddresses?.map { it.address }
                ?.filterIsInstance<Inet4Address>()?.firstOrNull { !it.isLoopbackAddress && !it.isLinkLocalAddress }
                ?.hostAddress
        }.firstOrNull()
    }

    private fun foregroundNotification(): Notification {
        val manager = getSystemService(NotificationManager::class.java)
        manager.createNotificationChannel(NotificationChannel("mux", "Servidor MeuStreamMux", NotificationManager.IMPORTANCE_LOW))
        val immutable = PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT
        val open = PendingIntent.getActivity(this, 0, Intent(this, MainActivity::class.java), immutable)
        val stop = PendingIntent.getService(this, 1, Intent(this, MuxBackgroundService::class.java).setAction(STOP), immutable)
        return Notification.Builder(this, "mux")
            .setSmallIcon(android.R.drawable.stat_sys_upload).setContentTitle("MeuStreamMux Ativo")
            .setContentText(if (activePort > 0) "Servidor rodando na porta $activePort" else "Iniciando servidor…").setOngoing(true).setOnlyAlertOnce(true).setContentIntent(open)
            .addAction(Notification.Action.Builder(android.R.drawable.ic_menu_close_clear_cancel, "Parar Servidor", stop).build())
            .build()
    }

    override fun onDestroy() {
        stopping = true
        main.removeCallbacks(startupTimeout)
        synchronized(lock) { child?.destroy(); child = null }
        wifiLock?.let { if (it.isHeld) it.release() }
        wifiLock = null
        wakeLock?.let { if (it.isHeld) it.release() }
        wakeLock = null
        activePort = 0
        enabled = false
        if (message == "Servidor em execução" || message == "Iniciando servidor…") message = "Servidor desligado"
        stopForeground(STOP_FOREGROUND_REMOVE)
        super.onDestroy()
    }
}
