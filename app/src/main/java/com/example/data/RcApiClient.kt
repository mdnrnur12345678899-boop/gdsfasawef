package com.example.data

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject
import java.io.BufferedReader
import java.io.InputStreamReader
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone

enum class NumberApiProvider(
    val id: String,
    val displayName: String,
    val shortLabel: String
) {
    RC_API("rc_api", "RC API", "RC");

    companion object {
        fun fromId(raw: String?): NumberApiProvider = RC_API
    }
}

data class TerminalRangeItem(
    val rangeRaw: String,
    val rid: String,
    val rate: Double = 0.0,
    val hits: Int = 0,
    val highTraffic: Boolean = false,
    val lastAt: Long = 0L,
    val tag: String = "",
    val countryCode: String = "",
    val batchTag: String = "",
    val serviceName: String = "",
    val currencyLabel: String = "",
    val provider: NumberApiProvider? = NumberApiProvider.RC_API,
    val messagePreview: String = "",
    val appName: String = "",
    val otpType: String = "",
    val language: String = ""
)

data class ResolvedRangeRoute(
    val provider: NumberApiProvider,
    val targetRid: String,
    val displayRange: String,
    val wasPrefixed: Boolean
)

data class ProviderApiConfig(
    val provider: NumberApiProvider,
    val baseUrl: String,
    val apiKey: String
)

data class RangeFetchResult(
    val items: List<TerminalRangeItem> = emptyList(),
    val error: String = "",
    val summaryText: String = ""
)

data class BalanceResult(
    val balance: Double = 0.0,
    val currency: String = "TK",
    val totalOtps: Int = 0,
    val success: Boolean = false,
    val infoText: String = "",
    val agentName: String = "",
    val newsChannel: String = ""
)

data class BotProfileResult(
    val success: Boolean,
    val userId: Long = 0L,
    val balance: Double = 0.0,
    val totalOtps: Int = 0,
    val currency: String = "TK",
    val agentName: String = "",
    val newsChannel: String = "",
    val httpCode: Int = 0,
    val error: String = ""
)

sealed class NumberAllocResult {
    data class Success(
        val number: String,
        val requestId: Long = 0L,
        val rentalId: String = "",
        val country: String = "",
        val operator: String = ""
    ) : NumberAllocResult()
    data class OutOfStock(val message: String) : NumberAllocResult()
    data class Error(val message: String) : NumberAllocResult()
}

sealed class OtpPollStep {
    data class Received(
        val otp: String,
        val message: String,
        val timeMs: Long,
        val otpId: String = ""
    ) : OtpPollStep()
    data object Waiting : OtpPollStep()
    data class Expired(val message: String) : OtpPollStep()
    data class FatalError(val message: String) : OtpPollStep()
    data object RetryDelay : OtpPollStep()
}

data class NoticeItem(
    val id: Long,
    val timeSec: Long,
    val type: String,
    val text: String,
    val mediaUrl: String = "",
    val mediaType: String = "none"
)

data class NoticesFetchResult(
    val notices: List<NoticeItem> = emptyList(),
    val latestId: Long = 0L,
    val httpCode: Int = 0,
    val error: String = ""
)

object SmsClassificationHelper {
    fun detectFbApp(message: String): String {
        val trimmed = message.trim()
        if (trimmed.isEmpty()) return "Facebook"
        if (trimmed.contains("H29Q+Fsn4Sr", ignoreCase = true) ||
            trimmed.contains("facebook lite", ignoreCase = true) ||
            trimmed.contains("fb lite", ignoreCase = true)
        ) return "Lite"
        if (trimmed.contains("Laz+nxCarLW", ignoreCase = true)) return "FB Official"
        if (trimmed.contains("jMNXnpjFPrL", ignoreCase = true) ||
            trimmed.contains("messenger", ignoreCase = true)
        ) return "Messenger"
        if (trimmed.contains("m.facebook.com", ignoreCase = true)) return "Via Browser"
        if (trimmed.contains("password reset code", ignoreCase = true) ||
            trimmed.contains("reset code", ignoreCase = true)
        ) return "Browser"
        if (trimmed.contains("Your code is", ignoreCase = true) ||
            trimmed.contains("confirmation code", ignoreCase = true)
        ) return "Chrome"
        return "Facebook"
    }

    fun isFacebookOnly(service: String, message: String = ""): Boolean {
        val sid = service.trim().lowercase()
        val msg = message.lowercase()
        // Reject explicit non-Facebook platforms immediately
        val blocked = listOf(
            "whatsapp", "whats app", "twitter", "x.com", "telegram", "instagram",
            "insta", "tiktok", "tik tok", "google", "gmail", "youtube", "imo",
            "apple", "microsoft", "yahoo", "viber", "snapchat", "discord", "binance",
            "uber", "amazon", "netflix", "paypal", "wechat", "line", "signal",
            "badoo", "tinder", "linkedin", "reddit", "pinterest", "shopify", "steam",
            "openai", "chatgpt", "naver", "kakao", "zalo", "vkontakte", "vk", "ok.ru"
        )
        if (sid.isNotEmpty() && blocked.any { sid.contains(it) }) return false
        if (msg.isNotEmpty() && blocked.any { msg.contains(it) } &&
            !msg.contains("facebook") && !msg.contains("fb-")
        ) return false
        if (sid.contains("facebook") || sid == "fb" || sid.startsWith("fb ") ||
            sid.startsWith("fb-") || sid.startsWith("fb_") ||
            sid.contains("fb lite") || sid.contains("fblite") ||
            sid.contains("messenger") || sid.contains("meta")
        ) return true
        // When SID is empty/generic/short-code, verify via Facebook SMS signature
        if (sid.isEmpty() || sid == "otp" || sid == "sms" || sid == "info" ||
            sid == "verify" || sid == "auth" || sid == "service" ||
            sid == "32665" || sid == "32664"
        ) {
            return msg.contains("facebook") ||
                msg.contains("fb-") ||
                msg.contains("fb ") ||
                msg.contains("h29q+fsn4sr") ||
                msg.contains("laz+nxcarlw") ||
                msg.contains("jmnxnpjfprl") ||
                msg.contains("m.facebook.com") ||
                msg.contains("confirmation code") ||
                msg.contains("password reset code") ||
                msg.contains("meta")
        }
        return false
    }

    fun detectOtpType(message: String, explicitOtp: String = ""): String {
        val otpCode = explicitOtp.ifEmpty {
            val match = Regex("""\b(\d{5,8})\b""").find(message)
                ?: Regex("""\b(\d{4,8})\b""").find(message)
            match?.value.orEmpty()
        }
        val len = otpCode.length
        return when {
            len == 6 || len == 8 -> "Forget"
            len == 5 -> "5 Digit"
            message.contains("password reset", ignoreCase = true) ||
                message.contains("reset code", ignoreCase = true) -> "Forget"
            len in 1..4 -> "$len Digit"
            len == 7 -> "7 Digit"
            else -> "Forget"
        }
    }

    fun detectSmsLanguage(message: String): String {
        val lower = message.lowercase()
        return when {
            Regex("""[\u0600-\u06FF]""").containsMatchIn(message) -> "Arabic"
            Regex("""[\u0980-\u09FF]""").containsMatchIn(message) -> "Bengali"
            Regex("""[\u0900-\u097F]""").containsMatchIn(message) -> "Hindi"
            Regex("""[\u0400-\u04FF]""").containsMatchIn(message) -> "Russian"
            lower.contains("votre code") || lower.contains("mot de passe") ||
                lower.contains("réinitialisation") || lower.contains("est votre code") -> "French"
            lower.contains("tu código") || lower.contains("contraseña") ||
                lower.contains("recuperación") || lower.contains("código") -> "Spanish"
            lower.contains("kode anda") || lower.contains("kata sandi") ||
                lower.contains("adalah kode") -> "Indonesian"
            lower.contains("seu código") || lower.contains("redefinição") ||
                lower.contains("senha") -> "Portuguese"
            lower.contains("code") || lower.contains("password") ||
                lower.contains("your") || lower.contains("facebook") -> "English"
            else -> "English"
        }
    }
}

/**
 * Single-provider client for https://sidbuyermukter-rc.kpc.zero-bot.org/api/v1
 * Implements the exact endpoints from the reference server:
 *   - POST /getnum        { "rid": "<range>" }          (auth: mauthapi / X-API-Key)
 *   - GET  /otp?number=<digits>&wait=<seconds>          (long-poll OTP for a number)
 *   - GET  /success-otp                                 (recent received OTPs)
 */
object RcApiClient {
    private const val USER_AGENT =
        "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36"

    private const val API_PATH = "/api/v1"

    fun normalizeBaseUrl(rawBase: String): String {
        var clean = rawBase.trim().trimEnd('/')
        if (clean.isEmpty()) return Z.RC_BASE_URL
        if (!clean.startsWith("http://", ignoreCase = true) &&
            !clean.startsWith("https://", ignoreCase = true)
        ) {
            clean = "https://$clean"
        }
        return if (clean.endsWith(API_PATH, ignoreCase = true)) {
            clean
        } else {
            "$clean$API_PATH"
        }
    }

    /** Matches _clean_rid() in the Python reference. */
    fun cleanRid(raw: String): String {
        val s = raw.replace(Regex("\\s+"), "").replace("+", "")
        if (s.isEmpty()) return ""
        val isRc = s.matches(Regex("(?i)^rc-.*"))
        if (isRc) {
            val rest = s.replaceFirst(Regex("(?i)^rc-"), "").replace("+", "")
            return "RC-" + rest.replace(Regex("(?i)x+$"), "")
        }
        val isNamed = s.matches(Regex("(?i)^[a-z]+-.*"))
        return if (isNamed) {
            s.replace(Regex("(?i)xxx$"), "")
        } else {
            s.replace(Regex("(?i)x+$"), "")
        }
    }

    fun resolveRangeRoute(
        rawRange: String,
        @Suppress("UNUSED_PARAMETER") fallbackProvider: NumberApiProvider = NumberApiProvider.RC_API
    ): ResolvedRangeRoute {
        val cleaned = cleanRid(rawRange)
        return ResolvedRangeRoute(
            provider = NumberApiProvider.RC_API,
            targetRid = cleaned,
            displayRange = rawRange.trim().ifEmpty { cleaned },
            wasPrefixed = false
        )
    }

    fun applyProviderPrefix(
        rawRange: String,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API
    ): String = rawRange.trim()

    internal fun normalizeTimeMs(raw: Long): Long {
        if (raw <= 0L) return 0L
        return if (raw < 100_000_000_000L) raw * 1000L else raw
    }

    private fun parseIsoTimeMs(raw: String): Long {
        val trimmed = raw.trim()
        if (trimmed.isEmpty()) return 0L
        trimmed.toLongOrNull()?.let { return normalizeTimeMs(it) }
        val patterns = listOf(
            "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
            "yyyy-MM-dd'T'HH:mm:ssXXX",
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'",
            "yyyy-MM-dd'T'HH:mm:ss'Z'",
            "yyyy-MM-dd HH:mm:ss"
        )
        for (pattern in patterns) {
            try {
                val sdf = SimpleDateFormat(pattern, Locale.US)
                sdf.timeZone = TimeZone.getTimeZone("UTC")
                val d = sdf.parse(trimmed)
                if (d != null) return d.time
            } catch (_: Exception) {}
        }
        return 0L
    }

    private fun extractOtpCode(text: String): String {
        val clean = text.replace(Regex("[\\u200B-\\u200D\\uFEFF]"), "")
        val multi = Regex("""(\d{3}[-\s]+\d{3})|(\d{2}[-\s]+\d{2}[-\s]+\d{2})""").find(clean)
        if (multi != null) return multi.value.replace(" ", "")
        val gMatch = Regex("""G-(\d{6})""", RegexOption.IGNORE_CASE).find(clean)
        if (gMatch != null) return gMatch.groupValues[1]
        val kw = Regex(
            """(?:code|is|otp|pin|verification|auth|কোড|رمز|your code)\s*(?:is|:|-|=)?\s*(\d{4,10})""",
            RegexOption.IGNORE_CASE
        ).find(clean)
        if (kw != null) return kw.groupValues[1]
        val digits = Regex("""(?<!\d)\d{4,8}(?!\d)""").find(clean)
        return digits?.value.orEmpty()
    }

    private fun sameNumber(a: String, b: String): Boolean {
        val da = a.replace(Regex("[^0-9]"), "")
        val db = b.replace(Regex("[^0-9]"), "")
        if (da.isEmpty() || db.isEmpty()) return false
        return da == db || (da.length >= 8 && db.length >= 8 &&
            (da.endsWith(db.takeLast(8)) || db.endsWith(da.takeLast(8))))
    }

    private fun openApiConnection(url: String): HttpURLConnection {
        val conn = URL(url).openConnection() as HttpURLConnection
        conn.instanceFollowRedirects = true
        return conn
    }

    private fun applyAuthHeaders(conn: HttpURLConnection, apiKey: String) {
        conn.setRequestProperty("mauthapi", apiKey)
        conn.setRequestProperty("X-API-Key", apiKey)
        conn.setRequestProperty("Accept", "application/json")
        conn.setRequestProperty("User-Agent", USER_AGENT)
    }

    private fun readResponse(conn: HttpURLConnection): String {
        val stream = try {
            if (conn.responseCode in 200..299) conn.inputStream else conn.errorStream
        } catch (_: Exception) {
            conn.errorStream
        } ?: return ""
        return try {
            BufferedReader(InputStreamReader(stream, Charsets.UTF_8)).use { it.readText() }
        } catch (_: Exception) {
            ""
        }
    }

    fun apiFailText(httpCode: Int, body: String): String {
        val msg = try {
            val json = JSONObject(body)
            json.optString("message").ifBlank {
                json.optString("error").ifBlank {
                    json.optJSONObject("meta")?.optString("status").orEmpty()
                }
            }
        } catch (_: Exception) {
            ""
        }
        return when {
            msg.isNotBlank() -> msg
            httpCode == 401 -> "Invalid or missing API key (401)"
            httpCode == 403 -> "API access disabled or account banned (403)"
            httpCode == 404 -> "Endpoint or number not found (404)"
            httpCode == 429 -> "Rate limited, retrying... (429)"
            httpCode > 0 -> "API error (HTTP $httpCode)"
            else -> "Network error"
        }
    }

    suspend fun fetchBotProfile(
        baseUrl: String,
        apiKey: String
    ): BotProfileResult = withContext(Dispatchers.IO) {
        val cleanBase = normalizeBaseUrl(baseUrl)
        val cleanKey = apiKey.trim()
        if (cleanKey.isEmpty()) {
            return@withContext BotProfileResult(success = false, error = "API Key is required")
        }
        suspend fun queryEndpoint(endpoint: String): BotProfileResult {
            var conn: HttpURLConnection? = null
            return try {
                conn = openApiConnection("$cleanBase/$endpoint")
                conn.requestMethod = "GET"
                applyAuthHeaders(conn, cleanKey)
                conn.connectTimeout = 6000
                conn.readTimeout = 8000
                val code = conn.responseCode
                val body = readResponse(conn)
                if (code !in 200..299) {
                    return BotProfileResult(
                        success = false,
                        httpCode = code,
                        error = apiFailText(code, body)
                    )
                }
                val json = JSONObject(body)
                val metaCode = json.optJSONObject("meta")?.optInt("code", code) ?: code
                if (metaCode != 200) {
                    return BotProfileResult(
                        success = false,
                        httpCode = metaCode,
                        error = apiFailText(metaCode, body)
                    )
                }
                val data = json.optJSONObject("data") ?: JSONObject()
                BotProfileResult(
                    success = true,
                    userId = data.optLong("user_id", 0L),
                    balance = data.optDouble("balance", 0.0),
                    totalOtps = data.optInt("total_otps", 0),
                    currency = data.optString("currency", "TK").ifBlank { "TK" },
                    agentName = data.optString("agent_name", "").trim(),
                    newsChannel = normalizeChannelUrl(data.optString("news_channel", "")),
                    httpCode = 200
                )
            } catch (e: Exception) {
                BotProfileResult(success = false, httpCode = 0, error = e.message ?: "Connection failed")
            } finally {
                try { conn?.disconnect() } catch (_: Exception) {}
            }
        }

        val profileRes = queryEndpoint("profile")
        if (profileRes.success || profileRes.httpCode == 401 || profileRes.httpCode == 403) {
            return@withContext profileRes
        }
        // Backward-compatibility fallback for older servers without /profile
        if (profileRes.httpCode == 404) {
            return@withContext queryEndpoint("balance")
        }
        profileRes
    }

    private fun normalizeChannelUrl(raw: String): String {
        val s = raw.trim()
        if (s.isEmpty()) return ""
        val normalized = when {
            s.startsWith("@") -> {
                val handle = s.removePrefix("@").substringBefore("/").substringBefore("?").trim()
                if (handle.isNotEmpty()) "${Z.TG_BASE_URL}$handle" else ""
            }
            s.startsWith("https://", ignoreCase = true) -> s
            s.startsWith("http://", ignoreCase = true) -> "https://" + s.substring(7)
            s.startsWith("${Z.TG_SHORT_DOMAIN}/", ignoreCase = true) -> "https://$s"
            else -> ""
        }
        return if (normalized.startsWith("https://", ignoreCase = true)) normalized else ""
    }

    suspend fun fetchBalance(
        baseUrl: String,
        apiKey: String,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API
    ): BalanceResult = withContext(Dispatchers.IO) {
        val prof = fetchBotProfile(baseUrl, apiKey)
        if (prof.success) {
            return@withContext BalanceResult(
                balance = prof.balance,
                currency = prof.currency,
                totalOtps = prof.totalOtps,
                success = true,
                infoText = "${"%.2f".format(Locale.US, prof.balance)} ${prof.currency} • ${prof.totalOtps} OTPs",
                agentName = prof.agentName,
                newsChannel = prof.newsChannel
            )
        }
        BalanceResult(success = false, infoText = prof.error.ifBlank { "Connection failed" })
    }

    suspend fun fetchRanges(
        baseUrl: String,
        apiKey: String,
        @Suppress("UNUSED_PARAMETER") tabIndex: Int = 0,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API
    ): RangeFetchResult = fetchHotRanges(baseUrl, apiKey)

    suspend fun fetchFacebookRangesForProvider(
        baseUrl: String,
        apiKey: String,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API
    ): RangeFetchResult = fetchHotRanges(baseUrl, apiKey)

    suspend fun fetchConsoleForProvider(
        baseUrl: String,
        apiKey: String,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API
    ): RangeFetchResult = fetchConsoleFeed(baseUrl, apiKey)

    private fun candidateBaseUrls(primaryBase: String): List<String> =
        listOf(primaryBase, Z.RC_BASE_URL, Z.RC_ALT_BASE_URL)
            .mapNotNull { it.takeIf(String::isNotBlank)?.let(::normalizeBaseUrl) }
            .distinct()

    /** Console and Live Ranges always query the main base first, with failover to the bot base. */
    private fun consoleCandidateBaseUrls(primaryBase: String): List<String> =
        listOf(Z.RC_BASE_URL, primaryBase, Z.RC_ALT_BASE_URL)
            .mapNotNull { it.takeIf(String::isNotBlank)?.let(::normalizeBaseUrl) }
            .distinct()

    suspend fun fetchAllPanelsFacebookRanges(
        configs: List<ProviderApiConfig>
    ): RangeFetchResult {
        val cfg = configs.firstOrNull { it.apiKey.isNotBlank() }
            ?: return RangeFetchResult(error = "Please add your API key in Menu → API Key")
        var emptyOkResult: RangeFetchResult? = null
        var lastResult = RangeFetchResult(error = "Unable to load ranges")
        for (base in consoleCandidateBaseUrls(cfg.baseUrl)) {
            val res = fetchHotRanges(base, cfg.apiKey)
            if (res.items.isNotEmpty()) {
                return res
            }
            if (res.error.isEmpty() && emptyOkResult == null) {
                emptyOkResult = res
            }
            lastResult = res
        }
        return emptyOkResult ?: lastResult
    }

    suspend fun fetchAllPanelsConsole(
        configs: List<ProviderApiConfig>
    ): RangeFetchResult {
        val cfg = configs.firstOrNull { it.apiKey.isNotBlank() }
            ?: return RangeFetchResult(error = "Please add your API key in Menu → API Key")
        var emptyOkResult: RangeFetchResult? = null
        var lastResult = RangeFetchResult(error = "Unable to load console")
        for (base in consoleCandidateBaseUrls(cfg.baseUrl)) {
            val res = fetchConsoleFeed(base, cfg.apiKey, allowSuccessOtpFallback = false)
            if (res.items.isNotEmpty()) {
                return res
            }
            if (res.error.isEmpty() && emptyOkResult == null) {
                emptyOkResult = res
            }
            lastResult = res
        }
        if (emptyOkResult != null) return emptyOkResult
        // Final fallback: read the user's own bot OTP history when console endpoint is unreachable.
        val botFallback = fetchSuccessOtpConsole(cfg.baseUrl, cfg.apiKey)
        return if (botFallback.items.isNotEmpty() || botFallback.error.isEmpty()) botFallback else lastResult
    }

    suspend fun fetchHotRanges(
        baseUrl: String,
        apiKey: String
    ): RangeFetchResult = withContext(Dispatchers.IO) {
        val cleanBase = normalizeBaseUrl(baseUrl)
        val cleanKey = apiKey.trim()
        if (cleanKey.isEmpty()) {
            return@withContext RangeFetchResult(error = "API Key not set")
        }
        var conn: HttpURLConnection? = null
        try {
            conn = openApiConnection("$cleanBase/hot-ranges?service=facebook&limit=20")
            conn.requestMethod = "GET"
            applyAuthHeaders(conn, cleanKey)
            conn.connectTimeout = 6000
            conn.readTimeout = 8000
            val code = conn.responseCode
            val body = readResponse(conn)
            if (code !in 200..299) {
                return@withContext fetchRangesList(baseUrl, apiKey)
            }
            val json = JSONObject(body)
            val metaCode = json.optJSONObject("meta")?.optInt("code", code) ?: code
            if (metaCode != 200) {
                return@withContext fetchRangesList(baseUrl, apiKey)
            }
            val dataObj = json.optJSONObject("data")
            val rangesArr = dataObj?.optJSONArray("ranges") ?: JSONArray()
            val items = mutableListOf<TerminalRangeItem>()
            for (i in 0 until rangesArr.length()) {
                val obj = rangesArr.optJSONObject(i) ?: continue
                val rowSvc = obj.optString("service").ifBlank { obj.optString("sid") }.trim()
                val rowMsg = obj.optString("message", "")
                if (rowSvc.isNotEmpty() && !SmsClassificationHelper.isFacebookOnly(rowSvc, rowMsg)) {
                    continue
                }
                val rangeStr = obj.optString("range")
                val providerName = obj.optString("provider")
                val rate = obj.optDouble("rate", 0.0)
                val hits = obj.optInt("hits", 0)
                val highTraffic = obj.optBoolean("high_traffic", false)
                val rawTime = obj.optLong("last_at", 0L)
                val tsMs = normalizeTimeMs(rawTime)
                val cleanRidStr = cleanRid(rangeStr)
                val iso = CountryDialCodeHelper.detectFromPhoneNumber(cleanRidStr)?.isoCode.orEmpty()
                items.add(
                    TerminalRangeItem(
                        rangeRaw = rangeStr,
                        rid = cleanRidStr.ifEmpty { rangeStr },
                        rate = rate,
                        hits = hits,
                        highTraffic = highTraffic,
                        lastAt = tsMs,
                        tag = providerName.uppercase(),
                        countryCode = iso,
                        serviceName = "Facebook",
                        provider = NumberApiProvider.RC_API,
                        appName = "Facebook",
                        otpType = "Hot Range"
                    )
                )
            }
            RangeFetchResult(
                items = items,
                summaryText = "Loaded ${items.size} Hot Facebook Ranges"
            )
        } catch (_: Exception) {
            fetchRangesList(baseUrl, apiKey)
        } finally {
            try { conn?.disconnect() } catch (_: Exception) {}
        }
    }

    suspend fun fetchRangesList(
        baseUrl: String,
        apiKey: String
    ): RangeFetchResult = withContext(Dispatchers.IO) {
        val cleanBase = normalizeBaseUrl(baseUrl)
        val cleanKey = apiKey.trim()
        if (cleanKey.isEmpty()) {
            return@withContext RangeFetchResult(error = "API Key not set")
        }
        var conn: HttpURLConnection? = null
        try {
            conn = openApiConnection("$cleanBase/ranges?service=facebook")
            conn.requestMethod = "GET"
            applyAuthHeaders(conn, cleanKey)
            conn.connectTimeout = 6000
            conn.readTimeout = 8000
            val code = conn.responseCode
            val body = readResponse(conn)
            if (code !in 200..299) {
                return@withContext fetchSuccessOtpConsole(baseUrl, apiKey)
            }
            val json = JSONObject(body)
            val metaCode = json.optJSONObject("meta")?.optInt("code", code) ?: code
            if (metaCode != 200) {
                return@withContext fetchSuccessOtpConsole(baseUrl, apiKey)
            }
            val dataObj = json.optJSONObject("data")
            val rangesArr = dataObj?.optJSONArray("ranges") ?: JSONArray()
            val items = mutableListOf<TerminalRangeItem>()
            for (i in 0 until rangesArr.length()) {
                val obj = rangesArr.optJSONObject(i) ?: continue
                val rowSvc = obj.optString("service").ifBlank { obj.optString("sid") }.trim()
                val rowMsg = obj.optString("message", "")
                if (rowSvc.isNotEmpty() && !SmsClassificationHelper.isFacebookOnly(rowSvc, rowMsg)) {
                    continue
                }
                val rangeStr = obj.optString("range")
                val providerName = obj.optString("provider")
                val rate = obj.optDouble("rate", 0.0)
                val hits = obj.optInt("hits", 0)
                val highTraffic = obj.optBoolean("high_traffic", false)
                val cleanRidStr = cleanRid(rangeStr)
                val iso = CountryDialCodeHelper.detectFromPhoneNumber(cleanRidStr)?.isoCode.orEmpty()
                items.add(
                    TerminalRangeItem(
                        rangeRaw = rangeStr,
                        rid = cleanRidStr.ifEmpty { rangeStr },
                        rate = rate,
                        hits = hits,
                        highTraffic = highTraffic,
                        lastAt = 0L,
                        tag = providerName.uppercase(),
                        countryCode = iso,
                        serviceName = "Facebook",
                        provider = NumberApiProvider.RC_API,
                        appName = "Facebook",
                        otpType = "Range"
                    )
                )
            }
            RangeFetchResult(
                items = items,
                summaryText = "Loaded ${items.size} Facebook Ranges"
            )
        } catch (_: Exception) {
            fetchSuccessOtpConsole(baseUrl, apiKey)
        } finally {
            try { conn?.disconnect() } catch (_: Exception) {}
        }
    }

    suspend fun fetchConsoleFeed(
        baseUrl: String,
        apiKey: String,
        allowSuccessOtpFallback: Boolean = true
    ): RangeFetchResult = withContext(Dispatchers.IO) {
        val cleanBase = normalizeBaseUrl(baseUrl)
        val cleanKey = apiKey.trim()
        if (cleanKey.isEmpty()) {
            return@withContext RangeFetchResult(error = "API Key not set")
        }
        var conn: HttpURLConnection? = null
        try {
            conn = openApiConnection("$cleanBase/console")
            conn.requestMethod = "GET"
            applyAuthHeaders(conn, cleanKey)
            conn.connectTimeout = 6000
            conn.readTimeout = 8000
            val code = conn.responseCode
            val body = readResponse(conn)
            if (code !in 200..299) {
                return@withContext if (allowSuccessOtpFallback) {
                    fetchSuccessOtpConsole(baseUrl, apiKey)
                } else {
                    RangeFetchResult(error = apiFailText(code, body))
                }
            }
            val json = JSONObject(body)
            val metaCode = json.optJSONObject("meta")?.optInt("code", code) ?: code
            if (metaCode != 200) {
                return@withContext if (allowSuccessOtpFallback) {
                    fetchSuccessOtpConsole(baseUrl, apiKey)
                } else {
                    RangeFetchResult(error = apiFailText(metaCode, body))
                }
            }
            val dataObj = json.optJSONObject("data")
            val hitsArr = dataObj?.optJSONArray("hits") ?: JSONArray()
            val items = mutableListOf<TerminalRangeItem>()
            for (i in 0 until hitsArr.length()) {
                val obj = hitsArr.optJSONObject(i) ?: continue
                val sid = obj.optString("sid", "").trim()
                val msg = obj.optString("message")
                if (!SmsClassificationHelper.isFacebookOnly(sid, msg)) {
                    continue
                }
                val rangeStr = obj.optString("range")
                val rawTime = obj.optLong("time", 0L)
                val tsMs = normalizeTimeMs(rawTime)
                val cleanRidStr = cleanRid(rangeStr)
                val otp = extractOtpCode(msg)
                val iso = CountryDialCodeHelper.detectFromPhoneNumber(cleanRidStr)?.isoCode.orEmpty()
                val detectedApp = SmsClassificationHelper.detectFbApp(msg)
                items.add(
                    TerminalRangeItem(
                        rangeRaw = rangeStr,
                        rid = cleanRidStr.ifEmpty { rangeStr },
                        hits = obj.optInt("hits", 1).coerceAtLeast(1),
                        highTraffic = obj.optBoolean("high_traffic", false),
                        lastAt = tsMs,
                        tag = otp,
                        countryCode = iso,
                        serviceName = "Facebook",
                        provider = NumberApiProvider.RC_API,
                        messagePreview = msg,
                        appName = detectedApp,
                        otpType = SmsClassificationHelper.detectOtpType(msg, otp),
                        language = SmsClassificationHelper.detectSmsLanguage(msg)
                    )
                )
            }
            RangeFetchResult(
                items = items,
                summaryText = "Live FB Console • ${items.size} hits"
            )
        } catch (e: Exception) {
            if (allowSuccessOtpFallback) {
                fetchSuccessOtpConsole(baseUrl, apiKey)
            } else {
                RangeFetchResult(error = e.message?.ifBlank { "Unable to load console" } ?: "Unable to load console")
            }
        } finally {
            try { conn?.disconnect() } catch (_: Exception) {}
        }
    }

    /** Calls GET /success-otp and maps received OTPs into TerminalRangeItem entries for the Console/Range UI. */
    suspend fun fetchSuccessOtpConsole(
        baseUrl: String,
        apiKey: String
    ): RangeFetchResult = withContext(Dispatchers.IO) {
        val cleanBase = normalizeBaseUrl(baseUrl)
        val cleanKey = apiKey.trim()
        if (cleanKey.isEmpty()) {
            return@withContext RangeFetchResult(error = "API Key not set")
        }
        var conn: HttpURLConnection? = null
        try {
            conn = openApiConnection("$cleanBase/success-otp")
            conn.requestMethod = "GET"
            applyAuthHeaders(conn, cleanKey)
            conn.connectTimeout = 6000
            conn.readTimeout = 8000
            val code = conn.responseCode
            val body = readResponse(conn)
            if (code !in 200..299) {
                return@withContext RangeFetchResult(error = apiFailText(code, body))
            }
            val json = JSONObject(body)
            val metaCode = json.optJSONObject("meta")?.optInt("code", code) ?: code
            if (metaCode != 200) {
                return@withContext RangeFetchResult(error = apiFailText(metaCode, body))
            }
            val otps = json.optJSONObject("data")?.optJSONArray("otps") ?: JSONArray()
            val items = mutableListOf<TerminalRangeItem>()
            for (i in 0 until otps.length()) {
                val obj = otps.optJSONObject(i) ?: continue
                val num = obj.optString("number").replace(Regex("[^0-9]"), "")
                val msg = obj.optString("message")
                val otp = obj.optString("otp").ifBlank { extractOtpCode(msg) }
                val service = obj.optString("service").trim()
                if (!SmsClassificationHelper.isFacebookOnly(service, msg)) {
                    continue
                }
                val rawTime = obj.optLong("time", 0L)
                val tsMs = if (rawTime > 0L) normalizeTimeMs(rawTime) else parseIsoTimeMs(obj.optString("time"))
                val rangePrefix = if (num.length >= 6) num.take(6) else num
                val iso = CountryDialCodeHelper.detectFromPhoneNumber(num)?.isoCode.orEmpty()
                val detectedApp = SmsClassificationHelper.detectFbApp(msg)
                items.add(
                    TerminalRangeItem(
                        rangeRaw = if (num.isNotEmpty()) "+$num" else rangePrefix,
                        rid = rangePrefix,
                        hits = 1,
                        highTraffic = false,
                        lastAt = tsMs,
                        tag = otp,
                        countryCode = iso,
                        serviceName = "Facebook",
                        provider = NumberApiProvider.RC_API,
                        messagePreview = msg,
                        appName = detectedApp,
                        otpType = SmsClassificationHelper.detectOtpType(msg, otp),
                        language = SmsClassificationHelper.detectSmsLanguage(msg)
                    )
                )
            }
            RangeFetchResult(
                items = items,
                summaryText = "Loaded ${items.size} recent OTPs"
            )
        } catch (e: Exception) {
            RangeFetchResult(error = e.message ?: "Failed to load OTP console")
        } finally {
            try { conn?.disconnect() } catch (_: Exception) {}
        }
    }

    /** Calls POST /getnum with {"rid": cleanedRid} per the Python reference. */
    suspend fun allocateNumber(
        baseUrl: String,
        apiKey: String,
        targetRid: String,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API,
        @Suppress("UNUSED_PARAMETER") countryCode: String = "",
        @Suppress("UNUSED_PARAMETER") batchTag: String = "",
        @Suppress("UNUSED_PARAMETER") service: String = "ANY (All Services)"
    ): NumberAllocResult = withContext(Dispatchers.IO) {
        val cleanBase = normalizeBaseUrl(baseUrl)
        val cleanKey = apiKey.trim()
        val rid = cleanRid(targetRid)
        if (cleanKey.isEmpty()) return@withContext NumberAllocResult.Error("API Key not set")
        if (rid.isEmpty()) return@withContext NumberAllocResult.Error("Range (rid) is required")

        var conn: HttpURLConnection? = null
        try {
            conn = openApiConnection("$cleanBase/getnum")
            conn.requestMethod = "POST"
            conn.doOutput = true
            applyAuthHeaders(conn, cleanKey)
            conn.setRequestProperty("Content-Type", "application/json")
            conn.connectTimeout = 8000
            conn.readTimeout = 12000

            val payload = JSONObject().put("rid", rid).toString()
            conn.outputStream.use { os ->
                os.write(payload.toByteArray(Charsets.UTF_8))
                os.flush()
            }

            val httpCode = conn.responseCode
            val body = readResponse(conn)
            parseAllocateResponse(httpCode, body)
        } catch (e: Exception) {
            NumberAllocResult.Error(e.message ?: "Network error")
        } finally {
            try { conn?.disconnect() } catch (_: Exception) {}
        }
    }

    private fun parseAllocateResponse(httpCode: Int, bodyText: String): NumberAllocResult {
        return try {
            val json = JSONObject(bodyText)
            val meta = json.optJSONObject("meta")
            val metaCode = meta?.optInt("code", httpCode) ?: httpCode
            val metaStatus = meta?.optString("status").orEmpty()
            val message = json.optString("message").orEmpty()
            val data = json.optJSONObject("data")

            if (metaCode == 200 && data != null) {
                val rawNum = data.optString("no_plus_number")
                    .ifBlank { data.optString("full_number") }
                    .ifBlank { data.optString("national_number") }
                    .replace(Regex("[^0-9]"), "")
                if (rawNum.isNotEmpty()) {
                    return NumberAllocResult.Success(
                        number = rawNum,
                        country = data.optString("country"),
                        operator = data.optString("operator")
                    )
                }
            }

            if (metaCode == 2946 || metaStatus.equals("not_found", ignoreCase = true) ||
                message.contains("out of stock", ignoreCase = true)
            ) {
                return NumberAllocResult.OutOfStock(message.ifBlank { "Out of stock" })
            }

            NumberAllocResult.Error(apiFailText(metaCode, bodyText))
        } catch (_: Exception) {
            NumberAllocResult.Error(apiFailText(httpCode, bodyText))
        }
    }

    /**
     * Polls OTP for a specific allocated number:
     *   1) Calls GET /otp?number=<digits>&wait=4 (instant wake long-poll from Python reference)
     *   2) If not found / waiting, checks GET /success-otp as a safety fallback
     */
    fun pollOtpOnce(
        baseUrl: String,
        apiKey: String,
        cleanTarget: String,
        excludedOtpIds: Set<String> = emptySet(),
        minAcceptedTimeMs: Long = 0L,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API,
        @Suppress("UNUSED_PARAMETER") requestId: Long = 0L,
        @Suppress("UNUSED_PARAMETER") rentalId: String = "",
        onConnCreated: (HttpURLConnection) -> Unit
    ): OtpPollStep {
        val cleanBase = normalizeBaseUrl(baseUrl)
        val cleanKey = apiKey.trim()
        val targetDigits = cleanTarget.replace(Regex("[^0-9]"), "")
        if (cleanKey.isEmpty()) return OtpPollStep.FatalError("API Key missing")
        if (targetDigits.isEmpty()) return OtpPollStep.FatalError("Invalid target number")

        val encodedNum = URLEncoder.encode(targetDigits, "UTF-8")
        val otpUrl = "$cleanBase/otp?number=$encodedNum&wait=8"
        var conn: HttpURLConnection? = null
        try {
            conn = openApiConnection(otpUrl)
            onConnCreated(conn)
            conn.requestMethod = "GET"
            applyAuthHeaders(conn, cleanKey)
            conn.connectTimeout = 4000
            conn.readTimeout = 11000

            val httpCode = conn.responseCode
            val body = readResponse(conn)
            if (httpCode == 401 || httpCode == 403) {
                return OtpPollStep.FatalError(apiFailText(httpCode, body))
            }
            if (httpCode == 200 && body.isNotBlank()) {
                val json = JSONObject(body)
                val meta = json.optJSONObject("meta")
                val metaCode = meta?.optInt("code", httpCode) ?: httpCode
                val metaStatus = meta?.optString("status").orEmpty()
                if (metaCode == 401 || metaCode == 403) {
                    return OtpPollStep.FatalError(apiFailText(metaCode, body))
                }
                val data = json.optJSONObject("data")
                if (metaCode == 200 && metaStatus.equals("ok", ignoreCase = true) && data != null) {
                    val msg = data.optString("message")
                    val otp = data.optString("otp").ifBlank { extractOtpCode(msg) }
                    val rawTime = data.optLong("time", 0L)
                    val tsMs = if (rawTime > 0L) normalizeTimeMs(rawTime) else parseIsoTimeMs(data.optString("time"))
                    val id = data.optString("otp_id").ifBlank { "${targetDigits}_${otp}_${tsMs}" }
                    if (otp.isNotEmpty() && !excludedOtpIds.contains(id)) {
                        return OtpPollStep.Received(
                            otp = otp,
                            message = msg,
                            timeMs = if (tsMs > 0L) tsMs else System.currentTimeMillis(),
                            otpId = id
                        )
                    }
                }
                if (metaStatus.equals("waiting", ignoreCase = true)) {
                    // Long-poll already waited on server; immediately loop without extra /success-otp RTT
                    return OtpPollStep.Waiting
                }
            }
        } catch (_: Exception) {
            return OtpPollStep.RetryDelay
        } finally {
            try { conn?.disconnect() } catch (_: Exception) {}
        }

        // Fallback: check /success-otp log only if /otp did not return 200 waiting/ok
        var logConn: HttpURLConnection? = null
        return try {
            logConn = openApiConnection("$cleanBase/success-otp")
            onConnCreated(logConn)
            logConn.requestMethod = "GET"
            applyAuthHeaders(logConn, cleanKey)
            logConn.connectTimeout = 5000
            logConn.readTimeout = 7000
            val code = logConn.responseCode
            val body = readResponse(logConn)
            if (code == 401 || code == 403) {
                return OtpPollStep.FatalError(apiFailText(code, body))
            }
            if (code !in 200..299 || body.isBlank()) return OtpPollStep.Waiting
            val json = JSONObject(body)
            val otps = json.optJSONObject("data")?.optJSONArray("otps") ?: return OtpPollStep.Waiting
            for (i in 0 until otps.length()) {
                val obj = otps.optJSONObject(i) ?: continue
                val num = obj.optString("number")
                if (!sameNumber(num, targetDigits)) continue
                val msg = obj.optString("message")
                val otp = obj.optString("otp").ifBlank { extractOtpCode(msg) }
                val rawTime = obj.optLong("time", 0L)
                val tsMs = if (rawTime > 0L) normalizeTimeMs(rawTime) else parseIsoTimeMs(obj.optString("time"))
                if (minAcceptedTimeMs > 0L && tsMs > 0L && tsMs < minAcceptedTimeMs) continue
                val id = obj.optString("otp_id").ifBlank { "${targetDigits}_${otp}_${tsMs}" }
                if (otp.isNotEmpty() && !excludedOtpIds.contains(id)) {
                    return OtpPollStep.Received(
                        otp = otp,
                        message = msg,
                        timeMs = if (tsMs > 0L) tsMs else System.currentTimeMillis(),
                        otpId = id
                    )
                }
            }
            OtpPollStep.Waiting
        } catch (_: Exception) {
            OtpPollStep.Waiting
        } finally {
            try { logConn?.disconnect() } catch (_: Exception) {}
        }
    }

    suspend fun fetchDongVanOtp(
        email: String,
        pass: String,
        rToken: String,
        cId: String,
        dongVanApiKey: String
    ): String? = withContext(Dispatchers.IO) {
        var finalRefreshToken = rToken
        var finalClientId = cId
        if ((finalRefreshToken.isEmpty() || finalClientId.isEmpty()) && dongVanApiKey.isNotEmpty()) {
            var conn: HttpURLConnection? = null
            try {
                conn = URL(Z.DONGVAN_OAUTH_URL).openConnection() as HttpURLConnection
                conn.requestMethod = "POST"
                conn.setRequestProperty("Content-Type", "application/json")
                conn.connectTimeout = 8000
                conn.doOutput = true
                val jsonBody = JSONObject()
                    .put("email", email)
                    .put("password", pass)
                    .put("apikey", dongVanApiKey)
                conn.outputStream.use { os ->
                    os.write(jsonBody.toString().toByteArray())
                    os.flush()
                }
                if (conn.responseCode == 200) {
                    val jsonRes = JSONObject(readResponse(conn))
                    if (jsonRes.optBoolean("status", false)) {
                        val tokenParts = jsonRes.optString("oauth2", "").split("|")
                        if (tokenParts.size >= 2) {
                            finalRefreshToken = tokenParts[0].trim()
                            finalClientId = tokenParts[1].trim()
                        }
                    }
                }
            } catch (_: Exception) {
            } finally {
                try { conn?.disconnect() } catch (_: Exception) {}
            }
        }

        if (finalRefreshToken.isNotEmpty()) {
            var codeConn: HttpURLConnection? = null
            try {
                codeConn = URL(Z.DONGVAN_CODE_URL).openConnection() as HttpURLConnection
                codeConn.requestMethod = "POST"
                codeConn.setRequestProperty("Content-Type", "application/json")
                codeConn.connectTimeout = 5000
                codeConn.readTimeout = 7000
                codeConn.doOutput = true
                val bodyJson = JSONObject()
                    .put("email", email)
                    .put("refresh_token", finalRefreshToken)
                    .put("client_id", finalClientId)
                    .put("type", "facebook")
                codeConn.outputStream.use { os ->
                    os.write(bodyJson.toString().toByteArray())
                    os.flush()
                }
                if (codeConn.responseCode == 200) {
                    val jsonRes2 = JSONObject(readResponse(codeConn))
                    if (jsonRes2.optBoolean("status", false) && jsonRes2.optString("code", "").isNotEmpty()) {
                        return@withContext jsonRes2.optString("code").trim()
                    }
                }
            } catch (_: Exception) {
            } finally {
                try { codeConn?.disconnect() } catch (_: Exception) {}
            }
        }
        null
    }

    suspend fun fetchNotices(
        @Suppress("UNUSED_PARAMETER") baseUrl: String,
        @Suppress("UNUSED_PARAMETER") apiKey: String,
        sinceId: Long = 0L,
        @Suppress("UNUSED_PARAMETER") limit: Int = 50
    ): NoticesFetchResult = NoticesFetchResult(notices = emptyList(), latestId = sinceId, httpCode = 200)
}
