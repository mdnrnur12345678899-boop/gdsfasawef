package com.example.service

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.os.Build
import android.os.PowerManager
import android.provider.Settings
import androidx.core.app.NotificationManagerCompat
import androidx.core.content.ContextCompat
import com.example.OtpForegroundService
import com.example.data.FastNumberChecker
import com.example.data.NumberAllocResult
import com.example.data.NumberApiProvider
import com.example.data.NumberProbeOutcome
import com.example.data.OtpManager
import com.example.data.RcApiClient
import com.example.data.ResolvedRangeRoute
import com.example.data.Z
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.suspendCancellableCoroutine
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.resume

sealed class ExternalNumberOutcome {
    data class Success(val number: String, val isCheckedFresh: Boolean) : ExternalNumberOutcome()
    data class Failure(val message: String) : ExternalNumberOutcome()
}

object ExternalNumberAllocator {

    private const val PREF_NAME = "FBToolSecretStore"
    private const val PREF_RC_API_KEY = "rc_api_key"
    private const val PREF_RC_BASE_URL = "rc_api_base_url"
    private const val PREF_PERSISTENT_RANGE = "persistent_range_input"
    private const val PREF_SELECTED_RANGE = "selected_range_rid"
    private const val PREF_CHECK_VERIFICATION = "is_number_verification_enabled_v1"
    private const val PREF_CHECK_CONCURRENCY = "number_check_concurrency_v1"
    private const val PREF_LAST_ALLOCATED_NUMBER = "last_allocated_number_v1"

    fun isCheckEnabled(context: Context): Boolean {
        val sp = context.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
        return sp.getBoolean(PREF_CHECK_VERIFICATION, true)
    }

    fun getCheckConcurrency(context: Context): Int {
        val sp = context.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
        return sp.getInt(PREF_CHECK_CONCURRENCY, 1).coerceIn(1, 3)
    }

    fun getRawRange(context: Context): String {
        val sp = context.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
        return (sp.getString(PREF_PERSISTENT_RANGE, "") ?: "").trim()
            .ifEmpty { (sp.getString(PREF_SELECTED_RANGE, "") ?: "").trim() }
    }

    fun getTargetRange(context: Context): String {
        return resolveEffectiveRoute(context, getRawRange(context)).targetRid
    }

    fun getActiveProvider(@Suppress("UNUSED_PARAMETER") context: Context): NumberApiProvider =
        NumberApiProvider.RC_API

    fun resolveEffectiveRoute(
        @Suppress("UNUSED_PARAMETER") context: Context,
        rawRange: String
    ): ResolvedRangeRoute = RcApiClient.resolveRangeRoute(rawRange, NumberApiProvider.RC_API)

    fun isPanelActive(
        @Suppress("UNUSED_PARAMETER") context: Context,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API
    ): Boolean = true

    fun getBaseUrls(context: Context): List<String> {
        val sp = context.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
        val saved = (sp.getString(PREF_RC_BASE_URL, "") ?: "").trim()
        val chosen = saved.ifBlank { Z.RC_BASE_URL }
        return listOf(RcApiClient.normalizeBaseUrl(chosen))
    }

    fun getBaseUrl(context: Context): String = getBaseUrls(context).first()

    fun getApiKey(
        context: Context,
        @Suppress("UNUSED_PARAMETER") provider: NumberApiProvider = NumberApiProvider.RC_API
    ): String {
        val sp = context.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
        return (sp.getString(PREF_RC_API_KEY, "") ?: "").trim()
    }

    private suspend fun allocateWithFailover(
        sp: android.content.SharedPreferences,
        candidates: List<String>,
        apiKey: String,
        targetRid: String
    ): Pair<NumberAllocResult, String> {
        var lastRes: NumberAllocResult = NumberAllocResult.Error("Connection error")
        var lastUrl = candidates.firstOrNull() ?: Z.RC_BASE_URL
        for (url in candidates) {
            val res = RcApiClient.allocateNumber(url, apiKey, targetRid)
            if (res is NumberAllocResult.Success) {
                sp.edit().putString(PREF_RC_BASE_URL, url).apply()
                return res to url
            }
            if (res is NumberAllocResult.OutOfStock) {
                return res to url
            }
            lastRes = res
            lastUrl = url
        }
        return lastRes to lastUrl
    }

    suspend fun requestNumber(context: Context): ExternalNumberOutcome {
        val appCtx = context.applicationContext
        val rawRange = getRawRange(appCtx)
        val targetRid = RcApiClient.cleanRid(rawRange)
        if (targetRid.isEmpty()) {
            return ExternalNumberOutcome.Failure("❌ অনুগ্রহ করে রেঞ্জ কোড লিখুন!")
        }
        val apiKey = getApiKey(appCtx)
        if (apiKey.isEmpty()) {
            return ExternalNumberOutcome.Failure("⚠️ অনুগ্রহ করে Menu → API Key থেকে আপনার API Key যোগ করুন!")
        }
        val checkEnabled = isCheckEnabled(appCtx)

        if (OtpForegroundService.hasBubbleNumberHandler()) {
            val vmNumber = suspendCancellableCoroutine<String?> { cont ->
                val dispatched = OtpForegroundService.requestNumberViaHandler { result ->
                    if (cont.isActive) cont.resume(result)
                }
                if (!dispatched && cont.isActive) {
                    cont.resume(null)
                }
            }
            return if (!vmNumber.isNullOrBlank()) {
                ExternalNumberOutcome.Success(vmNumber, checkEnabled)
            } else {
                ExternalNumberOutcome.Failure("⚠️ নাম্বার পাওয়া যায়নি")
            }
        }

        val sp = appCtx.getSharedPreferences(PREF_NAME, Context.MODE_PRIVATE)
        val candidates = getBaseUrls(appCtx)

        if (!checkEnabled) {
            val (res, usedUrl) = allocateWithFailover(sp, candidates, apiKey, targetRid)
            return when (res) {
                is NumberAllocResult.Success -> {
                    saveAndPollNumber(appCtx, sp, res.number, targetRid, usedUrl, apiKey)
                    ExternalNumberOutcome.Success(res.number, isCheckedFresh = false)
                }
                is NumberAllocResult.OutOfStock -> ExternalNumberOutcome.Failure("⚠️ ${res.message}")
                is NumberAllocResult.Error -> ExternalNumberOutcome.Failure("⚠️ ${res.message}")
            }
        }

        val slotCount = getCheckConcurrency(appCtx)
        val won = AtomicBoolean(false)
        var winner: Pair<NumberAllocResult.Success, String>? = null
        var lastError: String? = null
        coroutineScope {
            for (round in 0 until 6) {
                if (won.get()) break
                val probes = (0 until slotCount).map { slotIdx ->
                    async(Dispatchers.IO) {
                        if (won.get()) return@async null
                        val (alloc, usedUrl) = allocateWithFailover(sp, candidates, apiKey, targetRid)
                        when (alloc) {
                            is NumberAllocResult.Success -> {
                                val outcome = FastNumberChecker.probeNumber(appCtx, alloc.number, slotIdx)
                                if (outcome == NumberProbeOutcome.FRESH && won.compareAndSet(false, true)) {
                                    alloc to usedUrl
                                } else {
                                    null
                                }
                            }
                            is NumberAllocResult.OutOfStock -> {
                                lastError = alloc.message
                                null
                            }
                            is NumberAllocResult.Error -> {
                                lastError = alloc.message
                                null
                            }
                        }
                    }
                }.awaitAll()
                winner = probes.firstOrNull { it != null && it.first.number.isNotBlank() }
                if (winner != null) break
            }
        }

        val found = winner
        return if (found != null && found.first.number.isNotBlank()) {
            saveAndPollNumber(appCtx, sp, found.first.number, targetRid, found.second, apiKey)
            ExternalNumberOutcome.Success(found.first.number, isCheckedFresh = true)
        } else {
            ExternalNumberOutcome.Failure("⚠️ ${lastError ?: "Fresh number পাওয়া যায়নি, আবার চেষ্টা করুন"}")
        }
    }

    private fun saveAndPollNumber(
        context: Context,
        sp: android.content.SharedPreferences,
        phoneNumber: String,
        rid: String,
        baseUrl: String,
        apiKey: String
    ) {
        sp.edit().putString(PREF_LAST_ALLOCATED_NUMBER, phoneNumber).apply()
        OtpManager.addNumber(context, phoneNumber, rid)
        BackgroundPollingEngine.startOtpPolling(
            context = context,
            basePath = baseUrl,
            apiKey = apiKey,
            targetNumber = phoneNumber,
            provider = NumberApiProvider.RC_API,
            rid = rid
        )
    }
}

data class AppPermissionSnapshot(
    val overlayGranted: Boolean,
    val accessibilityGranted: Boolean,
    val notificationsGranted: Boolean,
    val batteryUnrestricted: Boolean,
    val vpnGranted: Boolean
) {
    val grantedCount: Int
        get() = listOf(
            overlayGranted,
            accessibilityGranted,
            notificationsGranted,
            batteryUnrestricted,
            vpnGranted
        ).count { it }

    val totalCount: Int = 5
    val allGranted: Boolean get() = grantedCount == totalCount
}

object PermissionStatusHelper {

    fun snapshot(context: Context): AppPermissionSnapshot {
        val overlay = Build.VERSION.SDK_INT < Build.VERSION_CODES.M || Settings.canDrawOverlays(context)
        val accessibility = isAccessibilityServiceEnabled(context)
        val notifications = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            ContextCompat.checkSelfPermission(context, Manifest.permission.POST_NOTIFICATIONS) ==
                PackageManager.PERMISSION_GRANTED
        } else {
            NotificationManagerCompat.from(context).areNotificationsEnabled()
        }
        val batteryUnrestricted = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
            try {
                val pm = context.getSystemService(Context.POWER_SERVICE) as? PowerManager
                pm?.isIgnoringBatteryOptimizations(context.packageName) == true
            } catch (_: Throwable) {
                false
            }
        } else {
            true
        }
        val vpn = FbLiteVpnService.isPermissionGranted(context)
        return AppPermissionSnapshot(
            overlayGranted = overlay,
            accessibilityGranted = accessibility,
            notificationsGranted = notifications,
            batteryUnrestricted = batteryUnrestricted,
            vpnGranted = vpn
        )
    }

    fun isAccessibilityServiceEnabled(context: Context): Boolean {
        if (FbLiteAccessibilityService.isServiceConnected.value) return true
        return try {
            val enabledServices = Settings.Secure.getString(
                context.contentResolver,
                Settings.Secure.ENABLED_ACCESSIBILITY_SERVICES
            ) ?: ""
            val fullName = "${context.packageName}/${FbLiteAccessibilityService::class.java.name}"
            val shortName = "${context.packageName}/.service.${FbLiteAccessibilityService::class.java.simpleName}"
            enabledServices.split(':').any { entry ->
                entry.equals(fullName, ignoreCase = true) || entry.equals(shortName, ignoreCase = true)
            }
        } catch (_: Throwable) {
            false
        }
    }
}
