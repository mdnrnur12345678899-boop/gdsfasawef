package com.example

import android.app.Application
import android.content.Context
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.ui.test.assertIsDisplayed
import androidx.compose.ui.test.junit4.createComposeRule
import androidx.compose.ui.test.onNodeWithTag
import androidx.compose.ui.test.performClick
import androidx.compose.ui.test.performScrollTo
import androidx.compose.ui.test.performTextInput
import androidx.compose.ui.test.performTextReplacement
import androidx.test.core.app.ApplicationProvider
import com.example.data.RcApiClient
import com.example.data.SmsClassificationHelper
import com.example.data.Z
import com.example.ui.components.ApiKeyLoginScreen
import com.example.ui.theme.MyApplicationTheme
import com.example.viewmodel.MainViewModel
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [36])
class FacebookFilterAndLoginRobolectricTest {

    @get:Rule
    val composeRule = createComposeRule()

    @Test
    fun `facebook console filtering, app classification, URLs, and API login gate work cleanly`() {
        assertTrue(Z.RC_BASE_URL.startsWith("https://") && Z.RC_BASE_URL.endsWith("/api/v1"))
        assertTrue(Z.RC_ALT_BASE_URL.startsWith("https://") && Z.RC_ALT_BASE_URL.endsWith("/api/v1"))
        assertEquals("", Z.TELEGRAM_URL)

        assertEquals("RC-23276345", RcApiClient.cleanRid("rc- 23276345XXX"))
        assertEquals("RC-23276345", RcApiClient.cleanRid("  +RC-23276345  "))
        assertEquals("RC-23276345", RcApiClient.cleanRid("RC-23276345"))
        assertEquals("SL", com.example.data.CountryDialCodeHelper.detectFromPhoneNumber("RC-23276345")?.isoCode)
        assertEquals("IT", com.example.data.CountryDialCodeHelper.detectFromPhoneNumber("SLVN-ITA-1")?.isoCode)

        assertTrue(SmsClassificationHelper.isFacebookOnly("Facebook", "Your code is 123456"))
        assertTrue(SmsClassificationHelper.isFacebookOnly("fblite", "123456 is your code H29Q+Fsn4Sr"))
        assertTrue(SmsClassificationHelper.isFacebookOnly("32665", "FB-123456 is your Facebook confirmation code"))
        assertFalse(SmsClassificationHelper.isFacebookOnly("WhatsApp", "Your WhatsApp code: 123-456"))
        assertFalse(SmsClassificationHelper.isFacebookOnly("Twitter", "Your X confirmation code is 123456"))
        assertFalse(SmsClassificationHelper.isFacebookOnly("Instagram", "Use 123 456 to verify your Instagram"))
        assertFalse(SmsClassificationHelper.isFacebookOnly("Google", "G-123456 is your Google verification code"))

        assertEquals("Lite", SmsClassificationHelper.detectFbApp("<#> 12345 is your Facebook code H29Q+Fsn4Sr"))
        assertEquals("FB Official", SmsClassificationHelper.detectFbApp("<#> 123456 is your Facebook code Laz+nxCarLW"))
        assertEquals("Messenger", SmsClassificationHelper.detectFbApp("<#> 123456 is your code jMNXnpjFPrL"))
        assertEquals("Via Browser", SmsClassificationHelper.detectFbApp("Use 123456 on m.facebook.com"))
        assertEquals("Browser", SmsClassificationHelper.detectFbApp("Your password reset code is 123456"))
        assertEquals("Chrome", SmsClassificationHelper.detectFbApp("Your code is 123456"))

        val ctx = ApplicationProvider.getApplicationContext<Application>()
        ctx.getSharedPreferences("FBToolSecretStore", Context.MODE_PRIVATE)
            .edit()
            .remove("rc_api_key")
            .commit()

        val vm = MainViewModel(ctx)
        assertFalse(vm.uiState.value.isApiAuthenticated)
        val urls = vm.getActiveBaseUrls()
        assertEquals(listOf(RcApiClient.normalizeBaseUrl(Z.RC_BASE_URL)), urls)

        composeRule.setContent {
            val state by vm.uiState.collectAsState()
            MyApplicationTheme(darkTheme = true) {
                if (!state.isApiAuthenticated) {
                    ApiKeyLoginScreen(
                        isLoading = state.isApiLoginLoading,
                        errorMessage = state.apiLoginError,
                        onLogin = { vm.verifyAndLoginWithApiKey(it) },
                        onClearError = { vm.clearApiLoginError() }
                    )
                }
            }
        }
        composeRule.waitForIdle()
        composeRule.onNodeWithTag("screen_api_login").assertIsDisplayed()
        composeRule.onNodeWithTag("input_login_api_key").assertIsDisplayed().performTextInput(" ")
        composeRule.waitForIdle()
        vm.verifyAndLoginWithApiKey("")
        composeRule.waitForIdle()
        composeRule.onNodeWithTag("banner_login_error").assertIsDisplayed()
        composeRule.onNodeWithTag("btn_login_api_key").assertIsDisplayed()
    }

    @Test
    fun `menu mail add input, temp or custom switch, and auto mail add state work cleanly`() {
        val ctx = ApplicationProvider.getApplicationContext<Application>()
        ctx.getSharedPreferences("FBToolSecretStore", Context.MODE_PRIVATE).edit().clear().commit()
        val vm = MainViewModel(ctx)

        assertEquals("temp", vm.uiState.value.mailSourceMode)
        assertFalse(vm.uiState.value.isAutoMailEnabled)

        vm.setMailSourceMode("custom")
        assertEquals("custom", vm.uiState.value.mailSourceMode)

        vm.saveCustomMailFromMenu("first@example.com\nsecond@example.com|pass2|tok2|cid2, third@example.com")
        assertEquals("custom", vm.uiState.value.mailSourceMode)
        assertEquals(3, vm.uiState.value.customMailCount)
        assertEquals(0, vm.uiState.value.customMailQueueIndex)
        assertEquals("first@example.com", vm.uiState.value.activeCustomMail)

        vm.setAutoMailEnabled(true)
        assertTrue(vm.uiState.value.isAutoMailEnabled)

        vm.requestAutoMailFromJs()
        assertEquals("first@example.com", vm.uiState.value.activeCustomMail)

        vm.onAutoMailSubmittedFromJs("first@example.com")
        vm.onAutoMailCompletedFromJs("first@example.com")
        assertEquals(1, vm.uiState.value.customMailQueueIndex)
        assertEquals("second@example.com", vm.uiState.value.activeCustomMail)

        var addToIdClicked = false
        composeRule.setContent {
            val state by vm.uiState.collectAsState()
            MyApplicationTheme(darkTheme = true) {
                com.example.ui.components.RcDrawerContent(
                    state = state,
                    proxyState = com.example.data.ProxyRuntimeState(),
                    onSetApiKey = {},
                    onOpenSpeed = {},
                    onToggleCheck = {},
                    onOpenTelegram = {},
                    onOpenLoginCookie = {},
                    onOpenProxySettings = {},
                    onToggleProxy = {},
                    onSelectSheetMode = {},
                    onOpenNamesManager = {},
                    onOpenOtpHistory = {},
                    onClearSheet = {},
                    onOpenLanguagePicker = {},
                    onOpenUserAgent = {},
                    onToggleAutoMail = { vm.setAutoMailEnabled(it) },
                    onSelectMailSourceMode = { vm.setMailSourceMode(it) },
                    onSaveCustomMail = { vm.saveCustomMailFromMenu(it) },
                    onOpenAddMailOnId = {
                        addToIdClicked = true
                        vm.openAddMailOnId()
                    }
                )
            }
        }
        composeRule.waitForIdle()
        composeRule.onNodeWithTag("menu_mail_card").assertExists()
        composeRule.onNodeWithTag("menu_mail_open_add_id")
            .performScrollTo()
            .assertExists()
            .performClick()
        composeRule.waitForIdle()
        assertTrue(addToIdClicked)
        assertTrue(vm.uiState.value.isAutoMailEnabled)

        composeRule.onNodeWithTag("menu_auto_mail_switch")
            .performScrollTo()
            .assertExists()
            .performClick()
        composeRule.waitForIdle()
        assertFalse(vm.uiState.value.isAutoMailEnabled)

        composeRule.onNodeWithTag("menu_mail_mode_temp")
            .performScrollTo()
            .performClick()
        composeRule.waitForIdle()
        assertEquals("temp", vm.uiState.value.mailSourceMode)

        composeRule.onNodeWithTag("menu_mail_add_input")
            .performScrollTo()
            .performTextReplacement("newuser@domain.org\nanother@domain.org")
        composeRule.onNodeWithTag("menu_custom_mail_save")
            .performScrollTo()
            .performClick()
        composeRule.waitForIdle()
        assertEquals("custom", vm.uiState.value.mailSourceMode)
        assertEquals(2, vm.uiState.value.customMailCount)
        assertEquals("newuser@domain.org", vm.uiState.value.activeCustomMail)
    }
}
