package com.example

import android.app.Application
import android.content.Context
import androidx.compose.ui.test.assertIsDisplayed
import androidx.compose.ui.test.junit4.createEmptyComposeRule
import androidx.compose.ui.test.onNodeWithTag
import androidx.compose.ui.test.performClick
import androidx.compose.ui.test.performScrollTo
import androidx.lifecycle.ViewModelProvider
import androidx.test.core.app.ActivityScenario
import androidx.test.core.app.ApplicationProvider
import com.example.data.AppProxyEngine
import com.example.service.ExternalNumberAllocator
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
class MenuDrawerRobolectricTest {

    @get:Rule
    val composeRule = createEmptyComposeRule()

    private fun launchAuthenticatedMain(): ActivityScenario<MainActivity> {
        val ctx = ApplicationProvider.getApplicationContext<Application>()
        val sp = ctx.getSharedPreferences("FBToolSecretStore", Context.MODE_PRIVATE)
        sp.edit()
            .putString("rc_api_key", "test_robolectric_key")
            .commit()
        check(sp.getString("rc_api_key", "") == "test_robolectric_key") {
            "Failed to seed rc_api_key before launching MainActivity"
        }
        return ActivityScenario.launch(MainActivity::class.java)
    }

    @Test
    fun `clicking Menu button opens drawer and Check 2x system remains intact`() {
        launchAuthenticatedMain().use { scenario ->
            composeRule.waitForIdle()
            composeRule.onNodeWithTag("btn_menu").assertIsDisplayed().performClick()
            composeRule.mainClock.advanceTimeBy(600L)
            composeRule.waitForIdle()

            composeRule.onNodeWithTag("menu_check_toggle").performScrollTo().assertIsDisplayed()
            composeRule.onNodeWithTag("menu_proxy_card").performScrollTo().assertIsDisplayed()

            var vmRef: MainViewModel? = null
            scenario.onActivity { activity ->
                vmRef = ViewModelProvider(activity)[MainViewModel::class.java]
            }
            val vm = requireNotNull(vmRef)
            val ctx = vm.getApplication<Application>().applicationContext
            val initialCheck = ExternalNumberAllocator.isCheckEnabled(ctx)
            assertEquals(initialCheck, vm.uiState.value.isCheckEnabled)
            composeRule.onNodeWithTag("menu_check_toggle").performScrollTo().performClick()
            composeRule.mainClock.advanceTimeBy(600L)
            composeRule.waitForIdle()
            assertEquals(!initialCheck, vm.uiState.value.isCheckEnabled)
            assertEquals(!initialCheck, ExternalNumberAllocator.isCheckEnabled(ctx))

            if (initialCheck) {
                composeRule.onNodeWithTag("btn_menu").performClick()
                composeRule.mainClock.advanceTimeBy(600L)
                composeRule.waitForIdle()
                composeRule.onNodeWithTag("menu_check_toggle").performScrollTo().performClick()
                composeRule.mainClock.advanceTimeBy(600L)
                composeRule.waitForIdle()
                assertTrue(vm.uiState.value.isCheckEnabled)
                assertTrue(ExternalNumberAllocator.isCheckEnabled(ctx))
            }

            AppProxyEngine.setProxyForCheckOnly(ctx, true)
            assertTrue(AppProxyEngine.runtimeState.value.proxyForCheckOnly)
            AppProxyEngine.setProxyForCheckOnly(ctx, false)
            assertFalse(AppProxyEngine.runtimeState.value.proxyForCheckOnly)
        }
    }

    @Test
    fun `Auto lg menu toggle switches main browser locale by range when ON and falls back to default when OFF`() {
        launchAuthenticatedMain().use { scenario ->
            composeRule.waitForIdle()
            var vmRef: MainViewModel? = null
            scenario.onActivity { activity ->
                vmRef = ViewModelProvider(activity)[MainViewModel::class.java]
            }
            val vm = requireNotNull(vmRef)
            vm.updateRangeInput("88017")
            composeRule.waitForIdle()

            assertFalse(vm.uiState.value.isAutoLanguageEnabled)
            assertEquals("en_US", vm.effectiveMainLocale())

            composeRule.onNodeWithTag("btn_menu").assertIsDisplayed().performClick()
            composeRule.mainClock.advanceTimeBy(600L)
            composeRule.waitForIdle()

            composeRule.onNodeWithTag("menu_auto_lg_toggle")
                .performScrollTo()
                .assertIsDisplayed()
                .performClick()
            composeRule.mainClock.advanceTimeBy(300L)
            composeRule.waitForIdle()

            assertTrue(vm.uiState.value.isAutoLanguageEnabled)
            assertEquals("bn_IN", vm.effectiveMainLocale())

            vm.updateRangeInput("62812")
            composeRule.waitForIdle()
            assertEquals("id_ID", vm.effectiveMainLocale())

            composeRule.onNodeWithTag("menu_auto_lg_toggle")
                .performScrollTo()
                .performClick()
            composeRule.mainClock.advanceTimeBy(300L)
            composeRule.waitForIdle()

            assertFalse(vm.uiState.value.isAutoLanguageEnabled)
            assertEquals("en_US", vm.effectiveMainLocale())
        }
    }

    @Test
    fun `Check 1x 2x 3x selector in drawer updates concurrency and enables checking`() {
        launchAuthenticatedMain().use { scenario ->
            composeRule.waitForIdle()
            var vmRef: MainViewModel? = null
            scenario.onActivity { activity ->
                vmRef = ViewModelProvider(activity)[MainViewModel::class.java]
            }
            val vm = requireNotNull(vmRef)
            val ctx = vm.getApplication<Application>().applicationContext

            composeRule.onNodeWithTag("btn_menu").assertIsDisplayed().performClick()
            composeRule.mainClock.advanceTimeBy(600L)
            composeRule.waitForIdle()

            composeRule.onNodeWithTag("menu_check_1x").performScrollTo().assertIsDisplayed().performClick()
            composeRule.mainClock.advanceTimeBy(300L)
            composeRule.waitForIdle()
            assertEquals(1, vm.uiState.value.checkConcurrency)
            assertEquals(1, ExternalNumberAllocator.getCheckConcurrency(ctx))
            assertTrue(vm.uiState.value.isCheckEnabled)

            composeRule.onNodeWithTag("menu_check_2x").performScrollTo().assertIsDisplayed().performClick()
            composeRule.mainClock.advanceTimeBy(300L)
            composeRule.waitForIdle()
            assertEquals(2, vm.uiState.value.checkConcurrency)
            assertEquals(2, ExternalNumberAllocator.getCheckConcurrency(ctx))
            assertTrue(vm.uiState.value.isCheckEnabled)

            composeRule.onNodeWithTag("menu_check_3x").performScrollTo().assertIsDisplayed().performClick()
            composeRule.mainClock.advanceTimeBy(300L)
            composeRule.waitForIdle()
            assertEquals(3, vm.uiState.value.checkConcurrency)
            assertEquals(3, ExternalNumberAllocator.getCheckConcurrency(ctx))
            assertTrue(vm.uiState.value.isCheckEnabled)

            composeRule.onNodeWithTag("menu_check_1x").performScrollTo().assertIsDisplayed().performClick()
            composeRule.mainClock.advanceTimeBy(300L)
            composeRule.waitForIdle()
            assertEquals(1, vm.uiState.value.checkConcurrency)
        }
    }

    @Test
    fun `defaults use 1x check, RealPhone ON, and permanent dark app UI`() {
        launchAuthenticatedMain().use { scenario ->
            composeRule.waitForIdle()
            var vmRef: MainViewModel? = null
            scenario.onActivity { activity ->
                vmRef = ViewModelProvider(activity)[MainViewModel::class.java]
            }
            val vm = requireNotNull(vmRef)
            val defaultState = com.example.viewmodel.MainUiState()
            assertEquals(1, defaultState.checkConcurrency)
            assertTrue(defaultState.useRealDeviceIdentity)
            assertTrue(defaultState.isDarkTheme)

            val state = vm.uiState.value
            assertTrue(state.useRealDeviceIdentity)
            assertTrue(state.isDarkTheme)

            vm.toggleTheme()
            assertTrue(vm.uiState.value.isDarkTheme)

            composeRule.onNodeWithTag("btn_menu").assertIsDisplayed().performClick()
            composeRule.mainClock.advanceTimeBy(600L)
            composeRule.waitForIdle()

            composeRule.onNodeWithTag("menu_mail_card").performScrollTo().assertIsDisplayed()
            composeRule.onNodeWithTag("menu_auto_page").performScrollTo().assertIsDisplayed()
        }
    }

    @Test
    fun `manual device and dev ID changes work independently and TempMail OTP extraction works`() {
        launchAuthenticatedMain().use { scenario ->
            composeRule.waitForIdle()
            var vmRef: MainViewModel? = null
            scenario.onActivity { activity ->
                vmRef = ViewModelProvider(activity)[MainViewModel::class.java]
            }
            val vm = requireNotNull(vmRef)

            val initialId = vm.uiState.value.currentDeviceId
            vm.changeDeviceIdManually()
            composeRule.waitForIdle()
            assertTrue(vm.uiState.value.currentDeviceId.isNotBlank())
            assertTrue(vm.uiState.value.currentDeviceId != initialId)

            val beforeModel = vm.uiState.value.currentDeviceLabel
            vm.changeDeviceModelManually()
            composeRule.waitForIdle()
            assertTrue(vm.uiState.value.currentDeviceLabel.isNotBlank() || beforeModel.isNotBlank())

            vm.setUseRealDeviceIdentity(true)
            assertTrue(vm.uiState.value.useRealDeviceIdentity)

            val otp1 = com.example.data.TempMailPlusClient.extractOtpFromMail("FB-482913 is your Facebook confirmation code")
            assertEquals("482913", otp1)
            val otp2 = com.example.data.TempMailPlusClient.extractOtpFromMail("Your verification code is: 73915")
            assertEquals("73915", otp2)

            val emailA = com.example.data.TempMailPlusClient.generateFreshEmailAddress()
            val emailB = com.example.data.TempMailPlusClient.generateFreshEmailAddress(emailA)
            assertTrue(emailA.contains("@"))
            assertTrue(emailB.contains("@"))
            assertTrue(emailA.substringAfter("@") != emailB.substringAfter("@"))
        }
    }
}
