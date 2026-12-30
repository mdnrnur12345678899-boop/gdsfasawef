package com.example

import com.example.data.DefaultNameBank
import com.example.data.RegionalNameBank
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class ExampleUnitTest {
    @Test
    fun all_regional_and_default_names_are_facebook_valid() {
        for ((iso, pool) in RegionalNameBank.allPools()) {
            val allNames = pool.maleFirst + pool.femaleFirst + pool.last
            for (name in allNames) {
                assertTrue(
                    "Invalid FB name '$name' in pool $iso",
                    DefaultNameBank.isValidFacebookNamePart(name)
                )
            }
        }
        for (i in 0 until 400) {
            val male = DefaultNameBank.getName("male", i)
            val female = DefaultNameBank.getName("female", i)
            assertTrue(DefaultNameBank.isValidFacebookNamePart(male.first))
            assertTrue(DefaultNameBank.isValidFacebookNamePart(male.second))
            assertTrue(DefaultNameBank.isValidFacebookNamePart(female.first))
            assertTrue(DefaultNameBank.isValidFacebookNamePart(female.second))
        }
    }

    @Test
    fun custom_name_sanitizer_filters_md_titles_and_diacritics() {
        val mdSpace = DefaultNameBank.resolveNamePair("MD Rahim Khan", "male", 0, "88017")
        assertEquals("Rahim", mdSpace.first)
        assertEquals("Khan", mdSpace.second)

        val mdPipe = DefaultNameBank.resolveNamePair("MD|Karim", "male", 0, "88017")
        assertTrue(DefaultNameBank.isValidFacebookNamePart(mdPipe.first))
        assertTrue(mdPipe.first != "Md" && mdPipe.first != "MD")
        assertEquals("Karim", mdPipe.second)

        val mdOnly = DefaultNameBank.resolveNamePair("MD", "male", 0, "88017")
        assertTrue(DefaultNameBank.isValidFacebookNamePart(mdOnly.first))
        assertTrue(DefaultNameBank.isValidFacebookNamePart(mdOnly.second))

        val accented = DefaultNameBank.resolveNamePair("Sékou|Touré", "male", 0, "22467")
        assertEquals("Sekou", accented.first)
        assertEquals("Toure", accented.second)
    }

    @Test
    fun regional_locale_mapping_matches_country_ranges() {
        assertEquals("bn_IN", RegionalNameBank.getLocaleForRange("88017"))
        assertEquals("id_ID", RegionalNameBank.getLocaleForRange("62812"))
        assertEquals("fr_FR", RegionalNameBank.getLocaleForRange("22467"))
        assertEquals("hi_IN", RegionalNameBank.getLocaleForRange("9198"))
        assertEquals("el_GR", RegionalNameBank.getLocaleForRange("3069"))
    }

    @Test
    fun custom_name_pool_handles_three_word_names_mixed_lists_and_pipes() {
        // 3-word names without pipes whose 3rd word starts with m/f must NOT be treated as gender tags
        val threeWordPool = "MD Rahim Mia\nKarim Hossain\nAbdul Karim Faruq"
        assertEquals(Pair("Rahim", "Mia"), DefaultNameBank.resolveNamePair(threeWordPool, "male", 0).let { it.first to it.second })
        assertEquals(Pair("Karim", "Hossain"), DefaultNameBank.resolveNamePair(threeWordPool, "male", 1).let { it.first to it.second })
        assertEquals(Pair("Abdul", "Karim"), DefaultNameBank.resolveNamePair(threeWordPool, "male", 2).let { it.first to it.second })
        assertEquals(Pair("Rahim", "Mia"), DefaultNameBank.resolveNamePair(threeWordPool, "female", 0).let { it.first to it.second })

        // Mixed tagged + untagged pool keeps untagged names and skips only opposite explicit gender
        val mixedPool = "John|Smith|male\nMary|Miller|female\nRahim Khan"
        val male0 = DefaultNameBank.resolveNamePair(mixedPool, "male", 0)
        val male1 = DefaultNameBank.resolveNamePair(mixedPool, "male", 1)
        val female0 = DefaultNameBank.resolveNamePair(mixedPool, "female", 0)
        val female1 = DefaultNameBank.resolveNamePair(mixedPool, "female", 1)
        assertEquals(Triple("John", "Smith", "male"), male0)
        assertEquals(Triple("Rahim", "Khan", "male"), male1)
        assertEquals(Triple("Mary", "Miller", "female"), female0)
        assertEquals(Triple("Rahim", "Khan", "female"), female1)

        // Trailing pipe, full-width pipe, CRLF, and zero-width chars
        val normalized = "John Smith|\r\n\u200BDavid｜Miller｜male\r\n"
        assertEquals(Triple("John", "Smith", "male"), DefaultNameBank.resolveNamePair(normalized, "male", 0))
        assertEquals(Triple("David", "Miller", "male"), DefaultNameBank.resolveNamePair(normalized, "male", 1))
    }

    @Test
    fun firstname_surname_pipe_formats_are_preserved() {
        assertEquals(Triple("Sk", "Rahim", "male"), DefaultNameBank.resolveNamePair("Sk|Rahim", "male", 0))
        assertEquals(Triple("Al", "Amin", "male"), DefaultNameBank.resolveNamePair("Al|Amin", "male", 0))
        assertEquals(Triple("Li", "Wei", "male"), DefaultNameBank.resolveNamePair("Li|Wei", "male", 0))
        assertEquals(Triple("Abdur Rahim", "Uddin Khan", "male"), DefaultNameBank.resolveNamePair("Abdur Rahim|Uddin Khan", "male", 0))
        assertEquals(Triple("Rahim", "Khan", "male"), DefaultNameBank.resolveNamePair("Rahim||Khan", "male", 0))
        assertEquals(Triple("Rahim", "Khan", "male"), DefaultNameBank.resolveNamePair("Rahim|Khan|BD", "male", 0))
        assertEquals(Triple("Ali", "Hassan", "male"), DefaultNameBank.resolveNamePair("Ali\tHassan", "male", 0))
        assertEquals(Triple("রহিম", "খান", "male"), DefaultNameBank.resolveNamePair("রহিম|খান", "male", 0))
        assertEquals(Triple("Rc", "Iasin", "male"), DefaultNameBank.resolveNamePair("RC|IASIN", "male", 0))
        assertEquals(Triple("Rc", "Iasin", "male"), DefaultNameBank.resolveNamePair("rc|iasin", "male", 0))
        assertEquals(Triple("Rc", "Iasin", "female"), DefaultNameBank.resolveNamePair("RC|IASIN", "female", 0))
        assertEquals(Triple("Rc", "Iasin", "male"), DefaultNameBank.resolveNamePair("RC।IASIN", "male", 0))
        assertEquals(Triple("Rc", "Iasin", "male"), DefaultNameBank.resolveNamePair("RC IASIN", "male", 0))
    }
}
