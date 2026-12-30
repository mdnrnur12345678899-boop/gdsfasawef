package com.example.data

import java.text.Normalizer
import java.util.Locale

internal object DefaultNameBank {

    const val MAX_NAME_POOL_SIZE: Int = 2_000

    private val BLOCKED_NAME_TOKENS: Set<String> = setOf(
        "md", "mr", "mrs", "ms", "miss", "dr", "prof", "sir", "madam", "mx",
        "st", "sk", "al", "el", "de", "la", "da", "di", "le", "do",
        "van", "der", "den", "ben", "bin", "ibn", "abu",
        "test", "admin", "user", "facebook", "meta", "fb", "fake", "demo",
        "null", "none", "unknown", "account", "official", "support"
    )

    private val VALID_PART_REGEX = Regex("^[A-Z][a-z]{2,19}$")

    fun isValidFacebookNamePart(raw: String): Boolean {
        val trimmed = raw.trim()
        return VALID_PART_REGEX.matches(trimmed) && trimmed.lowercase(Locale.US) !in BLOCKED_NAME_TOKENS
    }

    fun sanitizeNamePart(raw: String, fallback: String): String {
        val tokens = extractValidTokens(raw)
        return tokens.firstOrNull() ?: fallback
    }

    private fun extractValidTokens(raw: String): List<String> {
        if (raw.isBlank()) return emptyList()
        val preMapped = buildString(raw.length) {
            for (ch in raw) {
                when (ch) {
                    'İ' -> append('I')
                    'ı' -> append('i')
                    'Ł' -> append('L')
                    'ł' -> append('l')
                    'Ø' -> append('O')
                    'ø' -> append('o')
                    'Đ' -> append('D')
                    'đ' -> append('d')
                    'ß' -> append("ss")
                    'Æ' -> append("Ae")
                    'æ' -> append("ae")
                    'Œ' -> append("Oe")
                    'œ' -> append("oe")
                    else -> append(ch)
                }
            }
        }
        val normalized = Normalizer.normalize(preMapped, Normalizer.Form.NFD)
            .replace(Regex("\\p{InCombiningDiacriticalMarks}+"), "")
        return normalized
            .split(Regex("[^A-Za-z]+"))
            .mapNotNull { token ->
                val lower = token.lowercase(Locale.US)
                if (lower.length in 3..20 && lower !in BLOCKED_NAME_TOKENS) {
                    lower.replaceFirstChar { it.uppercaseChar() }
                } else {
                    null
                }
            }
    }

    private val CUSTOM_BLOCKED_TOKENS: Set<String> = setOf(
        "md", "mr", "mrs", "ms", "miss", "dr", "prof", "sir", "madam", "mx",
        "test", "admin", "user", "facebook", "meta", "fb", "fake", "demo",
        "null", "none", "unknown", "account", "official", "support"
    )

    private fun extractCustomPartTokens(raw: String): List<String> {
        if (raw.isBlank()) return emptyList()
        val preMapped = buildString(raw.length) {
            for (ch in raw) {
                when (ch) {
                    'İ' -> append('I')
                    'ı' -> append('i')
                    'Ł' -> append('L')
                    'ł' -> append('l')
                    'Ø' -> append('O')
                    'ø' -> append('o')
                    'Đ' -> append('D')
                    'đ' -> append('d')
                    'ß' -> append("ss")
                    'Æ' -> append("Ae")
                    'æ' -> append("ae")
                    'Œ' -> append("Oe")
                    'œ' -> append("oe")
                    else -> append(ch)
                }
            }
        }
        val normalized = Normalizer.normalize(preMapped, Normalizer.Form.NFD)
            .replace(Regex("\\p{InCombiningDiacriticalMarks}+"), "")
        val latinTokens = normalized
            .split(Regex("[^A-Za-z0-9]+"))
            .mapNotNull { token ->
                val lower = token.lowercase(Locale.US)
                if (lower.length in 1..20 && lower !in CUSTOM_BLOCKED_TOKENS) {
                    lower.replaceFirstChar { it.uppercaseChar() }
                } else {
                    null
                }
            }
        if (latinTokens.isNotEmpty()) return latinTokens

        // Preserve non-Latin custom names (e.g. Bengali, Arabic, Hindi, Cyrillic) when Latin tokens are empty.
        return raw
            .replace(Regex("[^\\p{L}\\p{M}\\s]+"), " ")
            .trim()
            .split(Regex("\\s+"))
            .map { it.trim() }
            .filter { token ->
                token.length >= 1 && token.lowercase(Locale.US) !in CUSTOM_BLOCKED_TOKENS
            }
    }

    fun normalizeCustomLines(customNamesList: String): List<String> {
        if (customNamesList.isBlank()) return emptyList()
        val cleaned = customNamesList
            .replace("\r\n", "\n")
            .replace("\r", "\n")
            .replace(Regex("[\u200B-\u200D\uFEFF]"), "")
            .replace('｜', '|')
            .replace('¦', '|')
            .replace('│', '|')
            .replace('┃', '|')
            .replace('।', '|')
            .replace('॥', '|')
            .replace('ǀ', '|')
            .replace('∣', '|')
        return cleaned
            .split("\n")
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .take(MAX_NAME_POOL_SIZE)
    }

    private fun parseExplicitGender(raw: String, allowSingleLetter: Boolean): String? {
        val g = raw.trim().lowercase(Locale.US)
        if (g.isEmpty()) return null
        return when {
            g == "male" || g == "man" || g == "boy" || (allowSingleLetter && g == "m") -> "male"
            g == "female" || g == "woman" || g == "girl" || (allowSingleLetter && g == "f") -> "female"
            else -> null
        }
    }

    private data class ParsedCustomLine(
        val rawLine: String,
        val hasPipe: Boolean,
        val parts: List<String>,
        val explicitGender: String?
    )

    private fun parseCustomLine(line: String): ParsedCustomLine {
        val hasDelimiter = line.contains("|") || line.contains("\t")
        if (hasDelimiter) {
            val parts = line.split(Regex("[|\\t]+")).map { it.trim() }.filter { it.isNotEmpty() }
            val explicitGender = if (parts.size >= 3) {
                parseExplicitGender(parts.last(), allowSingleLetter = true)
            } else {
                null
            }
            val nameParts = if (explicitGender != null) parts.dropLast(1) else parts
            return ParsedCustomLine(line, true, nameParts, explicitGender)
        }
        val spaceParts = line.split(Regex("\\s+")).filter { it.isNotBlank() }
        val lastGender = if (spaceParts.size >= 3) {
            parseExplicitGender(spaceParts.last(), allowSingleLetter = false)
        } else {
            null
        }
        val nameParts = if (lastGender != null) spaceParts.dropLast(1) else spaceParts
        return ParsedCustomLine(line, false, nameParts, lastGender)
    }

    fun resolveNamePair(
        customNamesList: String,
        targetGender: String,
        index: Int,
        rangeInput: String = "",
        nextIndexOut: ((Int) -> Unit)? = null
    ): Triple<String, String, String> {
        val normGender = if (targetGender.equals("female", ignoreCase = true)) "female" else "male"
        val fallbackTriple = getName(normGender, index, rangeInput)
        val allLines = normalizeCustomLines(customNamesList)
        if (allLines.isNotEmpty()) {
            val parsedLines = allLines.map(::parseCustomLine)
            // Keep lines that match the requested gender OR have no explicit gender tag,
            // so untagged custom names aren't silently ignored when one line includes |male/|female.
            val compatibleLines = parsedLines.filter {
                it.explicitGender == null || it.explicitGender == normGender
            }
            val pool = if (compatibleLines.isNotEmpty()) compatibleLines else parsedLines
            val currentIndex = index.mod(pool.size)
            val nextIndex = (currentIndex + 1).mod(pool.size)
            nextIndexOut?.invoke(nextIndex)
            val entry = pool[currentIndex]
            val resolvedGender = entry.explicitGender ?: normGender
            if (entry.hasPipe) {
                val part0Tokens = extractCustomPartTokens(entry.parts.getOrNull(0).orEmpty())
                val part1Tokens = extractCustomPartTokens(entry.parts.getOrNull(1).orEmpty())
                val fName = if (part1Tokens.isNotEmpty()) {
                    part0Tokens.joinToString(" ").ifEmpty { fallbackTriple.first }
                } else {
                    part0Tokens.firstOrNull() ?: fallbackTriple.first
                }
                val lNameRaw = if (part1Tokens.isNotEmpty()) {
                    part1Tokens.joinToString(" ")
                } else {
                    part0Tokens.drop(1)
                        .filter { !it.equals(fName, ignoreCase = true) }
                        .joinToString(" ")
                        .ifEmpty { fallbackTriple.second }
                }
                val safeLast = if (lNameRaw.equals(fName, ignoreCase = true) && !fallbackTriple.second.equals(fName, ignoreCase = true)) {
                    fallbackTriple.second
                } else {
                    lNameRaw
                }
                return Triple(fName, safeLast, resolvedGender)
            } else {
                val customTokens = extractCustomPartTokens(entry.parts.joinToString(" "))
                if (customTokens.isNotEmpty()) {
                    val fName = customTokens[0]
                    val lName = customTokens.drop(1).firstOrNull { !it.equals(fName, ignoreCase = true) }
                        ?: fallbackTriple.second
                    return Triple(fName, lName, resolvedGender)
                }
            }
        }
        nextIndexOut?.invoke((index + 1).mod(MAX_NAME_POOL_SIZE))
        return fallbackTriple
    }

    fun getName(targetGender: String, index: Int, rangeInput: String = ""): Triple<String, String, String> {
        val cappedIndex = index.mod(MAX_NAME_POOL_SIZE)
        if (rangeInput.isNotBlank()) {
            return RegionalNameBank.getNameForRange(rangeInput, targetGender, cappedIndex)
        }
        val isFemale = targetGender.equals("female", ignoreCase = true)
        val firstList = if (isFemale) femaleFirst else maleFirst
        val lastList = if (isFemale) femaleLast else maleLast
        val fName = firstList[cappedIndex.mod(firstList.size)]
        val lName = lastList[(cappedIndex / firstList.size).mod(lastList.size)]
        return Triple(fName, lName, if (isFemale) "female" else "male")
    }

    private val maleFirst = listOf(
        "David", "James", "John", "Robert", "Michael", "William", "Richard", "Joseph", "Thomas", "Charles",
        "Christopher", "Daniel", "Matthew", "Anthony", "Mark", "Donald", "Steven", "Paul", "Andrew", "Joshua"
    )
    private val maleLast = listOf(
        "Smith", "Johnson", "Williams", "Brown", "Jones", "Miller", "Davis", "Garcia", "Rodriguez", "Wilson",
        "Martinez", "Anderson", "Taylor", "Thomas", "Hernandez", "Moore", "Martin", "Jackson", "Thompson", "White"
    )
    private val femaleFirst = listOf(
        "Mary", "Patricia", "Jennifer", "Linda", "Elizabeth", "Barbara", "Susan", "Jessica", "Sarah", "Karen",
        "Lisa", "Nancy", "Betty", "Margaret", "Sandra", "Ashley", "Kimberly", "Emily", "Donna", "Michelle"
    )
    private val femaleLast = listOf(
        "Miller", "Smith", "Johnson", "Williams", "Brown", "Jones", "Davis", "Garcia", "Rodriguez", "Wilson",
        "Martinez", "Anderson", "Taylor", "Thomas", "Hernandez", "Moore", "Martin", "Jackson", "Thompson", "White"
    )
}
