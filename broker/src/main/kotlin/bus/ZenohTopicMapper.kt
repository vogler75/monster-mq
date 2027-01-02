package at.rocworks.bus

/**
 * Translates between local MQTT names and Zenoh key expressions.
 *
 * Concrete topics (samples, replies), MQTT filters (subscriptions) and Zenoh query expressions have separate
 * functions: wildcards are only translated where they are wildcards. Levels that Zenoh cannot carry are
 * percent-encoded in the key, see [encodeLevel].
 */
object ZenohTopicMapper {

    private const val EMPTY_LEVEL = "%00"

    private const val MAX_BYTES = 65_535

    // Besides the characters Zenoh forbids:
    // - a leading @ marks a level that Zenoh wildcards do not match
    // - zenoh-java rejects code points above U+FFFF in key expressions
    // - % only needs escaping where the receiver would take it for an escape
    private val toEscape = Regex("""[*$?]|^@|^%(?=40|00$)|%(?=24|25|2A|3F|F[0-4])|[\x{10000}-\x{10FFFF}]""")
    private val notPlain = Regex("""[^A-Za-z0-9._-]+""")
    private val escaped = Regex("""^%40|%(?:24|25|2A|3F)|%F[0-4](?:%[89AB][0-9A-F]){3}""")
    private val wildcard = Regex("""\*\*|\$\*|\*""")

    /**
     * Maps a concrete MQTT topic to its Zenoh key, or null if it is outside [localPrefix] or not a valid topic. The
     * encoding can make the key too long for Zenoh, see [isShortEnough].
     */
    fun mapToZenohKey(topic: String, localPrefix: String, remotePrefix: String): String? {
        if (!isConcreteTopic(topic)) return null
        return replacePrefix(topic, localPrefix.trim('/'), remotePrefix.trim('/')) { mapLevels(it, ::encodeLevel) }
    }

    /**
     * Maps the key of a received sample to its MQTT topic. Returns null if the key is outside [remotePrefix], has
     * Zenoh wildcards or gives no valid MQTT topic.
     */
    fun mapToMqttTopic(zenohKey: String, localPrefix: String, remotePrefix: String): String? {
        if (zenohKey.contains('*')) return null
        return replacePrefix(zenohKey, remotePrefix.trim('/'), localPrefix.trim('/')) { mapLevels(it, ::decodeLevel) }
            ?.takeIf(::isConcreteTopic)
    }

    /**
     * Whether a topic or key has at most 65,535 bytes, the limit of both MQTT and Zenoh. Zenoh does not report a longer
     * key as an error: its native code aborts the whole process.
     */
    fun isShortEnough(text: String): Boolean =
        // A character of a Java string needs at most three bytes
        text.length <= MAX_BYTES / 3 || text.toByteArray(Charsets.UTF_8).size <= MAX_BYTES

    /**
     * Whether a reply to this query could keep a thread busy for hours or overflow its stack: zenoh-java compares the
     * key of every reply with the query in the way that [ZenohKeyPattern] avoids. Within these limits, which are far
     * above what a useful query needs, it takes some milliseconds at most.
     */
    fun isTooComplex(queryKey: String): Boolean {
        if (!queryKey.contains('*')) return false
        val levels = queryKey.split('/')
        val multiLevelWildcards = levels.count { it == "**" }
        return queryKey.length > 2_000 || multiLevelWildcards > 4 ||
            multiLevelWildcards > 0 && levels.any { level -> level.removeSuffix("$*").count { it == '$' } > 1 }
    }

    /**
     * MQTT filters that find every topic a Zenoh query can match in the message stores. The query may be broader than
     * [remotePrefix], for example `**`. The filters can match more than the query, because MQTT has no equivalent for
     * levels after `**` or for wildcards inside a level, so the topics found must be checked with the query itself.
     */
    fun storeFilters(queryKey: String, localPrefix: String, remotePrefix: String): List<String> {
        val prefixLevels = remotePrefix.trim('/').let { if (it.isEmpty()) emptyList() else it.split('/') }
        // ** can stand for any number of prefix levels, so there can be several remainders
        val remainders = prefixLevels.fold(setOf(queryKey.split('/'))) { queries, level ->
            queries.flatMapTo(linkedSetOf()) { afterLevel(it, level) }
        }
        return minimalFilters(remainders.mapNotNull { storeFilter(it, localPrefix.trim('/')) })
    }

    /** What is left of a query after [level], the next level of a key. */
    private fun afterLevel(query: List<String>, level: String): List<List<String>> {
        val first = query.firstOrNull() ?: return emptyList()
        val rest = query.drop(1)
        return when {
            // ZenohKeyPattern knows the special cases, such as levels starting with @ that wildcards do not match
            first == "**" -> afterLevel(rest, level) + if (ZenohKeyPattern("*").matches(level)) listOf(query) else emptyList()
            ZenohKeyPattern(first).matches(level) -> listOf(rest)
            else -> emptyList()
        }
    }

    private fun storeFilter(query: List<String>, localPrefix: String): String? {
        val end = query.indexOf("**")
        val levels = if (end < 0) query else query.take(end)
        // In a key expression these are ordinary characters, and no MQTT topic contains them
        if (levels.any { it.contains('+') || it.contains('#') }) return null
        val filter = levels.map { if (it.contains('*')) "+" else decodeLevel(it) } + if (end < 0) emptyList() else listOf("#")
        return ((if (localPrefix.isEmpty()) emptyList() else listOf(localPrefix)) + filter).joinToString("/").ifEmpty { null }
    }

    /**
     * Key for the reply of a broker to a query with wildcards: the broker id replaces the first wildcard and _ the
     * others. The key matches the query, as Zenoh requires, and differs between brokers, so Zenoh does not drop a reply
     * as a duplicate. With the id in place of every wildcard, a short query would give a very long key.
     */
    fun replyKey(queryKey: String, brokerId: String): String {
        var isFirst = true
        return wildcard.replace(queryKey) {
            if (isFirst) notPlain.replace(brokerId, ::percentEncode).also { isFirst = false } else "_"
        }
    }

    /** The MQTT filter for the topics that match both filters, or null if there are none. Ignores the rule for `$`. */
    fun intersect(filter: String, other: String): String? {
        val a = filter.split('/')
        val b = other.split('/')
        val result = mutableListOf<String>()
        for (index in 0..maxOf(a.size, b.size)) {
            val left = a.getOrNull(index)
            val right = b.getOrNull(index)
            when {
                // # also matches the level above it
                left == "#" -> return (result + b.drop(index)).joinToString("/")
                right == "#" -> return (result + a.drop(index)).joinToString("/")
                left == null && right == null -> break
                left == null || right == null -> return null
                left == "+" -> result.add(right)
                right == "+" || left == right -> result.add(left)
                else -> return null
            }
        }
        return result.joinToString("/")
    }

    /** Maps a local MQTT filter to a Zenoh key expression, or null if it matches nothing below [localPrefix]. */
    fun subscriptionKey(localFilter: String, localPrefix: String, remotePrefix: String): String? {
        val filter = restrictToPrefix(localFilter, localPrefix) ?: return null
        // What is left below the prefix can be an empty level: the filter data/ with the prefix data
        return replacePrefix(filter, localPrefix.trim('/'), remotePrefix.trim('/'), ::encodeFilter)
    }

    /** Maps an MQTT filter relative to the prefixes to a Zenoh key expression below [prefix]. */
    fun subscriptionKey(prefix: String, mqttFilter: String): String {
        requireValidFilter(mqttFilter)
        val zenohFilter = encodeFilter(mqttFilter)
        val prefixTrimmed = prefix.trim('/')
        return if (prefixTrimmed.isEmpty()) zenohFilter else "$prefixTrimmed/$zenohFilter"
    }

    private fun encodeFilter(mqttFilter: String): String = mapLevels(mqttFilter) { level ->
        when (level) {
            "+" -> "*"
            "#" -> "**"
            else -> encodeLevel(level)
        }
    }

    /**
     * Returns the MQTT filter for the topics that match [filter] and are at or below [localPrefix], or null if there
     * are none. With the prefix `data/zenoh`, both `data/#` and `+/zenoh/#` become `data/zenoh/#`.
     */
    fun restrictToPrefix(filter: String, localPrefix: String): String? {
        requireValidFilter(filter)
        val prefix = localPrefix.trim('/')
        if (prefix.isEmpty()) return filter

        val filterLevels = filter.split('/')
        val prefixLevels = prefix.split('/')
        // MQTT: a wildcard in the first level does not match topics starting with $
        if (prefix.startsWith('$') && filterLevels.first() in setOf("+", "#")) return null

        prefixLevels.forEachIndexed { index, prefixLevel ->
            when (filterLevels.getOrNull(index)) {
                "#" -> return "$prefix/#"
                "+", prefixLevel -> Unit
                else -> return null
            }
        }
        return (prefixLevels + filterLevels.drop(prefixLevels.size)).joinToString("/")
    }

    /** Remove filters whose complete language is already covered by another configured filter. */
    fun minimalFilters(filters: List<String>): List<String> = filters.distinct().filter { candidate ->
        filters.distinct().none { other -> other != candidate && includes(other, candidate) }
    }

    internal fun includes(covering: String, candidate: String): Boolean {
        // MQTT: a wildcard in the first level does not match topics starting with $
        if (candidate.startsWith('$') && (covering.startsWith('+') || covering.startsWith('#'))) return false
        val a = covering.split('/')
        val b = candidate.split('/')
        var index = 0
        while (index < a.size) {
            val coveringLevel = a[index]
            if (coveringLevel == "#") return true
            if (index >= b.size) return false
            val candidateLevel = b[index]
            if (candidateLevel == "#") return false
            if (coveringLevel != "+" && coveringLevel != candidateLevel) return false
            index++
        }
        return index == b.size
    }

    /** Reversible encoding of one topic level. Ordinary levels stay unchanged. */
    internal fun encodeLevel(level: String): String =
        if (level.isEmpty()) EMPTY_LEVEL else toEscape.replace(level, ::percentEncode)

    private fun percentEncode(match: MatchResult): String =
        match.value.toByteArray(Charsets.UTF_8).joinToString("") { "%%%02X".format(it) }

    /** Reverses [encodeLevel]. Anything that is not one of its escapes is ordinary text of a native key. */
    internal fun decodeLevel(level: String): String =
        if (level == EMPTY_LEVEL) "" else escaped.replace(level) { match ->
            val bytes = match.value.split('%').drop(1).map { it.toInt(16).toByte() }.toByteArray()
            String(bytes, Charsets.UTF_8).takeUnless { it.contains('\uFFFD') } ?: match.value
        }

    /**
     * The path relative to [prefix] with its leading slash, empty if it equals the prefix, or null if it is outside.
     * Keeping the slash distinguishes `prefix` from `prefix/`, which are different MQTT topics.
     */
    private fun remainder(path: String, prefix: String): String? = when {
        prefix.isEmpty() -> "/$path"
        path == prefix -> ""
        path.startsWith("$prefix/") -> path.substring(prefix.length)
        else -> null
    }

    private inline fun replacePrefix(path: String, from: String, to: String, convert: (String) -> String): String? {
        val remainder = remainder(path, from) ?: return null
        if (remainder.isEmpty()) return to.ifEmpty { null }
        val converted = convert(remainder.substring(1))
        return if (to.isEmpty()) converted else "$to/$converted"
    }

    private inline fun mapLevels(path: String, crossinline convert: (String) -> String): String =
        path.split('/').joinToString("/") { convert(it) }

    private fun isConcreteTopic(topic: String): Boolean =
        topic.isNotEmpty() && topic.none { it == '+' || it == '#' || it == '\u0000' } && isShortEnough(topic) && isUnicode(topic)

    /** A Java string can contain half of a character, for example from a JSON escape. It has no UTF-8 form. */
    private fun isUnicode(text: String): Boolean = text.none(Char::isSurrogate) || Charsets.UTF_8.newEncoder().canEncode(text)

    /** Throws an [IllegalArgumentException] if [mqttFilter] is no legal topic filter. */
    fun requireValidFilter(mqttFilter: String) {
        require(mqttFilter.isNotEmpty()) { "MQTT topic filter must not be empty" }
        val levels = mqttFilter.split('/')
        levels.forEachIndexed { index, level ->
            require(level != "#" || index == levels.lastIndex) { "MQTT # wildcard must be the final level: $mqttFilter" }
            require(!level.contains('#') || level == "#") { "MQTT # wildcard must occupy a complete level: $mqttFilter" }
            require(!level.contains('+') || level == "+") { "MQTT + wildcard must occupy a complete level: $mqttFilter" }
        }
    }
}
