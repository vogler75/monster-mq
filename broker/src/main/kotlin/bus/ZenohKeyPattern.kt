package at.rocworks.bus

/**
 * A Zenoh key expression to compare with concrete keys.
 *
 * `KeyExpr.intersects` is not used for this, because its time doubles with every wildcard and its recursion can
 * overflow the stack for keys with many levels. Anyone who can send a query could stop the broker with it. Here the
 * time is at most proportional to the product of both lengths.
 */
internal class ZenohKeyPattern(expression: String) {

    private class Level(private val text: String) {
        val isAnyNumber = text == "**"
        private val isAny = text == "*"
        // The texts around the wildcards
        private val parts = text.split("$*")

        fun matches(level: String): Boolean {
            if (parts.size == 1 && !isAny) return level == text
            if (level.startsWith(VERBATIM)) return false
            if (isAny) return true
            if (!level.startsWith(parts.first())) return false
            var position = parts.first().length
            for (index in 1 until parts.lastIndex) {
                val found = level.indexOf(parts[index], position)
                if (found < 0) return false
                position = found + parts[index].length
            }
            return level.length - position >= parts.last().length && level.endsWith(parts.last())
        }
    }

    private val pattern = expression.split('/').map(::Level)

    fun matches(key: String): Boolean {
        val levels = key.split('/')
        var next = 0
        var index = 0
        // Where to go on if a level does not match: after the last **, which then takes one more level
        var afterLastAny = -1
        var resumeIndex = 0
        while (index < levels.size) {
            val level = pattern.getOrNull(next)
            when {
                level != null && level.isAnyNumber -> {
                    afterLastAny = ++next
                    resumeIndex = index
                }
                level != null && level.matches(levels[index]) -> {
                    next++
                    index++
                }
                afterLastAny >= 0 && !levels[resumeIndex].startsWith(VERBATIM) -> {
                    next = afterLastAny
                    index = ++resumeIndex
                }
                else -> return false
            }
        }
        return (next until pattern.size).all { pattern[it].isAnyNumber }
    }

    private companion object {
        /** Wildcards do not match levels that start with this character. */
        const val VERBATIM = '@'
    }
}
