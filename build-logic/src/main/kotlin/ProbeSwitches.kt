import org.gradle.api.tasks.testing.Test
import org.gradle.api.tasks.testing.TestDescriptor
import org.gradle.api.tasks.testing.TestListener
import org.gradle.api.tasks.testing.TestResult

/**
 * Hands each named `-D` switch on the Gradle command line to the forked test JVM, which does not
 * inherit them; a probe missing its switch skips itself. ProbeSwitchesAreForwardedTest checks the list.
 */
fun Test.forwardProbeSwitches(vararg names: String) {
    names.forEach { name -> System.getProperty(name)?.let { systemProperty(name, it) } }
}

/** The same for environment variables, which a reused daemon would otherwise keep from the test JVM. */
fun Test.forwardProbeEnv(vararg names: String) {
    names.forEach { name -> System.getenv(name)?.let { environment(name, it) } }
}

/** Prints why a probe skipped itself, which names the switch it wants; Gradle's own event says only SKIPPED. */
fun Test.reportSkippedProbes() {
    addTestListener(
        object : TestListener {
            override fun beforeSuite(suite: TestDescriptor) = Unit

            override fun afterSuite(
                suite: TestDescriptor,
                result: TestResult,
            ) = Unit

            override fun beforeTest(probe: TestDescriptor) = Unit

            override fun afterTest(
                probe: TestDescriptor,
                result: TestResult,
            ) {
                result.assumptionFailure?.let { logger.lifecycle("[skip] ${probe.className?.substringAfterLast('.')}: ${it.details.message}") }
            }
        },
    )
}
