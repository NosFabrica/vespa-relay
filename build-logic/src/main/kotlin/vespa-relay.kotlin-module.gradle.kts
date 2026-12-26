// What every module of this repo is: Kotlin on JVM 25, tested on JUnit, on our quartz pin.
plugins {
    id("org.jetbrains.kotlin.jvm")
}

val libs = the<VersionCatalogsExtension>().named("libs")

// Quartz is a release through Magpie (com.vitorpamplona.quartz). Forced, so no transitive request
// can move it; and JitPack's coordinates for it (com.github.vitorpamplona.quartz, what a store
// pinned to a quartz commit names) are SUBSTITUTED by it. They are a different group, so without
// the substitution the graph would hold both modules — two copies of every quartz class, which no
// version conflict resolution notices — rather than one quartz.
configurations.all {
    resolutionStrategy {
        val quartz = libs.findLibrary("quartz").get().get()
        force(quartz)
        dependencySubstitution {
            for (artifact in listOf("quartz", "quartz-jvm")) {
                substitute(module("com.github.vitorpamplona.quartz:$artifact"))
                    .using(module("com.vitorpamplona.quartz:$artifact:${quartz.version}"))
                    .because("quartz comes from Magpie; JitPack's group is the same library")
            }
        }
    }
}

dependencies {
    "testImplementation"(kotlin("test"))
}

kotlin {
    jvmToolchain(25)
    // Warnings are errors, main and test alike; -PwarningsAsErrors=false switches it off locally.
    compilerOptions {
        allWarningsAsErrors.set(
            providers.gradleProperty("warningsAsErrors").map { it.toBoolean() }.orElse(true),
        )
    }
}

// `src/probe`: the probes, benches and integration runs that need a switch, a corpus or a live service.
// `check` compiles them and only `./gradlew :<module>:probe --tests '…'` runs them.
if (layout.projectDirectory.dir("src/probe").asFile.isDirectory) {
    val main = sourceSets["main"]
    val test = sourceSets["test"]
    val probe =
        sourceSets.create("probe") {
            compileClasspath += main.output + test.output
            runtimeClasspath += main.output + test.output
        }
    configurations[probe.implementationConfigurationName].extendsFrom(configurations[test.implementationConfigurationName])
    configurations[probe.runtimeOnlyConfigurationName].extendsFrom(configurations[test.runtimeOnlyConfigurationName])
    // A probe reaches the internals and the fixtures a test of its module does.
    kotlin.target.compilations.named("probe") {
        associateWith(kotlin.target.compilations["main"])
        associateWith(kotlin.target.compilations["test"])
    }
    tasks.register<Test>("probe") {
        group = "verification"
        description = "Runs the probes and benches picked with --tests; one without its switch says so and is skipped."
        testClassesDirs = probe.output.classesDirs
        classpath = probe.runtimeClasspath
        // What a probe measures is no input Gradle can see, so no earlier run stands for this one.
        doNotTrackState("a probe measures something outside the build")
        reportSkippedProbes()
    }
    tasks.named("check") { dependsOn(probe.classesTaskName) }
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    // The benches need a few GB of heap; unit tests must not. Opt in with -PtestHeap=6g.
    providers.gradleProperty("testHeap").orNull?.let { maxHeapSize = it }
    // A failure prints its assertion message and stack, not just the exception's class and the
    // line Kotlin maps a lambda to: CI keeps no test report, so the console is all a flake leaves.
    testLogging {
        events(org.gradle.api.tasks.testing.logging.TestLogEvent.FAILED)
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}
