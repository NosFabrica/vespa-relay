plugins {
    id("vespa-relay.kotlin-module")
    application
}

dependencies {
    // implementation, not api: this module is a process, nothing compiles against it.
    implementation(project(":common"))
    implementation(project(":ingest"))
    implementation(project(":peers"))
    implementation(project(":web"))
    implementation(libs.quartz)
    implementation(libs.vespa.eventstore.store)
    implementation(libs.kotlinx.coroutines)
    implementation(libs.kotlinx.serialization.json)
    implementation(libs.okhttp)
    implementation(libs.typesafe.config)
    testImplementation(testFixtures(project(":ingest")))
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.kotlinx.serialization.json)
    testImplementation(libs.ktor.server.test.host)
}

application {
    // Netty loads its native libraries itself; JDK 24+ warns at every boot unless native access is granted.
    // An OutOfMemoryError ends the process, which compose restarts, instead of leaving it half-alive.
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED", "-XX:+ExitOnOutOfMemoryError")
    mainClass = "com.nosfabrica.vespa.relay.SyncMainKt"
    applicationName = "vespa-sync"
}

tasks.probe {
    // ProbeSwitchesAreForwardedTest checks this list; it runs under `:common:archTest`.
    forwardProbeSwitches(
        "abortCensusMinutes",
        "abortCensusNsec",
        "abortCensusUrls",
        "enforceLocalRelay",
        "enforceProbe",
        "enforceProviderRelay",
        "fleetAdvance",
        "fleetChaos",
        "fleetConnectMinutes",
        "fleetDirect",
        "fleetDnsConcurrency",
        "fleetPingSeconds",
        "fleetProbe",
        "fleetSinceSeconds",
        "fleetSockets",
        "fleetThreads",
        "fleetUrls",
        "negBench",
        "negBenchMode",
        "negBenchPath",
        "negBenchRepeat",
        "negBenchTarget",
        "negBenchUrl",
        "negBenchVespa",
        "pagesProbe",
        "pagesUrl",
        "prodScaleDir",
        "prodScaleProbe",
        "reachNoAuth",
        "reachNsec",
        "reachUrls",
        "realRelayProbe",
        "relayReachProbe",
        "seed10040",
        "seed10040Url",
        "unpageableLegs",
        "unpageableProbe",
        "visitPoolProbe",
    )
    forwardProbeEnv("WIDTH_RESCUE_VESPA")
}
