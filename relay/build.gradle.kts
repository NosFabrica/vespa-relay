plugins {
    id("vespa-relay.kotlin-module")
    application
}

dependencies {
    // implementation, not api: this module is a process, nothing compiles against it.
    implementation(project(":common"))
    implementation(project(":web"))
    // The relay's publishes take the path the mirror's downloads take. Never :peers: this process dials nobody.
    implementation(project(":ingest"))
    implementation(libs.quartz)
    implementation(libs.vespa.eventstore.store)
    implementation(libs.kotlinx.coroutines)
    implementation(libs.kotlinx.serialization.json)
    implementation(libs.ktor.server.core)
    implementation(libs.ktor.server.cors)
    implementation(libs.ktor.server.compression)
    implementation(libs.ktor.server.netty)
    // The sync's writer and ban-ledger poller, run against this relay's own server.
    testImplementation(project(":peers"))
    testImplementation(testFixtures(project(":ingest")))
    testImplementation(libs.kotlinx.serialization.json)
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.ktor.server.test.host)
    // McpMetadataTest: server.json against the MCP Registry's schema, the server card against the extension's.
    testImplementation(libs.json.schema.validator)
}

application {
    // Netty loads its native libraries itself; JDK 24+ warns at every boot unless native access is granted.
    // An OutOfMemoryError ends the process, which compose restarts, instead of leaving it half-alive.
    applicationDefaultJvmArgs = listOf("--enable-native-access=ALL-UNNAMED", "-XX:+ExitOnOutOfMemoryError")
    mainClass = "com.nosfabrica.vespa.relay.RelayMainKt"
    applicationName = "vespa-relay"
}

// The operator's commands, beside the relay in its container: a heap of their own, or JAVA_TOOL_OPTIONS sizes them like the relay's.
fun operatorCommand(
    name: String,
    main: String,
) = tasks.register<CreateStartScripts>("${name}Scripts") {
    applicationName = name
    mainClass = "com.nosfabrica.vespa.relay.maintenance.$main"
    outputDir =
        layout.buildDirectory
            .dir("${name}Scripts")
            .get()
            .asFile
    classpath = tasks.startScripts.get().classpath
    defaultJvmOpts = listOf("--enable-native-access=ALL-UNNAMED", "-Xms32m", "-Xmx256m")
}

val operatorCommands =
    listOf(
        operatorCommand("vespa-compaction", "CompactionMainKt"),
        operatorCommand("vespa-address-keys", "AddressKeysMainKt"),
    )

distributions.main {
    contents {
        for (command in operatorCommands) from(command) { into("bin") }
    }
}

// The NIP-11 `version` field reads this generated resource.
val generatedVersionDir = layout.buildDirectory.dir("generated/version")
val generateVersionProperties =
    tasks.register("generateVersionProperties") {
        val version = libs.versions.app.get()
        val outFile = generatedVersionDir.map { it.file("relay-version.properties") }
        inputs.property("version", version)
        outputs.file(outFile)
        doLast {
            outFile.get().asFile.apply {
                parentFile.mkdirs()
                writeText("version=$version\n")
            }
        }
    }

sourceSets.main {
    resources.srcDir(generatedVersionDir)
}

tasks.named<ProcessResources>("processResources") {
    dependsOn(generateVersionProperties)
    // The MCP Registry entry at the repository root is what the Relay MCP says about itself (McpMetadata).
    from(rootProject.file("server.json")) { into("mcp") }
}

tasks.test {
    // ComposePassesEnvTest reads these two files, which live outside every
    // source set. Undeclared, Gradle calls this task up to date after either
    // changes and the check silently stops running — which is the same class of
    // silence the test itself exists to catch.
    inputs
        .files(rootProject.file(".env.example"), rootProject.file("docker-compose.yml"))
        .withPropertyName("deploymentDescriptors")
        .withPathSensitivity(PathSensitivity.RELATIVE)
    // McpMetadataTest reads these: the registry entry is copied into the jar, and the image must not leave it out.
    inputs
        .files(rootProject.file("server.json"), rootProject.file(".dockerignore"), rootProject.file("Dockerfile"))
        .withPropertyName("mcpRegistryEntry")
        .withPathSensitivity(PathSensitivity.RELATIVE)
    // SearchBoxParityTest reads the search language's fixture, which query.js's own suite writes in :web.
    inputs
        .file(rootProject.file("web/src/test/js/fixtures/query-parity.json"))
        .withPropertyName("searchLanguageFixture")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}

tasks.probe {
    // ProbeSwitchesAreForwardedTest checks this list; it runs under `:common:archTest`.
    forwardProbeSwitches(
        "deepRerankBench",
        "deepRerankDepths",
        "deepRerankKinds",
        "deepRerankLimit",
        "deepRerankObserver",
        "deepRerankReps",
        "deepRerankService",
        "deepRerankWord",
        "deflateBench",
        "itAddressKeys",
        "itCompaction",
        "itCompactionScale",
        "itCorpus",
        "itRelay",
        "itVespa",
        "mcpLiveClientSlots",
        "mcpLiveDeep",
        "mcpLiveKind",
        "mcpLiveObserver",
        "mcpLiveUrl",
        "mcpLiveVespa",
        "mcpLiveWord",
        "searchExpansionBench",
    )
}
