plugins {
    id("vespa-relay.kotlin-module")
}

dependencies {
    // Deliberately no dependency on :common; that would drag Ktor into every module.
    // api: the routes this module hands out are written in Ktor's types.
    api(libs.ktor.server.core)
    // NIP-98 http auth, for the admin gate on the pulse page. Quartz rather
    // than :common because the dependency can only run one way and Ktor must
    // not reach :common — and because verifying an Authorization header is
    // this module's business, beside the routes it protects.
    implementation(libs.quartz)
    api(libs.ktor.server.netty)
    implementation(libs.ktor.server.cors)
    implementation(libs.ktor.server.compression)
    api(libs.kotlinx.serialization.json)
    testImplementation(libs.ktor.server.test.host)
}

/**
 * The browser code's own suite, in plain node; `src/test/js/run.mjs` runs every
 * `*.test.mjs` beside it. Fails rather than skips when node is missing, so the build cannot go
 * green over 14,000 untested lines.
 */
val jsTest =
    tasks.register<Exec>("jsTest") {
        group = "verification"
        description = "The web UI's own tests, in plain node."
        workingDir = projectDir
        commandLine("node", "src/test/js/run.mjs")
        inputs.dir(layout.projectDirectory.dir("src/test/js"))
        inputs.dir(layout.projectDirectory.dir("src/main/resources"))
        outputs.upToDateWhen { false }
    }

/** The linter and the type checker at the versions package-lock.json pins; the suite above needs neither. */
val jsTools =
    tasks.register<Exec>("jsTools") {
        group = "verification"
        description = "Installs the pinned JavaScript linter and type checker."
        workingDir = projectDir
        commandLine("npm", "ci", "--ignore-scripts", "--no-audit", "--no-fund")
        inputs.files("package.json", "package-lock.json")
        outputs.file("node_modules/.package-lock.json")
    }

val jsLint =
    tasks.register<Exec>("jsLint") {
        group = "verification"
        description = "ESLint over the browser code and its suite: undefined and unused names."
        dependsOn(jsTools)
        workingDir = projectDir
        commandLine("npm", "run", "--silent", "lint")
    }

val jsTypes =
    tasks.register<Exec>("jsTypes") {
        group = "verification"
        description = "tsc over the browser code, unstrict: fields and calls that do not exist."
        dependsOn(jsTools)
        workingDir = projectDir
        commandLine("npm", "run", "--silent", "types")
    }

// On `check`, so `build`, the pre-push hook and CI all run them.
tasks.named("check") { dependsOn(jsTest, jsLint, jsTypes) }
