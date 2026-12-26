plugins {
    id("vespa-relay.kotlin-module")
    // src/testFixtures: what the tests of this module, the relay and the sync build a pipeline from.
    `java-test-fixtures`
}

dependencies {
    api(project(":common"))
    // api: this module's signatures are written in quartz's and the store's types.
    api(libs.quartz)
    api(libs.vespa.eventstore.store)
    implementation(libs.kotlinx.coroutines)
    testFixturesImplementation(libs.kotlinx.coroutines)
}
