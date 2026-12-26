plugins {
    id("vespa-relay.kotlin-module")
}

dependencies {
    api(project(":common"))
    // api: this module's signatures are written in quartz's and the store's types.
    api(libs.quartz)
    api(libs.vespa.eventstore.store)
    implementation(libs.kotlinx.coroutines)
}
