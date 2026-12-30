plugins {
  // Apply the application plugin to add support for building a CLI application in Java.
  id("application")
  alias(libs.plugins.spotless)
  id("substrait.java-conventions")
}

repositories { mavenCentral() }

dependencies {
  implementation(project(":isthmus"))
  implementation(libs.calcite.core)
  implementation(libs.calcite.server)
  constraints {
    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.11")
    implementation("com.fasterxml.jackson.core:jackson-core:2.18.11")
  }
}

application { mainClass = "io.substrait.examples.IsthmusAppExamples" }

tasks.named<Test>("test") { useJUnitPlatform() }

java { toolchain { languageVersion.set(JavaLanguageVersion.of(17)) } }
