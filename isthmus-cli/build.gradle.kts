import java.nio.charset.StandardCharsets

plugins {
  id("idea")
  id("eclipse")
  id("application")
  alias(libs.plugins.graal)
  alias(libs.plugins.spotless)
  id("substrait.java-conventions")
}

java {
  toolchain { languageVersion.set(JavaLanguageVersion.of(17)) }
  withJavadocJar()
  withSourcesJar()
}

configurations { runtimeClasspath { resolutionStrategy.activateDependencyLocking() } }

dependencies {
  implementation(project(":core"))
  implementation(project(":isthmus"))
  testImplementation(platform(libs.junit.bom))
  testImplementation(libs.junit.jupiter)
  testRuntimeOnly(libs.junit.platform.launcher)
  implementation(libs.classgraph)
  implementation(libs.guava)
  compileOnly(libs.graal.sdk)
  // Only to name the parser class the native image must keep reflectively callable; :isthmus
  // brings it along at runtime.
  compileOnly(libs.calcite.server) {
    exclude(group = "commons-lang", module = "commons-lang")
      .because(
        "calcite-core brings in commons-lang:commons-lang:2.4 which has a security vulnerability"
      )
  }
  implementation(libs.picocli)
  annotationProcessor(libs.picocli.codegen)
  implementation(libs.protobuf.java.util) {
    exclude("com.google.guava", "guava")
      .because("Brings in Guava for Android, which we don't want (and breaks multimaps).")
  }
  annotationProcessor(libs.immutables.value)
  implementation(libs.immutables.annotations)
  testImplementation(libs.calcite.plus) {
    exclude(group = "commons-lang", module = "commons-lang")
      .because(
        "calcite-core brings in commons-lang:commons-lang:2.4 which has a security vulnerability"
      )
  }
  runtimeOnly(libs.slf4j.jdk14)
  constraints {
    implementation("com.fasterxml.jackson.core:jackson-core:2.18.11")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.11")
  }
}

sourceSets { main { java.srcDir("build/generated/sources/version/") } }

application { mainClass.set("io.substrait.isthmus.cli.IsthmusEntryPoint") }

graalvmNative {
  binaries {
    toolchainDetection.set(false)

    all { verbose.set(true) }

    named("main") {
      imageName.set("isthmus")
      fallback.set(false)
      // Resource inclusion and dynamic-proxy configuration are declared in
      // src/main/resources/META-INF/native-image/.../reachability-metadata.json.
      buildArgs.add("-H:+ReportExceptionStackTraces")
      buildArgs.add("--features=io.substrait.isthmus.cli.RegisterAtRuntime")
      // ClassGraph registers this FileSystemProvider via META-INF/services. RegisterAtRuntime
      // scans with ClassGraph inside the image builder, which leaves the provider in the JDK's
      // cached list of installed providers, and so in the image heap.
      buildArgs.add("--initialize-at-build-time=io.github.classgraph.vfs.VfsFileSystemProvider")
      // Removed due to https://github.com/oracle/graal/issues/13316
      // buildArgs.add("--future-defaults=all")
      jvmArgs.add("--sun-misc-unsafe-memory-access=allow")
    }
  }
}

tasks.register("writeIsthmusVersion") {
  val version = project.version
  doLast {
    val isthmusVersionClass =
      layout.buildDirectory
        .file("generated/sources/version/io/substrait/isthmus/cli/IsthmusCliVersion.java")
        .get()
        .getAsFile()
    isthmusVersionClass.getParentFile().mkdirs()

    isthmusVersionClass.printWriter(StandardCharsets.UTF_8).use {
      it.println("package io.substrait.isthmus.cli;\n")
      it.println("import io.substrait.SubstraitVersion;")
      it.println("import picocli.CommandLine.IVersionProvider;\n")
      it.println("public class IsthmusCliVersion implements IVersionProvider {")
      it.println("  public String[] getVersion() throws Exception {")
      it.println("    return new String[] {")
      it.println("        \"\${COMMAND-NAME} version " + version + "\",")
      it.println("        \"Substrait version \" + SubstraitVersion.VERSION,")
      it.println("};")
      it.println("  }")
      it.println("}")
    }
  }
}

tasks.named<JavaCompile>("compileJava") {
  dependsOn("writeIsthmusVersion")
  // picocli-codegen emits an empty (`[]`) proxy-config.json because isthmus uses class-based
  // @Command annotations and needs no JDK dynamic proxies. Its mere presence makes GraalVM emit a
  // warning, so delete it after compile. reflect-config.json / resource-config.json (the real
  // picocli metadata) are left untouched.
  doLast {
    destinationDirectory
      .file("META-INF/native-image/picocli-generated/proxy-config.json")
      .get()
      .asFile
      .delete()
  }
}

tasks.named<Javadoc>("javadoc") {
  description = "Generate Javadoc for main source files (excludes generated)."

  val isthmusVersionClass = layout.buildDirectory.file("generated/sources").get().getAsFile()
  exclude { spec -> spec.file.toPath().startsWith(isthmusVersionClass.toPath()) }
  options {
    require(this is StandardJavadocDocletOptions)
    addBooleanOption("Xdoclint:all", true)
    addBooleanOption("Xwerror", true)
  }
}

// workaround for Eclipse/VS Code bug handling annotationProcessor sources
// https://github.com/redhat-developer/vscode-java/issues/2981
eclipse {
  classpath {
    containers("org.eclipse.buildship.core.gradleclasspathcontainer")
    file.whenMerged {
      if (this is org.gradle.plugins.ide.eclipse.model.Classpath) {
        entries.add(
          org.gradle.plugins.ide.eclipse.model.SourceFolder(
            "build/generated/sources/annotationProcessor/java/main",
            null,
          )
        )
      }
    }
  }
}
