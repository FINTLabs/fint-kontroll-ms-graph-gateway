import java.util.Properties

plugins {
    id("org.springframework.boot") version "4.2.1"
    id("io.spring.dependency-management") version "1.1.7"
    id("org.jlleitschuh.gradle.ktlint") version "15.0.1"

    kotlin("jvm") version "2.5.0"
    kotlin("plugin.spring") version "2.5.0"
    kotlin("plugin.jpa") version "2.5.0"
}

group = "no.novari"
version = "0.0.1-SNAPSHOT"
extra["netty.version"] = "4.2.21.Final"
extra["jackson-bom.version"] = "3.3.1"

kotlin {
    jvmToolchain(25)
}

repositories {
    mavenLocal()
    maven("https://repo.fintlabs.no/releases")
    mavenCentral()
}

dependencies {
    // Spring Boot
    implementation("org.springframework.boot:spring-boot-starter")
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-data-jpa")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.apache.tomcat.embed:tomcat-embed-core:11.0.30")
    implementation("org.springframework:spring-context-support")
    implementation("no.fintlabs:fint-kontroll-auth:2.0.0")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    implementation("org.springframework.boot:spring-boot-starter-security-oauth2-resource-server")
    implementation("org.apache.httpcomponents.core5:httpcore5-h2:5.5.1")
    implementation("org.apache.commons:commons-lang3:3.22.0")
    implementation("org.apache.commons:commons-compress:1.28.0")
    implementation("org.apache.logging.log4j:log4j-api:2.26.1")
    implementation("tools.jackson.core:jackson-databind")
    implementation("com.fasterxml.jackson.core:jackson-databind")
    implementation("com.fasterxml.jackson.core:jackson-annotations:2.23")
    implementation("io.opentelemetry:opentelemetry-api:1.69.1")

    // Kotlin
    implementation("org.jetbrains.kotlin:kotlin-reflect")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-jdk8")

    // Database (Postgres)
    implementation("org.postgresql:postgresql")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    implementation("org.flywaydb:flyway-database-postgresql")

    // Kafka
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("no.novari:kafka:6.0.0")
    implementation("at.yawk.lz4:lz4-java:1.16.0")

    // Microsoft Graph SDK (Java)
    implementation("com.microsoft.graph:microsoft-graph:6.76.0")
    implementation("com.azure:azure-identity:1.19.1")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test")
    testImplementation("io.mockk:mockk:1.14.13")
    testImplementation("org.jetbrains.kotlin:kotlin-reflect")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-kafka")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testImplementation("org.wiremock:wiremock:3.13.3")
}

val bootRun = tasks.named<org.springframework.boot.gradle.tasks.run.BootRun>("bootRun")

tasks.register<org.springframework.boot.gradle.tasks.run.BootRun>("bootRunDev") {
    group = "application"
    description = "Runs the application with the dev Spring profile"
    mainClass.set(bootRun.flatMap { it.mainClass })
    classpath = sourceSets.main.get().runtimeClasspath
    args("--spring.profiles.active=dev")

    val localEnvironmentFile = layout.projectDirectory.file("bootRunDev.local.properties").asFile
    doFirst {
        if (localEnvironmentFile.isFile) {
            val localEnvironment = Properties()
            localEnvironmentFile.reader(Charsets.UTF_8).use { localEnvironment.load(it) }
            val run = this as JavaExec
            val defaults =
                localEnvironment
                    .stringPropertyNames()
                    .filterNot { it in run.environment }
                    .associateWith { localEnvironment.getProperty(it) }
            run.environment(defaults)
        }
    }
}

tasks.named<Test>("test") {
    useJUnitPlatform {
        excludeTags("manual")
    }
    jvmArgs("-XX:+EnableDynamicAgentLoading", "--sun-misc-unsafe-memory-access=allow")
}
tasks.register<Test>("integrationTests") {
    description = "Runs tests tagged as manual"
    group = "verification"
    maxHeapSize = "2g"
    val testSourceSet = sourceSets.test.get()

    useJUnitPlatform {
        includeTags("manual")
    }

    testClassesDirs = testSourceSet.output.classesDirs
    classpath = testSourceSet.runtimeClasspath
}

ktlint {
    version.set("1.8.0")
    verbose.set(true)
    outputToConsole.set(true)
    reporters {
        reporter(org.jlleitschuh.gradle.ktlint.reporter.ReporterType.HTML)
    }
}

configurations.named("ktlint") {
    resolutionStrategy.eachDependency {
        if (requested.group == "org.jetbrains.kotlin") {
            useVersion("2.2.21")
            because("ktlint 1.8.0 is built against Kotlin 2.2.21")
        }
    }
}
