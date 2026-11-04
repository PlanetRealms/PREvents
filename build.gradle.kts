plugins {
    id("java")
    id("io.freefair.lombok") version "9.5.0"
    `maven-publish`
    `java-library`
}

group = "com.planetrealms"
version = "0.1-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    api("com.rabbitmq:amqp-client:5.34.0")
    api("com.google.code.gson:gson:2.14.0")
    api("org.jetbrains:annotations:26.1.0")

    testImplementation("org.junit.jupiter:junit-jupiter:5.12.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.12.2")
    testImplementation("org.mockito:mockito-core:5.18.0")
}

tasks.test {
    useJUnitPlatform()
}

publishing {
    publications {
        create<MavenPublication>("maven") {
            from(components["java"])
        }
    }
}