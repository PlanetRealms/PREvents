plugins {
    id("java")
    id("io.freefair.lombok") version "8.4"
    `maven-publish`
    `java-library`
}

group = "com.planetrealms"
version = "0.1-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    api("com.rabbitmq:amqp-client:5.25.0")
    implementation("com.google.code.gson:gson:2.13.1")
    implementation("org.jetbrains:annotations:26.0.2")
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