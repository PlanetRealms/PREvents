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
    implementation("com.rabbitmq:amqp-client:5.34.0")
    implementation("com.google.code.gson:gson:2.14.0")
    implementation("org.jetbrains:annotations:26.1.0")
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