plugins {
    id("java")
    id("com.planetrealms.java-conventions") version "1.2.1"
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
