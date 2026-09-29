pluginManagement {
    repositories {
        maven {
            name = "PlanetRealmsPackages"
            url = uri("https://maven.pkg.github.com/PlanetRealms/PRJavaConventions")
            credentials {
                username = providers.gradleProperty("gpr.user")
                    .orElse(providers.environmentVariable("GITHUB_ACTOR"))
                    .orNull
                password = providers.gradleProperty("gpr.key")
                    .orElse(providers.environmentVariable("GITHUB_TOKEN"))
                    .orNull
            }
        }
        gradlePluginPortal()
        mavenCentral()
    }

    resolutionStrategy {
        eachPlugin {
            if (requested.id.id == "com.planetrealms.java-conventions")
                useModule("com.planetrealms:pr-java-conventions:${requested.version}")
        }
    }
}

rootProject.name = "PREvents"
