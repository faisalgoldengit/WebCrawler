import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension

// The root project has no code of its own. It only declares the plugins (without applying them,
// "apply false") so every module uses the same plugin versions, and holds settings shared by all modules.
plugins {
    alias(libs.plugins.kotlin.jvm) apply false
    alias(libs.plugins.kotlin.serialization) apply false
}

allprojects {
    group = "org.example"
    version = "1.0-SNAPSHOT"

    repositories {
        mavenCentral()
    }
}

subprojects {
    // Configure every module the same way once its Kotlin plugin is applied.
    plugins.withId("org.jetbrains.kotlin.jvm") {
        // Kotlin 2.2.x can emit bytecode up to JVM 24, but your Gradle JDK is Liberica 25.
        // Pin Java AND Kotlin to the same target explicitly so they can never drift apart
        // (that mismatch is what "Inconsistent JVM Target Compatibility" was about).
        extensions.configure<JavaPluginExtension> {
            sourceCompatibility = JavaVersion.VERSION_24
            targetCompatibility = JavaVersion.VERSION_24
        }
        extensions.configure<KotlinJvmProjectExtension> {
            compilerOptions {
                jvmTarget.set(JvmTarget.JVM_24)
            }
        }
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
    }
}
