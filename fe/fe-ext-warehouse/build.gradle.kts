// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

plugins {
    java
    checkstyle
}

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
}

dependencies {
    implementation(project(":fe-core"))
    implementation(project(":fe-parser"))
    implementation(project(":fe-spi"))
    implementation(project(":fe-type"))
    implementation(project(":fe-utils"))

    implementation("com.google.code.gson:gson")
    implementation("com.google.guava:guava")
    implementation("com.starrocks:starmanager")
    implementation("org.apache.logging.log4j:log4j-api")
    implementation("org.apache.thrift:libthrift") {
        exclude(group = "org.apache.tomcat.embed", module = "tomcat-embed-core")
        exclude(group = "org.apache.tomcat", module = "tomcat-annotations-api")
    }

    testImplementation("com.starrocks:starclient")
    testImplementation("org.apache.commons:commons-pool2")
    testImplementation("org.apache.logging.log4j:log4j-core")
    testImplementation("org.junit.jupiter:junit-jupiter")
    // Keep in step with mockito.version and bytebuddy.version in fe/pom.xml and fe-core/build.gradle.kts.
    testImplementation("org.mockito:mockito-core:5.23.0")
    testImplementation("net.bytebuddy:byte-buddy:1.17.7")
    testImplementation("net.bytebuddy:byte-buddy-agent:1.17.7")
    testImplementation("org.assertj:assertj-core:3.27.7")
    testImplementation("com.github.hazendaz.jmockit:jmockit")
}

tasks.test {
    useJUnitPlatform()
    // Match Maven surefire <reuseForks>false</reuseForks> so each test class gets a fresh JVM
    // before GsonUtils.GSON initializes.
    forkEvery = 1
    maxHeapSize = "2048m"

    systemProperty("starrocks.home", project.ext["starrocks.home"] as String)
    systemProperty("java.security.manager", "allow")

    val jmockitPath = configurations.testCompileClasspath.get().find { it.name.contains("jmockit") }?.absolutePath
    val mockitoPath = configurations.testCompileClasspath.get().find { it.name.startsWith("mockito-core") }?.absolutePath
    val agentArgs = mutableListOf(
        "-Djdk.attach.allowAttachSelf",
        "-Duser.timezone=Asia/Shanghai",
        "--add-opens", "java.base/java.lang=ALL-UNNAMED",
        "--add-opens", "java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens", "java.base/java.lang.invoke=ALL-UNNAMED",
        "--add-opens", "java.base/java.io=ALL-UNNAMED",
        "--add-opens", "java.base/java.math=ALL-UNNAMED",
        "--add-opens", "java.base/java.net=ALL-UNNAMED",
        "--add-opens", "java.base/java.nio=ALL-UNNAMED",
        "--add-opens", "java.base/java.text=ALL-UNNAMED",
        "--add-opens", "java.base/java.time=ALL-UNNAMED",
        "--add-opens", "java.base/java.util=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.stream=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.regex=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.concurrent=ALL-UNNAMED",
        "--add-opens", "java.base/java.util.concurrent.atomic=ALL-UNNAMED",
        "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens", "java.base/sun.security.ssl=ALL-UNNAMED",
        "--add-opens", "java.base/sun.security.x509=ALL-UNNAMED",
        "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
        "--add-opens", "java.management/sun.management=ALL-UNNAMED",
    )
    if (jmockitPath != null) {
        agentArgs.add("-javaagent:${jmockitPath}")
    }
    if (mockitoPath != null) {
        agentArgs.add("-javaagent:${mockitoPath}")
    }
    jvmArgs(agentArgs)
}

checkstyle {
    toolVersion = project.ext["puppycrawl.version"].toString()
    configFile = rootProject.file("checkstyle.xml")
}

tasks.withType<Checkstyle>().configureEach {
    ignoreFailures = false
    classpath = files()
}

tasks.register("checkstyle") {
    dependsOn("checkstyleMain", "checkstyleTest")
    description = "Run Checkstyle analysis for both main and test classes"
    group = "verification"
}

tasks.compileJava {
    dependsOn("checkstyleMain")
}

tasks.named<JavaCompile>("compileTestJava") {
    dependsOn("checkstyleTest")
}
