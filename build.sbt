ThisBuild / scalaVersion := "2.13.16"
ThisBuild / organization := "org.replog"
ThisBuild / version      := "1.0-SNAPSHOT"

lazy val root = (project in file("."))
  .enablePlugins(JavaAppPackaging)
  .settings(
    name := "replicated-log",

    libraryDependencies ++= Seq(
      "com.lihaoyi" %% "upickle" % "3.3.1",
      "com.lihaoyi" %% "ujson" % "3.3.1",

      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),

    Compile / mainClass := Some("org.replog.MasterApplication"),

    // Fork the tests so the FINE-level logging config applies, and print test output to the console
    Test / fork := true,
    Test / javaOptions += s"-Djava.util.logging.config.file=${(baseDirectory.value / "src/test/resources/logging.properties").getAbsolutePath}"
  )
