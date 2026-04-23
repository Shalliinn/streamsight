name := "streamsight-processor"
version := "1.0.0"
scalaVersion := "2.13.12"

libraryDependencies ++= Seq(
  "org.apache.kafka" %% "kafka-streams-scala" % "3.6.0",
  "io.circe" %% "circe-core"           % "0.14.6",
  "io.circe" %% "circe-generic"        % "0.14.6",
  "io.circe" %% "circe-parser"         % "0.14.6",
  "ch.qos.logback" % "logback-classic" % "1.4.14",
  "org.slf4j"      % "slf4j-api"       % "2.0.9",
  "org.scalatest" %% "scalatest"       % "3.2.17" % Test
)

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case "reference.conf"              => MergeStrategy.concat
  case _                             => MergeStrategy.first
}

mainClass := Some("EventStreamProcessor")
