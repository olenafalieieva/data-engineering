package org.replog.node

// Master's view of a secondary: Healthy -> Suspected on the first failure, -> Unhealthy after repeated failures
sealed trait HealthStatus

object HealthStatus {
  case object Healthy extends HealthStatus
  case object Suspected extends HealthStatus
  case object Unhealthy extends HealthStatus
}
