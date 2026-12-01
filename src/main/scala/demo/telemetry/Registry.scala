package demo.telemetry

import demo.telemetry.core.TelemetryJob
import demo.telemetry.jobs._

object Registry {
  val jobs: Seq[TelemetryJob] = Seq(
    M01OtaCampaignStatus,
    R01OtaFailureReasons, R02ChargeEnergyBySession, R03ChargerTypeNormalization, R04ChargeDuration,
    R05Battery12vRollups, R06TripDistance, R07TirePressureUnits, R08DiagnosticSeverity,
    R09ConnectivityHeartbeats, R10SoftwareVersionInventory,
    H01OtaAttemptReconciliation, H02BatteryHealthThreshold, H03DiagnosticSuppression, H04ColdChargeAlerts,
    H05MaintenanceInterval, H06BatteryWarrantyUtilization, H07CoarseRegionAggregation, H08FleetCohortRouting,
    H09DiagnosticPayloadTranslation, H10HistoricalDeliveryReconciliation
  )
  def byId(id: String): TelemetryJob = jobs.find(_.id == id).getOrElse(sys.error(s"unknown job $id"))
}
