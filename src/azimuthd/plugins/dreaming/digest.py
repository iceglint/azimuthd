from azimuthd.core.events.bus.sdk import DREAM_RUN_COMPLETED, DREAM_RUN_FAILED, DREAM_RUN_SKIPPED


class DigestPublisher:
    types = {
        "completed": DREAM_RUN_COMPLETED,
        "failed": DREAM_RUN_FAILED,
        "skipped": DREAM_RUN_SKIPPED,
    }

    @staticmethod
    def format(report):
        return (
            f"Dream {report['job_id']}: {report['status']} "
            f"({report.get('reason') or report['status']}); {report['count']} changed item(s), "
            f"{report['elapsed_seconds']:.3f}s. Report: {report['report_path']}"
        )

    def publish(self, client, report):
        payload = {
            k: report[k]
            for k in ("status", "count", "elapsed_seconds", "report_path", "reason")
        }
        return client.publish(
            self.types[report["status"]],
            report["job_id"],
            payload,
            event_id=report["run_id"],
        )
