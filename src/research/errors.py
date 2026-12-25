"""Errors reported by research orchestration."""


class ResearchError(Exception):
    pass


class PreflightError(ResearchError):
    def __init__(self, report, *, skipped_tickers=None):
        self.report = report
        self.skipped_tickers = skipped_tickers or {}
        super().__init__("Backtest aborted before execution:\n" + "\n".join(
            f"{issue.ticker}: {issue.message}" for issue in report.issues
        ))
