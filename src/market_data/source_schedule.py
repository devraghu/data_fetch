"""Source-informed UTC schedules for the publishable GitHub source lanes.

Each lane runs at the window when its provider is expected to have published
the prior session/release. These are initial operator-visible estimates, not
measured provider deadlines; update them only with schedule-qualification
evidence. India Standard Time is UTC+05:30 with no daylight saving.
"""

from __future__ import annotations

# lane -> cadence and UTC cron (minute hour day-of-month month day-of-week).
# Keep cron expressions unique in the workflow ``on.schedule`` block.
WORKFLOW_LANE_SCHEDULES: dict[str, dict[str, str]] = {
    # AMFI publishes NAVAll late evening IST; collect the completed day next morning.
    "amfi_nav": {"cadence": "daily", "cron": "0 0 * * 2-6"},
    "amfi_scheme_master": {"cadence": "daily", "cron": "0 0 * * 2-6"},
    "amfi_benchmark_map": {"cadence": "daily", "cron": "15 0 * * 2-6"},
    "tigzig_scheme_master": {"cadence": "daily", "cron": "30 0 * * 2-6"},
    # Yahoo daily FX bars settle after the prior session; collect them next morning.
    "usd_inr": {"cadence": "daily", "cron": "0 1 * * 2-6"},
    "eur_inr": {"cadence": "daily", "cron": "0 1 * * 2-6"},
    "gbp_inr": {"cadence": "daily", "cron": "0 1 * * 2-6"},
    "jpy_inr": {"cadence": "daily", "cron": "0 1 * * 2-6"},
    # NSDL/Tigzig daily FPI monitor is published after the Indian session.
    "tigzig_fpi_daily": {"cadence": "daily", "cron": "30 1 * * 2-6"},
    # COMEX proxy bars settle overnight; collect them after the futures close.
    "gold_futures_proxy": {"cadence": "daily", "cron": "0 2 * * 2-6"},
    "gold_purity_proxy": {"cadence": "daily", "cron": "0 2 * * 2-6"},
    "silver_futures_proxy": {"cadence": "daily", "cron": "0 2 * * 2-6"},
    "silver_purity_proxy": {"cadence": "daily", "cron": "0 2 * * 2-6"},
    # NSDL monthly FPI report updates periodically; check weekly Monday morning.
    "nsdl_fpi": {"cadence": "weekly", "cron": "30 2 * * 1"},
    # RBI T-bill auctions are normally Wednesday; collect Thursday morning.
    "rates_short_tenor": {"cadence": "weekly", "cron": "0 2 * * 4"},
    # Static pinned SGB seed; check monthly on day 1.
    "sgb_cashflow_seed": {"cadence": "monthly", "cron": "0 2 1 * *"},
    # RBI reference fixings publish around 13:00-13:30 IST; collect after 14:00 IST.
    "rbi_reference_fx": {"cadence": "daily", "cron": "30 8 * * 1-5"},
    # NSE current master/corporate-action reports after market close.
    "nse_equity_master": {"cadence": "daily", "cron": "0 13 * * 1-5"},
    "nse_corporate_actions": {"cadence": "daily", "cron": "0 13 * * 1-5"},
    # NSE/Nifty index close reports publish after the cash session.
    "nse_index_price": {"cadence": "daily", "cron": "15 13 * * 1-5"},
    "nse_index_volatility": {"cadence": "daily", "cron": "15 13 * * 1-5"},
    "nifty50_gross_tri": {"cadence": "daily", "cron": "30 13 * * 1-5"},
    "nifty50_net_tri": {"cadence": "daily", "cron": "30 13 * * 1-5"},
    # NSE FII/DII cash and F&O participant OI publish in the evening.
    "nse_cash_flows": {"cadence": "daily", "cron": "45 13 * * 1-5"},
    "nse_participant_oi": {"cadence": "daily", "cron": "0 14 * * 1-5"},
    "groww_cash_flows": {"cadence": "daily", "cron": "15 14 * * 1-5"},
    # Investing.com dated 10Y history and IBJA rolling PDF after Indian close.
    "investing_10y": {"cadence": "daily", "cron": "0 14 * * 1-5"},
    "ibja_daily": {"cadence": "daily", "cron": "30 15 * * 1-5"},
    # RBI notices/events and exchange lifecycle notices publish during the day.
    "rbi_sgb_master": {"cadence": "daily", "cron": "30 14 * * 1-5"},
    "rbi_sgb_event": {"cadence": "daily", "cron": "30 14 * * 1-5"},
    "equity_lifecycle_events": {"cadence": "daily", "cron": "30 14 * * 1-5"},
    "rbi_policy_notice": {"cadence": "daily", "cron": "30 14 * * 1-5"},
    "rbi_handbook_policy": {"cadence": "daily", "cron": "30 14 * * 1-5"},
    "rbi_handbook_reserve_ratio": {"cadence": "daily", "cron": "30 14 * * 1-5"},
    # Monthly releases: AMFI AUM mid-month, MoSPI CPI around the 12th,
    # FRED/OECD monthly CPI after the mid-month provider update.
    "amfi_aum": {"cadence": "monthly", "cron": "0 3 15 * *"},
    "mospi_cpi": {"cadence": "monthly", "cron": "0 12 13 * *"},
    "fred_cpi": {"cadence": "monthly", "cron": "0 3 20 * *"},
    "oecd_cpi": {"cadence": "monthly", "cron": "30 3 20 * *"},
}


def workflow_crons() -> list[str]:
    """Return unique cron expressions in stable order for workflow ``on.schedule``."""
    seen: list[str] = []
    for schedule in WORKFLOW_LANE_SCHEDULES.values():
        cron = schedule["cron"]
        if cron not in seen:
            seen.append(cron)
    return seen


def workflow_matrix(event_name: str, event_schedule: str = "") -> dict[str, list[dict[str, str]]]:
    """Build the GitHub Actions dynamic matrix for one event.

    Manual dispatch runs every publishable lane once. Scheduled events run only
    lanes assigned to the exact cron expression in ``github.event.schedule``.
    """
    if event_name == "workflow_dispatch":
        lanes = list(WORKFLOW_LANE_SCHEDULES)
    elif event_name == "schedule":
        lanes = [
            lane
            for lane, schedule in WORKFLOW_LANE_SCHEDULES.items()
            if schedule["cron"] == event_schedule
        ]
    else:
        lanes = []
    return {"include": [{"lane": lane} for lane in lanes]}


__all__ = ["WORKFLOW_LANE_SCHEDULES", "workflow_crons", "workflow_matrix"]
