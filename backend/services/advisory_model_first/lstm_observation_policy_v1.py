"""One unchanged preregistered observation policy for registration and display."""

RULE = dict(first_d="2026-11-02", cohorts=150, last_d="2027-07-31", grace_sessions=5,
            absolute_close="2027-08-31T15:00:00+08:00", alpha=.05, power=.8, null_bps=0.,
            hac_lag=10, sensitivity_lags=[4, 20], max_new_fits=0,
            primary="SPECIALIST_MINUS_NATIVE_TOP10_FIXED5_NET_BPS", complete_population_required=True)


def observation_window():
    return dict(first_decision_date=RULE["first_d"], last_decision_date=RULE["last_d"])
