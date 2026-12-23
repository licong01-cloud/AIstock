-- Permit fixed-horizon outcomes for immutable HOLD list items absent from the day candidate roster.
-- Preserve all committed outcome rows and the existing append-only revision chain.
BEGIN;
ALTER TABLE app.advisory_historical_range_outcome
    DROP CONSTRAINT advisory_historical_range_outcome_subject_type_check,
    ADD CONSTRAINT advisory_historical_range_outcome_subject_type_check CHECK (
        subject_type IN ('CANDIDATE', 'EPISODE', 'LIST_MEMBER', 'LIST_VERSION', 'RANGE')
    ),
    DROP CONSTRAINT ck_advisory_hr_r4_outcome_window,
    ADD CONSTRAINT ck_advisory_hr_r4_outcome_window CHECK (
        (evaluation_window_type = 'FIXED_HORIZON'
         AND subject_type IN ('CANDIDATE', 'LIST_MEMBER', 'LIST_VERSION', 'RANGE')
         AND horizon_trade_days >= 1)
        OR
        (evaluation_window_type = 'EPISODE_LIFECYCLE'
         AND subject_type = 'EPISODE'
         AND horizon_trade_days = 0)
    );
COMMIT;
