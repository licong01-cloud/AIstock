BEGIN;

ALTER TABLE strategy_pkg.package DROP CONSTRAINT IF EXISTS package_source_type_check;
ALTER TABLE strategy_pkg.package ADD CONSTRAINT package_source_type_check
    CHECK (source_type IN (
        'qe_experiment', 'qe_evolution_loop', 'candidate_strategy_package', 'multi_alpha_combine_run', 'verified_qe_replay'
    ));

COMMENT ON CONSTRAINT package_source_type_check ON strategy_pkg.package IS
    'StrategyPackage source kind. verified_qe_replay binds original immutable QE account evidence without synthesizing experiment or combine-run rows.';

COMMIT;
