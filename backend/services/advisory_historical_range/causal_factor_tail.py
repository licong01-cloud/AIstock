"""Causal sequence tail reuse for byte-reviewed frozen factor scripts.

Every daily view is C-bounded. A bounded union panel may be used for exact
finite per-instrument formulas only when the daily calendar, row support and
input values through C match. Unrecognised formulas retain full daily execution.
"""

from collections import OrderedDict
from dataclasses import dataclass
from hashlib import sha256

import numpy as np
import pandas as pd


# Immutable source hashes of reviewed finite, causal formulas.
_CAUSAL_TAIL_FACTORS = {
    # book_value_price_ratio
    "a621560a8f4c039d9cb71fc3bb07c2a6d6ed73e6584a44560cf138873566110a": (0, "dates", False),
    # ChipWinnerRateEliteBuyIntensity
    "b8db506d52e2ffd7493daa14b02cf6b8e0e7b67043b1cec34c3ed78c29347253": (0, "dates", False),
    # cost_pressure_winner_rate
    "a9eb97d8e3482c333ca3af8c24668fa8ae23700c36f6545ddf3040c661e0ab6c": (0, "dates", False),
    # DividendToFreeTurnover_Ratio
    "54b9a7a5b215a22e0da7ab9934bfdb65ecdc879be5b001dae89633f559e5743f": (0, "dates", False),
    # dynamic_valuation_factor
    "8807a46537ebb15585e8d0dad7a78e9425404ddeea76432f7e182a9dde956a36": (0, "dates", False),
    # Fundamental_Liquidity_Cross_Factor
    "9a1f0c3ef1744829899d6e8e837de447cbf116d211c30a9d151807e1848a8c55": (0, "dates", False),
    # Industry_Extra_Large_Buy_Individual_Extra_Large_Sell_Strength_Ratio
    "06efa8a32e56415fb5e76a59c145d54ec88646b34559488dbb75127f907c8dba": (0, "dates", False),
    # LargeOrder_Cost_Interaction
    "048817bac0e9fa5d8af68a23c027f16ae7db319a4b5d03666b4828ffb674a2d8": (0, "dates", False),
    # m_size_nonlinear_mv
    "c978d9f04ce8d59c6a41b59e17ef4c07f2249c82cf7ef03cfc11162c5317cd87": (0, "dates", False),
    # neg_Composite_Factor_Multi_Dim
    "d4aa0c9869c0d3d048c20c95366e815fb17746782a5a7fdbe818c9e9115e5b58": (0, "dates", False),
    # neg_Elite_Sell_Size_Adjusted
    "894488f820b2ad8cdd626765111fd01ee32477e31bf8238944923ea8b87080c4": (0, "dates", False),
    # neg_gross_margin_times_turnover
    "b1665bd12d30c9a9b49e8bcba911d4627a42eb9482512e06c745fc23a23dcd3f": (0, "dates", False),
    # neg_PBTurnoverInteractionStd
    "5f15d2e849370efc0b0adf992c0f9ba110aafbef4a186eb18234a1e515292dfa": (0, "dates", False),
    # neg_valuation_liquidity_interaction
    "47d4040e660e290f27a1420996c13fbe5d642f2febbc1cb759deed49810646f2": (0, "dates", False),
    # neg_Value_Liquidity_Adjustment
    "b6efc9485e0b59893ffd17af2550b2d99d523ef75ec464fad3668eb77899e3d3": (0, "dates", False),
    # Price_ChipNormalized_Position
    "f3d0b248140d1f04dfb04c221be0709f725cb6f43922a5167dbee85ab26ccf33": (0, "dates", False),
    # Price_Deviation_Historical_High
    "0ab177ad4eabb4d4ce01a9b457a498daeb0476a238f924e028072f09a6ef562d": (0, "dates", False),
    # SmallOrderIntensityBreakoutFactor
    "c61701265fb6a3b6b8dac761ba48fd748d2b2f7fc89c299efcdbbd832dc79822": (0, "dates", False),
    # small_order_flow_intensity
    "a40a241fa028f245fdfa244491824a1f2e20cdd46406eb8612e17f6627de4e85": (0, "dates", False),
    # Valuation_Cost_Deviation
    "a671aa8aee22b3de6f26d9a184eae418bdeb34c2901115cf13983da66cec5ec9": (0, "dates", False),
    # m_atr_compression
    "20245878d0c9966cda61a830670a4018cb5bbb7e0fff1ddb6a07f10b9de555ef": (21, "dates", False),
    # m_atr_percentile_250d
    "9c444414cec4d420a05055d60ba85ab5b5376cfb37d8ab6a9b0ea9dca5309a39": (265, "dates", False),
    # m_free_turnover_ind_neutral
    "6cf69748f751741fac1f433230187e5766f31ccabcedf4e56c7f1be7e9c72a9f": (5, "dates", False),
    # m_ind_pb_rel_mom
    "338dd1201afb3e0be0f8689ba7f5bfc38693f7a51aacccdfc5bc87c3054e7173": (20, "dates", False),
    # m_ind_rel_turnover
    "009f4641ee826af6fbfbbd23f764569b505e8d767a7e28c71f6e893119ec7d95": (5, "dates", False),
    # m_intraday_range_60d_min_ratio
    "39e12f33a65da2d5671cb5d6d96bfbfc17d66417d086a1b917cdbfe6f70cf0b2": (65, "dates", False),
    # m_sw2_vol_ratio_to_sector
    "cca027b2e964e98f240cadae980b967a1df17e83cfbb00918c026d24d5e936d1": (10, "dates", False),
    # m_tech_bollinger_width_20d
    "65f41ac6edbe8dc3c64a7be940d9de16871a8b4cc35a2efecfcb8e92faea7e42": (20, "dates", False),
    # m_turnover_abnormal_20d
    "2b926e0a4767df48ba85b7b74f884b0d1539c7e736df01afdcabd55539dcfb2c": (20, "dates", False),
    # m_turnover_accel
    "3980592c374315c8835753afce9dab907b4a923547db8bcbf071fe7c9760b5d2": (20, "dates", False),
    # m_turnover_percentile_250d
    "70e7a3e3275ef1f425ba8ab3701117faa23361ba27c87f0750465247cc0be09d": (250, "dates", False),
    # m_turnover_zscore_60d
    "f76f64f9d7d9e0981ad2e8b57ab2060d3ef237d861a67245c78800f5b54d562c": (60, "dates", False),
    # bid_ask_spread_change_factor
    "cf98e18945992fd48485136dd7e5670dd821ef77c3691186dd9379254083cd57": (5, "observations", False),
    # dynamic_flow_volatility_sentiment
    "df5711da5d4a52ee0d4648c8587a3095356bef8347af3ebd0937a618b4197cc6": (60, "observations", False),
    # Liquid_Assets_Market_Cap_Ratio_Momentum
    "344b9046801306ed1d1bcaed6cbe6805ca67bd71320a9fed567bfa1a60192229": (5, "observations", False),
    # MF_Stability_Enhanced_5D
    "bc9076a300ca0d11c0528802e7cea8574caceceaafeefbd25128545b4cd32766": (5, "observations", False),
    # m_gap_frequency_20d
    "c9f9d753bb2d2714796b2e280d631241a790ba18af13e267c81eb35f5db0d03c": (21, "observations", False),
    # m_intraday_range_ratio_5d
    "f2265458baeafdf1e477526a4ec17336596cfa6af2294fd224dd8386576ea245": (5, "observations", False),
    # m_turnover_mf_divergence
    "eea441eef764f08fbea9f8c06e6df21d92637552c8fadb746bf14c157066e8d4": (10, "observations", False),
    # neg_high_amount_turnover_momentum_5d
    "2ca8ce5162a7b67099c58325554710a6419a69052c733d38d0b91e3a6179aaab": (20, "observations", False),
    # neg_mf_main_net_amt_std_5d
    "05479d79314986026555fe213613d526587cf23f567d54347ac0873bc4e02741": (5, "observations", False),
    # neg_momentum_price_volume
    "92b837396c83c0f296374496a47dbb81752ac7fc9cdd6e308cb394902453dccf": (20, "observations", False),
    # neg_volatility_10D
    "230214cfb62a4ff07944d7b86798c32088817315212d9a1843bd6bd441fee0fe": (11, "observations", False),
    # roe_stability_score
    "847aefc2490505a942c6127cef690abcae707e1a91ea607f7719773c3c2120e5": (60, "observations", False),
    # volatility_adjusted_cost_concentration
    "404a179e473794b9702e9fff3e970fd724204f2254f4db0f44b304e9c503af51": (20, "observations", False),
    # m_conditional_momentum_20d
    "ca6fa251c12dbe950ba8be8f613cf52e4c5874d5311e3ce9d0545ca9165ac6b4": (21, "observations", True),
    # m_idio_vol_60d
    "1243e6d128912755f290389e7d9197dcb51c16c42cca289791462fd83bbef77e": (61, "observations", True),
    # m_mom_weighted_strength_20d
    "5e245d966604fecdbff511b8da18f79122fdaf2dfc0033a822e0f529e423cb91": (21, "observations", True),
    # m_vol_of_vol_20d
    "c0966312ec4bc546f9f11d8ee81ad7550d56905bdd0c477848ed766a3f6e2ceb": (25, "observations", True),
    # neg_composite_score
    "6db4bfa5e9b42a5d1a7fbda23bfd64adc06af08e7f4123d81a3fad0af37aa66a": (21, "observations", True),
    # neg_Market_Cap_Adjusted_Momentum
    "30f4430a3150fe1f3af7c596fbc43ab516ad7185f9e43062832d3c0e1c864401": (10, "observations", True),
}


# Source column dependencies used only for the exact reviewed byte hashes.
_FACTOR_INPUT_PROJECTIONS = {
    # bid_ask_spread_change_factor
    "cf98e18945992fd48485136dd7e5670dd821ef77c3691186dd9379254083cd57": {"daily_pv.h5": ["close", "high", "low"]},
    # book_value_price_ratio
    "a621560a8f4c039d9cb71fc3bb07c2a6d6ed73e6584a44560cf138873566110a": {"daily_pv.h5": ["close"], "static_factors.parquet": ["bb_bvps"]},
    # ChipWinnerRateEliteBuyIntensity
    "b8db506d52e2ffd7493daa14b02cf6b8e0e7b67043b1cec34c3ed78c29347253": {"daily_pv.h5": ["amount"], "static_factors.parquet": ["cp_winner_rate", "mf_elg_buy_amt"]},
    # cost_pressure_winner_rate
    "a9eb97d8e3482c333ca3af8c24668fa8ae23700c36f6545ddf3040c661e0ab6c": {"daily_pv.h5": ["close"], "static_factors.parquet": ["cp_his_high", "cp_his_low", "cp_winner_rate"]},
    # DividendToFreeTurnover_Ratio
    "54b9a7a5b215a22e0da7ab9934bfdb65ecdc879be5b001dae89633f559e5743f": {"daily_pv.h5": ["close"], "static_factors.parquet": ["db_dv_ratio", "db_turnover_rate_f"]},
    # dynamic_flow_volatility_sentiment
    "df5711da5d4a52ee0d4648c8587a3095356bef8347af3ebd0937a618b4197cc6": {"daily_pv.h5": ["amount"], "static_factors.parquet": ["db_pb", "db_turnover_rate", "mf_elg_buy_amt", "mf_elg_sell_amt"]},
    # dynamic_valuation_factor
    "8807a46537ebb15585e8d0dad7a78e9425404ddeea76432f7e182a9dde956a36": {"daily_pv.h5": ["close"], "static_factors.parquet": ["bb_pe_dyn", "db_pb", "db_total_mv"]},
    # Fundamental_Liquidity_Cross_Factor
    "9a1f0c3ef1744829899d6e8e837de447cbf116d211c30a9d151807e1848a8c55": {"daily_pv.h5": ["close"], "static_factors.parquet": ["bb_bvps", "db_turnover_rate"]},
    # Industry_Extra_Large_Buy_Individual_Extra_Large_Sell_Strength_Ratio
    "06efa8a32e56415fb5e76a59c145d54ec88646b34559488dbb75127f907c8dba": {"daily_pv.h5": ["close"], "static_factors.parquet": ["mf_elg_sell_amt", "sw2_mf_buy_elg_amt"]},
    # industry_stock_momentum_diff_10d
    "c7110876e4bbff5fc7d522abbb4c5d045d045e2b02eb871ec6e56739b4e99b19": {"daily_pv.h5": ["close"], "static_factors.parquet": ["sw2_close"]},
    # LargeOrder_Cost_Interaction
    "048817bac0e9fa5d8af68a23c027f16ae7db319a4b5d03666b4828ffb674a2d8": {"daily_pv.h5": ["close"], "static_factors.parquet": ["cp_weight_avg", "mf_lg_buy_amt"]},
    # Liquid_Assets_Market_Cap_Ratio_Momentum
    "344b9046801306ed1d1bcaed6cbe6805ca67bd71320a9fed567bfa1a60192229": {"daily_pv.h5": ["close"], "static_factors.parquet": ["bb_liquid_assets", "db_total_mv"]},
    # m_atr_compression
    "20245878d0c9966cda61a830670a4018cb5bbb7e0fff1ddb6a07f10b9de555ef": {"daily_pv.h5": ["close", "high", "low"]},
    # m_atr_percentile_250d
    "9c444414cec4d420a05055d60ba85ab5b5376cfb37d8ab6a9b0ea9dca5309a39": {"daily_pv.h5": ["close", "high", "low"]},
    # m_conditional_momentum_20d
    "ca6fa251c12dbe950ba8be8f613cf52e4c5874d5311e3ce9d0545ca9165ac6b4": {"daily_pv.h5": ["close"]},
    # m_free_turnover_ind_neutral
    "6cf69748f751741fac1f433230187e5766f31ccabcedf4e56c7f1be7e9c72a9f": {"daily_basic.h5": ["db_turnover_rate_f"], "sector_data.h5": ["sw2_amount", "sw2_total_mv"]},
    # m_gap_frequency_20d
    "c9f9d753bb2d2714796b2e280d631241a790ba18af13e267c81eb35f5db0d03c": {"daily_pv.h5": ["close", "open"]},
    # m_idio_vol_60d
    "1243e6d128912755f290389e7d9197dcb51c16c42cca289791462fd83bbef77e": {"daily_pv.h5": ["close"], "sector_data.h5": ["sw2_pct_change"]},
    # m_ind_neutral_rev_5d
    "e4c7b951415bf1b6726d49cf2a9f824a41125a4aad44f7f273b413b0243d0f92": {"daily_pv.h5": ["close"], "sector_data.h5": ["sw2_pct_change"]},
    # m_ind_pb_rel_mom
    "338dd1201afb3e0be0f8689ba7f5bfc38693f7a51aacccdfc5bc87c3054e7173": {"daily_basic.h5": ["db_pb"], "sector_data.h5": ["sw2_pb"]},
    # m_ind_rel_turnover
    "009f4641ee826af6fbfbbd23f764569b505e8d767a7e28c71f6e893119ec7d95": {"daily_basic.h5": ["db_turnover_rate"], "sector_data.h5": ["sw2_amount", "sw2_total_mv"]},
    # m_ind_residual_vol_ratio
    "4be85052c77c345fabaf574310eea39a95661dd3ff99082d84f74b9940a8813a": {"daily_pv.h5": ["close"], "sector_data.h5": ["sw2_pct_change"]},
    # m_intraday_range_60d_min_ratio
    "39e12f33a65da2d5671cb5d6d96bfbfc17d66417d086a1b917cdbfe6f70cf0b2": {"daily_pv.h5": ["high", "low", "open"]},
    # m_intraday_range_ratio_5d
    "f2265458baeafdf1e477526a4ec17336596cfa6af2294fd224dd8386576ea245": {"daily_pv.h5": ["close", "high", "low"]},
    # m_mom_weighted_strength_20d
    "5e245d966604fecdbff511b8da18f79122fdaf2dfc0033a822e0f529e423cb91": {"daily_pv.h5": ["amount", "close"]},
    # m_size_nonlinear_mv
    "c978d9f04ce8d59c6a41b59e17ef4c07f2249c82cf7ef03cfc11162c5317cd87": {"daily_basic.h5": ["db_total_mv"]},
    # m_sw2_vol_ratio_to_sector
    "cca027b2e964e98f240cadae980b967a1df17e83cfbb00918c026d24d5e936d1": {"daily_pv.h5": ["high", "low"], "sector_data.h5": ["sw2_high", "sw2_low"]},
    # m_tech_bollinger_width_20d
    "65f41ac6edbe8dc3c64a7be940d9de16871a8b4cc35a2efecfcb8e92faea7e42": {"daily_pv.h5": ["close"]},
    # m_tech_rsi_14d
    "5a6919d206f0a645910de20b3d71861b074096b583d8075346b6b0a1e94afdbb": {"daily_pv.h5": ["close"]},
    # m_turnover_abnormal_20d
    "2b926e0a4767df48ba85b7b74f884b0d1539c7e736df01afdcabd55539dcfb2c": {"daily_basic.h5": ["db_turnover_rate"]},
    # m_turnover_accel
    "3980592c374315c8835753afce9dab907b4a923547db8bcbf071fe7c9760b5d2": {"daily_basic.h5": ["db_turnover_rate"]},
    # m_turnover_mf_divergence
    "eea441eef764f08fbea9f8c06e6df21d92637552c8fadb746bf14c157066e8d4": {"daily_basic.h5": ["db_turnover_rate"], "moneyflow.h5": ["mf_elg_buy_amt", "mf_elg_sell_amt", "mf_lg_buy_amt", "mf_lg_sell_amt"]},
    # m_turnover_percentile_250d
    "70e7a3e3275ef1f425ba8ab3701117faa23361ba27c87f0750465247cc0be09d": {"daily_basic.h5": ["db_turnover_rate"]},
    # m_turnover_zscore_60d
    "f76f64f9d7d9e0981ad2e8b57ab2060d3ef237d861a67245c78800f5b54d562c": {"daily_basic.h5": ["db_turnover_rate_f"]},
    # m_vol_of_vol_20d
    "c0966312ec4bc546f9f11d8ee81ad7550d56905bdd0c477848ed766a3f6e2ceb": {"daily_pv.h5": ["close"]},
    # MF_Stability_Enhanced_5D
    "bc9076a300ca0d11c0528802e7cea8574caceceaafeefbd25128545b4cd32766": {"daily_pv.h5": ["amount", "close", "high", "low", "open", "volume"], "static_factors.parquet": ["mf_elg_share_in_main_amt"]},
    # neg_Composite_Factor_Multi_Dim
    "d4aa0c9869c0d3d048c20c95366e815fb17746782a5a7fdbe818c9e9115e5b58": {"daily_pv.h5": ["close"], "static_factors.parquet": ["mf_elg_net_amt_ratio_5d", "PriceStrength_10D", "liquidity_turnover", "value_pe_inv"]},
    # neg_composite_score
    "6db4bfa5e9b42a5d1a7fbda23bfd64adc06af08e7f4123d81a3fad0af37aa66a": {"daily_pv.h5": ["close"], "static_factors.parquet": ["db_turnover_rate", "mf_total_net_amt_ratio"]},
    # neg_Elite_Sell_Size_Adjusted
    "894488f820b2ad8cdd626765111fd01ee32477e31bf8238944923ea8b87080c4": {"daily_pv.h5": ["close"], "static_factors.parquet": ["db_total_mv", "mf_elg_sell_amt"]},
    # neg_gross_margin_times_turnover
    "b1665bd12d30c9a9b49e8bcba911d4627a42eb9482512e06c745fc23a23dcd3f": {"daily_pv.h5": ["close"], "static_factors.parquet": ["bb_gpr", "db_turnover_rate"]},
    # neg_high_amount_turnover_momentum_5d
    "2ca8ce5162a7b67099c58325554710a6419a69052c733d38d0b91e3a6179aaab": {"daily_pv.h5": ["amount", "close", "high", "low", "open", "volume"], "static_factors.parquet": ["db_turnover_rate"]},
    # neg_Market_Cap_Adjusted_Momentum
    "30f4430a3150fe1f3af7c596fbc43ab516ad7185f9e43062832d3c0e1c864401": {"daily_pv.h5": ["close"], "static_factors.parquet": ["db_circ_mv"]},
    # neg_mf_main_net_amt_std_5d
    "05479d79314986026555fe213613d526587cf23f567d54347ac0873bc4e02741": {"daily_pv.h5": ["amount", "close", "high", "low", "open", "volume"], "static_factors.parquet": ["mf_main_net_amt"]},
    # neg_momentum_price_volume
    "92b837396c83c0f296374496a47dbb81752ac7fc9cdd6e308cb394902453dccf": {"daily_pv.h5": ["close", "volume"]},
    # neg_PBTurnoverInteractionStd
    "5f15d2e849370efc0b0adf992c0f9ba110aafbef4a186eb18234a1e515292dfa": {"daily_pv.h5": ["close"], "static_factors.parquet": ["db_pb", "db_turnover_rate"]},
    # neg_valuation_liquidity_interaction
    "47d4040e660e290f27a1420996c13fbe5d642f2febbc1cb759deed49810646f2": {"daily_pv.h5": ["close"], "static_factors.parquet": ["db_pe", "db_turnover_rate"]},
    # neg_Value_Liquidity_Adjustment
    "b6efc9485e0b59893ffd17af2550b2d99d523ef75ec464fad3668eb77899e3d3": {"daily_pv.h5": ["close"], "static_factors.parquet": ["value_pb_inv", "liquidity_turnover"]},
    # neg_volatility_10D
    "230214cfb62a4ff07944d7b86798c32088817315212d9a1843bd6bd441fee0fe": {"daily_pv.h5": ["close"]},
    # neg_volatility_breakout_momentum_v2
    "24811a50aab2fbc4c47a1072540ef01cac7989f8a3b955a1cde863e693d54783": {"daily_pv.h5": ["close", "volume"]},
    # Price_ChipNormalized_Position
    "f3d0b248140d1f04dfb04c221be0709f725cb6f43922a5167dbee85ab26ccf33": {"daily_pv.h5": ["close"], "static_factors.parquet": ["cp_his_high", "cp_his_low"]},
    # Price_Deviation_Historical_High
    "0ab177ad4eabb4d4ce01a9b457a498daeb0476a238f924e028072f09a6ef562d": {"daily_pv.h5": ["close"], "static_factors.parquet": ["cp_his_high"]},
    # roe_stability_score
    "847aefc2490505a942c6127cef690abcae707e1a91ea607f7719773c3c2120e5": {"daily_pv.h5": ["close"], "static_factors.parquet": ["bb_npr", "db_turnover_rate"]},
    # small_order_flow_intensity
    "a40a241fa028f245fdfa244491824a1f2e20cdd46406eb8612e17f6627de4e85": {"daily_pv.h5": ["amount"], "static_factors.parquet": ["mf_sm_buy_amt"]},
    # SmallOrderIntensityBreakoutFactor
    "c61701265fb6a3b6b8dac761ba48fd748d2b2f7fc89c299efcdbbd832dc79822": {"daily_pv.h5": ["close"], "static_factors.parquet": ["cp_his_high", "db_total_mv", "mf_sm_buy_amt"]},
    # Valuation_Cost_Deviation
    "a671aa8aee22b3de6f26d9a184eae418bdeb34c2901115cf13983da66cec5ec9": {"daily_pv.h5": ["close"], "static_factors.parquet": ["cp_weight_avg", "db_pe", "db_pe_ttm"]},
    # Value_PBInv_Momentum_20D
    "c34595a4747ecf247c2486247751081881e925be1ac7ecd7a026bc33977d5c9e": {"daily_pv.h5": ["amount", "close", "high", "low", "open", "volume"], "static_factors.parquet": ["value_pb_inv"]},
    # volatility_adjusted_cost_concentration
    "404a179e473794b9702e9fff3e970fd724204f2254f4db0f44b304e9c503af51": {"daily_pv.h5": ["close"], "static_factors.parquet": ["cp_cost_15pct", "cp_cost_85pct", "cp_weight_avg", "db_turnover_rate"]},
}


# Date-wise ranks/z-scores have a population dependency even when the
# individual rolling terms are causal. Never project those across pools.
_CROSS_SECTIONAL = {
    "ca6fa251c12dbe950ba8be8f613cf52e4c5874d5311e3ce9d0545ca9165ac6b4",  # m_conditional_momentum_20d
    "c978d9f04ce8d59c6a41b59e17ef4c07f2249c82cf7ef03cfc11162c5317cd87",  # m_size_nonlinear_mv
    "eea441eef764f08fbea9f8c06e6df21d92637552c8fadb746bf14c157066e8d4",  # m_turnover_mf_divergence
    "f76f64f9d7d9e0981ad2e8b57ab2060d3ef237d861a67245c78800f5b54d562c",  # m_turnover_zscore_60d
    "d4aa0c9869c0d3d048c20c95366e815fb17746782a5a7fdbe818c9e9115e5b58",  # neg_Composite_Factor_Multi_Dim
    "5f15d2e849370efc0b0adf992c0f9ba110aafbef4a186eb18234a1e515292dfa",  # neg_PBTurnoverInteractionStd
    "6db4bfa5e9b42a5d1a7fbda23bfd64adc06af08e7f4123d81a3fad0af37aa66a",  # neg_composite_score
}

# These groupwise formulas consume observation windows without introducing a
# shared wide calendar or an intermediate cross-sectional rolling state.
_OBSERVATION_LOCAL = {
    "344b9046801306ed1d1bcaed6cbe6805ca67bd71320a9fed567bfa1a60192229",  # Liquid_Assets_Market_Cap_Ratio_Momentum
    "bc9076a300ca0d11c0528802e7cea8574caceceaafeefbd25128545b4cd32766",  # MF_Stability_Enhanced_5D
    "cf98e18945992fd48485136dd7e5670dd821ef77c3691186dd9379254083cd57",  # bid_ask_spread_change_factor
    "df5711da5d4a52ee0d4648c8587a3095356bef8347af3ebd0937a618b4197cc6",  # dynamic_flow_volatility_sentiment
    "ca6fa251c12dbe950ba8be8f613cf52e4c5874d5311e3ce9d0545ca9165ac6b4",  # m_conditional_momentum_20d
    "c9f9d753bb2d2714796b2e280d631241a790ba18af13e267c81eb35f5db0d03c",  # m_gap_frequency_20d
    "1243e6d128912755f290389e7d9197dcb51c16c42cca289791462fd83bbef77e",  # m_idio_vol_60d
    "f2265458baeafdf1e477526a4ec17336596cfa6af2294fd224dd8386576ea245",  # m_intraday_range_ratio_5d
    "eea441eef764f08fbea9f8c06e6df21d92637552c8fadb746bf14c157066e8d4",  # m_turnover_mf_divergence
    "c0966312ec4bc546f9f11d8ee81ad7550d56905bdd0c477848ed766a3f6e2ceb",  # m_vol_of_vol_20d
    "30f4430a3150fe1f3af7c596fbc43ab516ad7185f9e43062832d3c0e1c864401",  # neg_Market_Cap_Adjusted_Momentum
    "6db4bfa5e9b42a5d1a7fbda23bfd64adc06af08e7f4123d81a3fad0af37aa66a",  # neg_composite_score
    "2ca8ce5162a7b67099c58325554710a6419a69052c733d38d0b91e3a6179aaab",  # neg_high_amount_turnover_momentum_5d
    "05479d79314986026555fe213613d526587cf23f567d54347ac0873bc4e02741",  # neg_mf_main_net_amt_std_5d
    "92b837396c83c0f296374496a47dbb81752ac7fc9cdd6e308cb394902453dccf",  # neg_momentum_price_volume
    "230214cfb62a4ff07944d7b86798c32088817315212d9a1843bd6bd441fee0fe",  # neg_volatility_10D
    "847aefc2490505a942c6127cef690abcae707e1a91ea607f7719773c3c2120e5",  # roe_stability_score
    "404a179e473794b9702e9fff3e970fd724204f2254f4db0f44b304e9c503af51",  # volatility_adjusted_cost_concentration
}


def factor_input_projection(source_digest: str):
    return _FACTOR_INPUT_PROJECTIONS.get(source_digest)


def factor_contract(source_digest: str):
    return _CAUSAL_TAIL_FACTORS.get(source_digest)


def date_slice(frame, start, end=None):
    if frame.index.names == ["datetime", "instrument"] and frame.index.is_monotonic_increasing:
        left, right = frame.index.slice_locs((start,), (end,) if end is not None else None)
        return frame.iloc[left:right]
    dates = frame.index.get_level_values("datetime")
    return frame.loc[(dates >= start) & (True if end is None else (dates <= end))]


class FactorTailInput:
    """One factor input view, with lazy shared fingerprints and support bounds."""

    def __init__(self, frames):
        self.frames = frames
        self.primary = [frames["daily_pv.h5"]]
        if "static_factors.parquet" in frames:
            self.primary.append(frames["static_factors.parquet"])
        self._origins = {}
        self._columns_by_day = {}
        self._positions = {}
        self._prefix_counts = {}
        self._pins = {}
        self._observation_floors = {}
        self._proof_windows = {}
        self._alignment = {}
        self._block_alignments = {}
        self._block_columns = {}
        self._dates = {}
        self._members = {}
        self._price_gap = {}
        self.valid = all(
            not frame.empty and frame.index.is_unique and frame.columns.is_unique and frame.index.is_monotonic_increasing
            and frame.index.names == ["datetime", "instrument"]
            for frame in self.primary
        )

    def dates(self, frame):
        key = id(frame)
        if key not in self._dates:
            dates = frame.index.get_level_values("datetime")
            self._dates[key] = (dates, dates.unique())
        return self._dates[key]

    def members(self, frame):
        key = id(frame)
        if key not in self._members:
            self._members[key] = frame.index.unique(level="instrument")
        return self._members[key]

    def missing_prices(self, origin):
        if origin not in self._price_gap:
            self._price_gap[origin] = date_slice(self.primary[0], origin)["close"].isna().any()
        return self._price_gap[origin]

    def origin(self, start, lookback, mode):
        key = (start, lookback, mode)
        if key not in self._origins:
            origin = start
            if lookback:
                for frame in self.primary:
                    dates, unique = self.dates(frame)
                    prior = unique.searchsorted(start)
                    origin = min(origin, unique[max(0, prior - lookback)])
                    if mode == "observations":
                        boundary = dates.searchsorted(start)
                        # Only instruments with rows in the requested output
                        # interval need these per-instrument observation windows.
                        cache_key = id(frame)
                        if cache_key not in self._positions:
                            codes = np.asarray(frame.index.codes[1], dtype=np.int64)
                            count = np.bincount(codes, minlength=len(frame.index.levels[1]))
                            ordered = np.argsort(codes, kind="stable")
                            offsets = np.r_[0, count.cumsum()[:-1]]
                            self._positions[cache_key] = codes, count, ordered, offsets
                        codes, count, ordered, offsets = self._positions[cache_key]
                        prefix_key = (cache_key, boundary)
                        if prefix_key not in self._prefix_counts:
                            self._prefix_counts[prefix_key] = np.bincount(codes[:boundary], minlength=len(count))
                        prior_counts = self._prefix_counts[prefix_key]
                        relevant = np.flatnonzero((prior_counts > 0) & (count > prior_counts))
                        if len(relevant):
                            positions = ordered[offsets[relevant] + np.maximum(prior_counts[relevant] - lookback, 0)]
                            origin = min(origin, dates[positions].min())
            self._origins[key] = origin
        return self._origins[key]

    def pins_for(self, projection):
        # A projection is a proof of the complete input-column dependency
        # of an exact sealed formula. Unreviewed inputs use all columns.
        if projection is None:
            domains = [(frame, tuple(frame.columns)) for frame in self.primary]
        else:
            grouped = {}
            for name, columns in projection.items():
                frame = self.frames[name]
                entry = grouped.setdefault(id(frame), (frame, set()))
                entry[1].update(columns)
            domains = [(frame, tuple(sorted(columns))) for frame, columns in grouped.values()]
        key = tuple((id(frame), columns) for frame, columns in domains)
        if key in self._pins:
            return self._pins[key]
        all_pins = []
        for frame, columns in domains:
            dates = frame.index.get_level_values("datetime")
            boundaries = np.r_[0, np.flatnonzero(dates.to_numpy()[1:] != dates.to_numpy()[:-1]) + 1, len(dates)]
            column_pins = []
            for name in columns:
                column_key = (id(frame), name)
                if column_key not in self._columns_by_day:
                    hashes = pd.util.hash_pandas_object(frame[name], index=True).to_numpy()
                    schema = repr((name, str(frame[name].dtype))).encode()
                    self._columns_by_day[column_key] = tuple(
                        sha256(schema + hashes[left:right].tobytes()).digest()
                        for left, right in zip(boundaries[:-1], boundaries[1:])
                    )
                column_pins.append(self._columns_by_day[column_key])
            all_pins.append({
                dates[left]: sha256(b"".join(parts)).digest()
                for left, parts in zip(boundaries[:-1], zip(*column_pins, strict=True), strict=True)
            })
        self._pins[key] = tuple(all_pins)
        return self._pins[key]

    def matches_block(self, block, projection, members, origin, output_start, lookback, mode, cutoff):
        for name, columns in projection.items():
            frame, complete = self.frames[name], block.frames[name]
            if not set(columns).issubset(complete.columns):
                return False
            dates, grid = self.dates(frame)
            if dates[0] > origin or dates[-1] != cutoff:
                return False
            key = (id(frame), id(complete), members)
            if key not in self._block_alignments:
                positions = complete.index.get_indexer(frame.index)
                matched = positions >= 0
                left, right = complete.index.slice_locs((dates[0],), (dates[-1],))
                window = complete.index[left:right]
                allowed = np.append(window.levels[1].isin(members), False)
                included = allowed[window.codes[1]]
                seen = np.zeros(len(complete), dtype=bool)
                seen[positions[matched]] = True
                extra = window[included & ~seen[left:right]]
                missing = frame.index[~matched]
                mismatch_dates = [index.get_level_values("datetime").max()
                                  for index in (extra, missing) if len(index)]
                last_domain_change = max(mismatch_dates) if mismatch_dates else None
                same_grid = grid.equals(window.get_level_values("datetime").unique())
                early = set(complete.index[:left].unique(level="instrument"))
                self._block_alignments[key] = positions, matched, last_domain_change, same_grid, early
            positions, matched, last_domain_change, same_grid, early = self._block_alignments[key]
            if not same_grid or (last_domain_change is not None and last_domain_change >= origin):
                return False
            dates, grid = self.dates(frame)
            if early and lookback:
                if mode == "dates":
                    if grid.searchsorted(output_start) < lookback:
                        return False
                else:
                    before = dates.searchsorted(output_start)
                    codes = np.asarray(frame.index.codes[1], dtype=np.int64)
                    prior = np.bincount(codes[:before], minlength=len(frame.index.levels[1]))
                    relevant = frame.index.get_level_values("instrument")[before:].unique()
                    short = set(frame.index.levels[1][prior < lookback]) & set(relevant)
                    if short & early:
                        return False
            for column in columns:
                column_key = (*key, column)
                if column_key not in self._block_columns:
                    before = frame[column].to_numpy()
                    after = complete[column].to_numpy()
                    if before.dtype != after.dtype or before.dtype.kind not in "fiub":
                        self._block_columns[column_key] = dates[-1]
                    else:
                        left = before if matched.all() else before[matched]
                        right = after[positions[matched]]
                        equal = (left == right) | (pd.isna(left) & pd.isna(right))
                        different = np.flatnonzero(~equal)
                        self._block_columns[column_key] = (
                            (dates if matched.all() else dates[matched])[different[-1]] if len(different) else None
                        )
                last_change = self._block_columns[column_key]
                if last_change is not None and last_change >= origin:
                    return False
        return True

    def member_proofs(self, projection, origin):
        domains = {}
        for name, columns in projection.items():
            frame = self.frames[name]
            domain = domains.setdefault(id(frame), (frame, set()))
            domain[1].update(columns)
        proofs = []
        for frame, columns in domains.values():
            window_key = (id(frame), origin)
            if window_key not in self._proof_windows:
                self._proof_windows[window_key] = date_slice(frame, origin).index
            index = self._proof_windows[window_key]
            values = date_slice(frame.loc[:, sorted(columns)], origin)
            hashes = pd.util.hash_pandas_object(values, index=True).to_numpy()
            proofs.append((tuple(sorted(columns)), index, hashes))
        return tuple(proofs)

    def unchanged_members(self, previous, current, origin, end, members):
        if len(previous) != len(current):
            return set()
        unchanged = set(members)
        for (old_columns, old_index, old_hash), (columns, index, hashes) in zip(previous, current, strict=True):
            if old_columns != columns:
                return set()
            cache_key = (id(old_index), id(index), origin, end)
            alignment = self._alignment.get(cache_key)
            if alignment is None:
                old_dates = old_index.get_level_values("datetime")
                dates = index.get_level_values("datetime")
                left, right = old_dates.searchsorted(origin), old_dates.searchsorted(end, side="right")
                new_left, new_right = dates.searchsorted(origin), dates.searchsorted(end, side="right")
                old_rows = old_index[left:right]
                new_rows = index[new_left:new_right]
                # Wide per-symbol rolling formulas use the same global date
                # grid. A population change cannot drop an entire date.
                if not old_rows.get_level_values("datetime").unique().equals(
                    new_rows.get_level_values("datetime").unique()
                ):
                    return set()
                positions = old_rows.get_indexer(new_rows)
                matched = positions >= 0
                seen = np.zeros(len(old_rows), dtype=bool)
                seen[positions[matched]] = True
                old_missing = set(old_rows[~seen].get_level_values("instrument"))
                new_missing = set(new_rows[~matched].get_level_values("instrument"))
                alignment = (left, right, new_left, new_right, positions, matched,
                             new_rows.get_level_values("instrument"), old_missing | new_missing)
                self._alignment[cache_key] = alignment
            left, right, new_left, new_right, positions, matched, symbols, missing = alignment
            unequal = np.zeros(len(positions), dtype=bool)
            unequal[matched] = old_hash[left:right][positions[matched]] != hashes[new_left:new_right][matched]
            unchanged.difference_update(missing)
            unchanged.difference_update(symbols[unequal])
        return unchanged

    def observation_floors(self, start, lookback):
        key = (start, lookback)
        if key not in self._observation_floors:
            starts = []
            for frame in self.primary:
                prior = date_slice(frame, frame.index.get_level_values("datetime")[0], start - pd.Timedelta(nanoseconds=1))
                if not prior.empty and lookback:
                    group_tail = prior.iloc[:, :0].groupby(level="instrument", sort=False).tail(lookback)
                    first = pd.Series(group_tail.index.get_level_values("datetime"), index=group_tail.index)
                    starts.append(first.groupby(level="instrument").min())
            self._observation_floors[key] = pd.concat(starts, axis=1).min(axis=1) if starts else None
        return self._observation_floors[key]

    def scoped(self, origin, *, projection=None, members=None, end=None, observation=None):
        # All actual reads stay C-bounded. A reviewed dependency projection
        # prevents repeatedly copying the entire wide static table.
        if members is not None:
            members = set(members)
            # Preserve the native wide-calendar date grid using actual rows
            # from a dense member. No artificial price or factor row is added.
            for frame in self.primary:
                full = date_slice(frame, origin, end)
                grid = full.index.get_level_values("datetime").unique()
                selected = full.index.get_level_values("instrument").isin(members)
                if not full.index[selected].get_level_values("datetime").unique().equals(grid):
                    counts = full.iloc[:, :0].groupby(level="instrument").size()
                    dense = counts[counts == len(grid)]
                    if dense.empty:
                        members = None
                        break
                    members.add(dense.index[0])
        result = {}
        floors = self.observation_floors(*observation) if observation is not None else None
        for key, frame in self.frames.items():
            # Generated scripts may check availability of the other aliases.
            # Keep the key, but avoid touching frames they never read.
            if projection is not None and key not in projection:
                result[key] = frame
                continue
            view = date_slice(frame, origin, end)
            if projection is not None:
                view = view.loc[:, projection[key]]
            if members is not None:
                view = view.loc[view.index.get_level_values("instrument").isin(members)]
            if floors is not None:
                floor = floors.reindex(view.index.get_level_values("instrument")).fillna(observation[0]).to_numpy()
                view = view.iloc[view.index.get_level_values("datetime").to_numpy() >= floor]
            result[key] = view
        return result


class CausalFactorBlock:
    """One bounded union panel; only causal, per-instrument scripts may use it."""

    def __init__(self, frames, max_bytes):
        self.input = FactorTailInput(frames)
        self.max_bytes = max_bytes
        self.frames = {}
        self.bytes = self.prepared_factors = self.projected_rows = 0

    def calculate(self, *, key, source, start, contract, run, projection):
        if (not self.input.valid or not source.valid or contract is None or projection is None
                or key in _CROSS_SECTIONAL):
            return None
        lookback, mode, price_required = contract
        origin = source.origin(start, lookback, mode)
        if price_required and source.missing_prices(origin):
            return None
        end = source.dates(source.primary[0])[0][-1]
        members = frozenset().union(*(source.members(source.frames[name]) for name in projection))
        if not source.matches_block(self.input, projection, members, origin, start, lookback, mode, end):
            return None
        entry = self.frames.get(key)
        if entry is None:
            block_origin = self.input.origin(start, lookback, mode)
            if block_origin > origin:
                return None
            prepared = run(self.input.scoped(block_origin, projection=projection))
            panel = date_slice(prepared, start)
            size = int(panel.memory_usage(index=True, deep=True).sum())
            if size > self.max_bytes - self.bytes:
                return None
            self.frames[key] = (block_origin, start, panel)
            self.bytes += size
            self.prepared_factors += 1
        else:
            block_origin, first, panel = entry
            if block_origin > origin or first > start:
                return None
        selected = date_slice(panel, start, end)
        accepted = np.append(selected.index.levels[1].isin(members), False)
        selected = selected.iloc[accepted[selected.index.codes[1]]]
        self.projected_rows += len(selected)
        return selected.copy(deep=True)


@dataclass
class _Tail:
    start: pd.Timestamp
    end: pd.Timestamp
    origin: pd.Timestamp
    pins: tuple
    member_proofs: tuple | None
    frame: pd.DataFrame
    size: int


class CausalFactorTailCache:
    def __init__(self, max_bytes):
        self.max_bytes = max_bytes
        self.entries = OrderedDict()
        self.bytes = self.reused_rows = self.edge_calculations = 0

    def clear(self):
        self.entries.clear()
        self.bytes = 0

    def calculate(self, *, key, source, start, contract, run, projection=None, reuse=True):
        if contract is None or not source.valid or not self.max_bytes:
            return date_slice(run(source.frames), start)
        lookback, mode, price_required = contract
        origin = source.origin(start, lookback, mode)
        end = source.primary[0].index.get_level_values("datetime")[-1]
        if price_required and source.missing_prices(origin):
            return date_slice(run(source.frames), start)
        if not reuse:
            scoped = source.scoped(origin, projection=projection,
                                   observation=(start, lookback) if key in _OBSERVATION_LOCAL else None)
            return date_slice(run(scoped), start)
        separable = projection is not None and key not in _CROSS_SECTIONAL
        pins = () if separable else source.pins_for(projection)
        member_proofs = source.member_proofs(projection, origin) if separable else None
        previous = self.entries.pop(key, None)
        result = None

        def compute(output_start, input_origin, *, members=None, through=None):
            scoped = source.scoped(
                input_origin, projection=projection, members=members, end=through,
                observation=(output_start, lookback) if key in _OBSERVATION_LOCAL else None,
            )
            return date_slice(run(scoped), output_start, through)

        if previous is not None:
            self.bytes -= previous.size
            if previous.start <= start <= previous.end < end and previous.origin <= origin:
                kept = None
                reused_count = 0
                if separable and previous.member_proofs is not None:
                    population = frozenset().union(*(source.members(source.frames[name]) for name in projection))
                    retained = source.unchanged_members(previous.member_proofs, member_proofs, origin,
                                                        previous.end, population)
                    retained.intersection_update(previous.frame.index.get_level_values("instrument").unique())
                    if retained:
                        old = date_slice(previous.frame, start, previous.end)
                        kept = old.loc[old.index.get_level_values("instrument").isin(retained)]
                        reused_count = len(kept)
                        dirty = set(population) - retained
                        if dirty:
                            changed = compute(start, origin, members=dirty, through=previous.end)
                            changed = changed.loc[changed.index.get_level_values("instrument").isin(dirty)]
                            kept = pd.concat([kept, changed]).sort_index()
                elif not separable and all(
                    {day: digest for day, digest in old.items() if origin <= day <= previous.end}
                    == {day: digest for day, digest in new.items() if origin <= day <= previous.end}
                    for old, new in zip(previous.pins, pins, strict=True)
                ):
                    kept = date_slice(previous.frame, start, previous.end)
                    reused_count = len(kept)
                if kept is not None:
                    new_dates = source.primary[0].index.get_level_values("datetime").unique()
                    new_start = new_dates[new_dates > previous.end][0]
                    tail = compute(new_start, source.origin(new_start, lookback, mode))
                    result = pd.concat([kept, tail])
                    self.reused_rows += reused_count
                    self.edge_calculations += 1
        if result is None:
            result = compute(start, origin)
        size = int(result.memory_usage(index=True, deep=True).sum())
        if member_proofs is not None:
            size += sum(hashes.nbytes + index.nbytes for _, index, hashes in member_proofs)
        if size <= self.max_bytes:
            while self.entries and self.bytes + size > self.max_bytes:
                _, old = self.entries.popitem(last=False)
                self.bytes -= old.size
            self.entries[key] = _Tail(start, end, origin, pins, member_proofs, result.copy(deep=True), size)
            self.bytes += size
        return result


def rolling_percentile_frame(frame, start=None, window=250):
    """The frozen scipy rank formula computed over the required output dates."""
    array = frame.to_numpy()
    output = np.full(array.shape, np.nan, dtype=np.float64)
    first = 119 if start is None else max(119, frame.index.searchsorted(start))
    for i in range(first, len(frame)):
        history = array[max(0, i - window + 1):i]
        score = array[i]
        valid = np.isfinite(score) & np.isfinite(history).all(axis=0)
        left = (history < score).sum(axis=0)
        right = (history <= score).sum(axis=0)
        numerator = left + right + (left < right)
        output[i, valid] = numerator[valid] * (50.0 / len(history)) / 100.0
    return pd.DataFrame(output, index=frame.index, columns=frame.columns)
